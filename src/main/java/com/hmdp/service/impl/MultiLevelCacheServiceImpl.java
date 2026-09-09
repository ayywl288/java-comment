package com.hmdp.service.impl;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.hmdp.exception.CacheReconstructException;
import com.hmdp.service.IMultiLevelCacheService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static com.hmdp.utils.RedisConstants.*;

/**
 * 多级缓存服务实现
 * <p>
 * 三级读链路：Caffeine(L1) → Redis(L2) → DB(L3)
 * <p>
 * 关键设计决策：
 * - L1 命中：零网络、零拷贝（直接返回不可变对象引用），无网络往返开销
 * - L1 未命中 → L2 命中：JSON 反序列化 → 写入 L1 → 返回（仅首次有反序列化开销）
 * - L1 + L2 均未命中：Redisson 分布式锁（有界等待循环，重试前重检 L1/L2）→ 单线程回写 DB → 写入 L2 + L1；
 *   锁竞争等待有总预算（单调时钟），预算耗尽/锁或 Redis 故障/中断均快速失败，不无锁回源
 * - L1 TTL=8s（Caffeine expireAfterWrite），L2 TTL 可配置（默认 60s + 随机偏移）
 * <p>
 * 一致性边界（AP 模型）：
 * - 主路径：RocketMQ 广播 → 各节点 evict L1（广播丢失时无自动重试，见下）
 * - Caffeine 8s TTL 仅是单节点单条目的本地过期上限，不构成全系统一致性上界：
 *   广播正常时旧值窗口通常远小于 8s；广播延迟/丢失时各节点旧值最多驻留至自身
 *   条目自然过期，当前无主动恢复保证
 * - 并发控制：Redisson 分布式锁防击穿
 * <p>
 * 空值哨兵与正常值共用对应的业务缓存（shopCache/voucherCache），无独立哨兵缓存。
 *
 * @author architecture-refactor
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MultiLevelCacheServiceImpl implements IMultiLevelCacheService {

    private final Cache<String, Object> shopCache;       // Caffeine L1: 商铺（含空值哨兵）
    private final Cache<String, Object> voucherCache;     // Caffeine L1: 优惠券（含空值哨兵）

    private final StringRedisTemplate stringRedisTemplate;
    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper;               // Spring Boot 自动注入，已含 JavaTimeModule

    /**
     * 空值哨兵对象（Caffeine 中使用）
     * <p>
     * 使用单例 Object 避免每次 new —— 既是空间优化，也方便用 == 进行恒等判断。
     */
    private static final Object NULL_SENTINEL = new Object();

    /**
     * Redis 中空值的字符串标记
     */
    private static final String NULL_SENTINEL_REDIS = "\0NULL\0";

    /**
     * 单次抢锁等待上限（毫秒）；实际等待还会受剩余总预算二次约束
     */
    private static final long LOCK_TRY_ONCE_MILLIS = 1000L;

    /**
     * 重建锁竞争等待总预算（纳秒，单调时钟 System.nanoTime 计量）。
     * <p>
     * 仅限制"抢锁 + 重试休眠"的累计等待，预算不因重试重置；
     * 不限制整个请求耗时，也不限制数据库调用耗时。
     */
    volatile long lockWaitBudgetNanos = TimeUnit.SECONDS.toNanos(3);

    /**
     * 单次抢锁失败后的休眠（毫秒）；同样受剩余预算约束。
     * 包可见非 final：测试注入小值以快速耗尽预算，避免真实长睡。
     */
    volatile long retrySleepMillis = 50L;

    /**
     * 单调时钟源（纳秒），默认 System.nanoTime。
     * 包可见非 final：测试注入可控时钟，确定性地模拟"缓存重检/Redis 读耗时超过剩余预算"，
     * 避免真实等待（cache-fix-03-r1）。
     */
    volatile LongSupplier nanoTimeSource = System::nanoTime;

    // ==================== L2 查询结果类型 ====================

    /**
     * L2 Redis 查询状态
     */
    private enum RedisLookupStatus {
        /** Redis 未命中（或脏数据已删除），需要降级查 DB */
        MISS,
        /** 命中空值哨兵：业务上不存在，直接返回 null，停止回源 */
        NULL_SENTINEL,
        /** 命中正常数据（空集合也是合法命中） */
        HIT
    }

    /**
     * L2 Redis 查询结果：用类型系统区分三种状态，避免 null 同时表达
     * "命中空值哨兵"和"未命中"两种语义（该歧义曾导致哨兵命中后仍抢锁回源 DB）
     */
    private static final class RedisLookup<T> {

        private final RedisLookupStatus status;
        private final T value;

        private RedisLookup(RedisLookupStatus status, T value) {
            this.status = status;
            this.value = value;
        }

        static <T> RedisLookup<T> miss() {
            return new RedisLookup<>(RedisLookupStatus.MISS, null);
        }

        static <T> RedisLookup<T> nullSentinel() {
            return new RedisLookup<>(RedisLookupStatus.NULL_SENTINEL, null);
        }

        static <T> RedisLookup<T> hit(T value) {
            return new RedisLookup<>(RedisLookupStatus.HIT, value);
        }

        boolean isHit() {
            return status == RedisLookupStatus.HIT;
        }

        boolean isNullSentinel() {
            return status == RedisLookupStatus.NULL_SENTINEL;
        }

        T value() {
            return value;
        }
    }

    // ==================== 读链路：单实体（Class<T>） ====================

    @Override
    public <T> T queryWithMultiLevelCache(
            String cacheType,
            Long id,
            Class<T> type,
            Function<Long, T> dbFallback,
            long redisTtlSeconds) {

        String redisKey = buildRedisKey(cacheType, id);
        Cache<String, Object> localCache = selectLocalCache(cacheType);

        // ── L1: Caffeine ──
        Object l1Value = localCache.getIfPresent(redisKey);
        if (l1Value != null) {
            if (l1Value == NULL_SENTINEL) {
                log.debug("L1 命中空值哨兵, key={}", redisKey);
                return null;
            }
            log.debug("L1 命中, key={}, type={}", redisKey, cacheType);
            return cast(l1Value, type);
        }

        // ── L2: Redis + 反序列化 + 回填 L1 ──
        RedisLookup<T> l2 = queryFromRedis(redisKey, type, localCache);
        if (l2.isHit()) {
            return l2.value();
        }
        if (l2.isNullSentinel()) {
            // 命中空值哨兵：业务上不存在，停止回源（不抢重建锁、不查 DB）
            return null;
        }

        // ── L3: DB + 防击穿锁 ──
        return queryFromDbWithLock(redisKey, id, type, dbFallback, localCache, redisTtlSeconds);
    }

    // ==================== 读链路：泛型集合（JavaType） ====================

    @Override
    public <T> T queryCollectionWithMultiLevelCache(
            String cacheType,
            Long id,
            JavaType javaType,
            Function<Long, T> dbFallback,
            long redisTtlSeconds) {

        String redisKey = buildRedisKey(cacheType, id);
        Cache<String, Object> localCache = selectLocalCache(cacheType);

        // ── L1: Caffeine ──
        Object l1Value = localCache.getIfPresent(redisKey);
        if (l1Value != null) {
            if (l1Value == NULL_SENTINEL) {
                log.debug("L1 命中空值哨兵, key={}", redisKey);
                return null;
            }
            log.debug("L1 命中(集合), key={}, type={}", redisKey, cacheType);
            @SuppressWarnings("unchecked")
            T result = (T) l1Value;
            return result;
        }

        // ── L2: Redis ──
        RedisLookup<T> l2 = queryCollectionFromRedis(redisKey, javaType, localCache);
        if (l2.isHit()) {
            return l2.value();
        }
        if (l2.isNullSentinel()) {
            // 命中空值哨兵：业务上不存在，停止回源（不抢重建锁、不查 DB）
            return null;
        }

        // ── L3: DB ──
        return queryCollectionFromDbWithLock(redisKey, id, javaType, dbFallback, localCache, redisTtlSeconds);
    }

    // ==================== 写链路（缓存失效） ====================

    @Override
    public void evictLocalCache(String cacheType, String key) {
        Cache<String, Object> localCache = selectLocalCache(cacheType);
        if (localCache != null) {
            // 空值哨兵与正常值共用同一业务缓存，一次 invalidate 同时清除两者
            localCache.invalidate(key);
            log.info("L1 本地缓存已失效, cacheType={}, key={}", cacheType, key);
        }
    }

    @Override
    public void evictRedisCache(String key) {
        stringRedisTemplate.delete(key);
        log.info("L2 Redis 缓存已删除, key={}", key);
    }

    // ==================== L2 Redis 查询（单实体） ====================

    /**
     * 读取 Redis 字符串值：连接等故障包装为 {@link CacheReconstructException} 快速失败，
     * 不开放无锁直接回源（防止 Redis 故障时全量流量压垮数据库）。
     */
    private String readRedisJson(String redisKey) {
        try {
            return stringRedisTemplate.opsForValue().get(redisKey);
        } catch (Exception e) {
            throw new CacheReconstructException("Redis 读取故障，快速失败（不直接回源数据库）, key=" + redisKey, e);
        }
    }

    /**
     * 查询 Redis + 反序列化 + 回填 Caffeine，空哨兵也处理
     *
     * @return 三态结果：HIT（正常数据，含空集合）/ NULL_SENTINEL（空值哨兵，停止回源）/ MISS（降级查 DB）
     */
    private <T> RedisLookup<T> queryFromRedis(String redisKey, Class<T> type, Cache<String, Object> localCache) {
        String redisJson = readRedisJson(redisKey);

        // Redis 命中空值哨兵（必须在 isNotBlank 之前检查！
        // "\0NULL\0" 中 NUL 不是空白符，isNotBlank 会返回 true，导致哨兵误入 JSON 反序列化分支）
        if (NULL_SENTINEL_REDIS.equals(redisJson)) {
            localCache.put(redisKey, NULL_SENTINEL);
            log.debug("L2 命中空值哨兵, key={}", redisKey);
            return RedisLookup.nullSentinel();
        }

        // Redis 命中正常数据
        if (StrUtil.isNotBlank(redisJson)) {
            try {
                T value = objectMapper.readValue(redisJson, type);
                localCache.put(redisKey, value);
                log.debug("L2 命中 → 回填 L1, key={}", redisKey);
                return RedisLookup.hit(value);
            } catch (Exception e) {
                log.error("L2 JSON 反序列化失败，删除脏缓存, key={}", redisKey, e);
                stringRedisTemplate.delete(redisKey);
                return RedisLookup.miss();  // 脏数据按未命中处理，降级查 DB
            }
        }

        return RedisLookup.miss();  // Redis Miss
    }

    // ==================== L2 Redis 查询（泛型集合） ====================

    /**
     * 查询 Redis + 反序列化 + 回填 Caffeine（泛型集合版本）
     *
     * @return 三态结果：HIT（正常数据，空集合也是合法命中）/ NULL_SENTINEL（空值哨兵，停止回源）/ MISS（降级查 DB）
     */
    private <T> RedisLookup<T> queryCollectionFromRedis(String redisKey, JavaType javaType, Cache<String, Object> localCache) {
        String redisJson = readRedisJson(redisKey);

        // Redis 命中空值哨兵（必须在 isNotBlank 之前检查！原因同 queryFromRedis）
        if (NULL_SENTINEL_REDIS.equals(redisJson)) {
            localCache.put(redisKey, NULL_SENTINEL);
            log.debug("L2 命中空值哨兵(集合), key={}", redisKey);
            return RedisLookup.nullSentinel();
        }

        if (StrUtil.isNotBlank(redisJson)) {
            try {
                T value = objectMapper.readValue(redisJson, javaType);
                localCache.put(redisKey, value);
                log.debug("L2 命中(集合) → 回填 L1, key={}", redisKey);
                return RedisLookup.hit(value);
            } catch (Exception e) {
                log.error("L2 集合 JSON 反序列化失败，删除脏缓存, key={}", redisKey, e);
                stringRedisTemplate.delete(redisKey);
                return RedisLookup.miss();  // 脏数据按未命中处理，降级查 DB
            }
        }

        return RedisLookup.miss();  // Redis Miss
    }

    // ==================== L3 DB 查询 + 防击穿锁（单实体） ====================

    /**
     * 有界等待的缓存重建：抢锁失败在总预算内循环重试（重试前重检 L1/L2），
     * 预算耗尽快速失败；成功持锁后 Double Check、回源 DB（每请求最多一次）。
     * <p>
     * 故障语义（cache-fix-03，r1 修正）：
     * - 预算仅限制锁竞争等待，不含 DB 调用耗时；每轮抢锁前在缓存重检与取得锁对象之后
     *   重新计算剩余预算（不复用本轮 Redis 查询前的旧值），耗尽抛 {@link CacheReconstructException}，
     *   不再开始下一次抢锁
     * - 中断：每轮抢锁前与持锁回源前均检查中断标记，发现即终止（保留标记、不访问数据库）；
     *   抢锁等待/重试休眠被中断时恢复标记并终止
     * - 锁服务/Redis 故障：快速失败，不开放无锁直接回源
     * - DB 回调异常原样传播，不触发第二次查询
     * - 缓存写入失败不影响已获得的业务结论（正常数据/不存在）
     */
    private <T> T queryFromDbWithLock(
            String redisKey, Long id, Class<T> type,
            Function<Long, T> dbFallback,
            Cache<String, Object> localCache, long redisTtlSeconds) {

        long deadlineNanos = nanoTimeSource.getAsLong() + lockWaitBudgetNanos;
        boolean retrying = false;

        while (true) {
            // 中断检查（每轮抢锁前）：发现中断立即终止（保留中断标记，不清除）——
            // 不再重检缓存、不再抢锁、不访问数据库
            if (Thread.currentThread().isInterrupted()) {
                throw new CacheReconstructException(
                        "缓存重建等待锁期间检测到线程中断，终止回源, key=" + redisKey);
            }

            if (retrying) {
                // 重试前重新检查缓存：其他线程可能已回填数据/哨兵（保持 HIT/MISS/NULL_SENTINEL 语义）
                Object l1Value = localCache.getIfPresent(redisKey);
                if (l1Value != null) {
                    if (l1Value == NULL_SENTINEL) {
                        log.debug("重试重检 L1 命中空值哨兵, key={}", redisKey);
                        return null;
                    }
                    log.debug("重试重检 L1 命中, key={}", redisKey);
                    return cast(l1Value, type);
                }
                RedisLookup<T> l2 = queryFromRedis(redisKey, type, localCache);
                if (l2.isHit()) {
                    return l2.value();
                }
                if (l2.isNullSentinel()) {
                    return null;
                }
            }

            RLock lock = redissonClient.getLock(LOCK_CACHE_RECONSTRUCT_KEY + redisKey);

            // 每次抢锁前重新计算剩余预算：必须在重检缓存与取得锁对象之后计算，
            // 不得复用本轮 Redis 查询前的旧值（重检 Redis 读可能已消耗大量预算）；
            // 预算耗尽则终止，不再开始下一次抢锁
            long remainingNanos = deadlineNanos - nanoTimeSource.getAsLong();
            if (remainingNanos <= 0) {
                throw new CacheReconstructException(
                        "缓存重建锁竞争等待预算耗尽（仅限锁等待，不含 DB 耗时）, key=" + redisKey);
            }

            boolean locked;
            try {
                // 单次等待受剩余总预算二次约束；不传 leaseTime → 看门狗自动续期
                long waitMillis = Math.min(LOCK_TRY_ONCE_MILLIS, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                locked = lock.tryLock(waitMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CacheReconstructException("缓存重建抢锁等待被中断，终止回源, key=" + redisKey, e);
            } catch (Exception e) {
                throw new CacheReconstructException("缓存重建锁服务故障，快速失败, key=" + redisKey, e);
            }

            if (!locked) {
                // 抢锁失败：预算内休眠后重试（未持锁，绝不进入释放逻辑）
                retrying = true;
                sleepWithinBudget(redisKey, deadlineNanos);
                continue;
            }

            // 本次成功持锁：只有这里才进入释放逻辑
            try {
                // ── Double Check（锁内二次查询，保持三态语义） ──
                RedisLookup<T> secondLookup = queryFromRedis(redisKey, type, localCache);
                if (secondLookup.isHit()) {
                    return secondLookup.value();
                }
                if (secondLookup.isNullSentinel()) {
                    // 锁内二次查询命中哨兵：其他线程已确认该数据不存在，停止回源
                    return null;
                }

                // ── 回源前中断检查：持锁状态下发现中断立即终止（保留中断标记、DB 未查询）；
                //    无论哪条路径退出，finally 都会安全释放锁 ──
                if (Thread.currentThread().isInterrupted()) {
                    throw new CacheReconstructException(
                            "缓存重建回源前检测到线程中断，终止回源（DB 未查询）, key=" + redisKey);
                }

                // ── 查 DB：每请求仅此一次；异常原样传播，不重试、不二次回源 ──
                T dbValue = dbFallback.apply(id);

                if (dbValue == null) {
                    cacheNullSentinel(redisKey, localCache);
                    return null;
                }

                cacheRealData(redisKey, dbValue, localCache, redisTtlSeconds);
                return dbValue;
            } finally {
                releaseLockQuietly(lock, redisKey);
            }
        }
    }

    // ==================== L3 DB 查询 + 防击穿锁（泛型集合） ====================

    /**
     * 有界等待的缓存重建（泛型集合版本），语义同 {@link #queryFromDbWithLock}：
     * 总预算循环重试（重试前重检 L1/L2，空集合为合法命中）、每轮抢锁前重新计算剩余预算、
     * 抢锁前与回源前检查中断标记、预算耗尽快速失败、锁/Redis 故障快速失败、
     * DB 回调每请求最多一次、缓存写入失败不影响业务结论。
     */
    private <T> T queryCollectionFromDbWithLock(
            String redisKey, Long id, JavaType javaType,
            Function<Long, T> dbFallback,
            Cache<String, Object> localCache, long redisTtlSeconds) {

        long deadlineNanos = nanoTimeSource.getAsLong() + lockWaitBudgetNanos;
        boolean retrying = false;

        while (true) {
            // 中断检查（每轮抢锁前）：发现中断立即终止（保留中断标记，不清除）——
            // 不再重检缓存、不再抢锁、不访问数据库
            if (Thread.currentThread().isInterrupted()) {
                throw new CacheReconstructException(
                        "缓存重建等待锁期间检测到线程中断，终止回源, key=" + redisKey);
            }

            if (retrying) {
                Object l1Value = localCache.getIfPresent(redisKey);
                if (l1Value != null) {
                    if (l1Value == NULL_SENTINEL) {
                        log.debug("重试重检 L1 命中空值哨兵(集合), key={}", redisKey);
                        return null;
                    }
                    log.debug("重试重检 L1 命中(集合), key={}", redisKey);
                    @SuppressWarnings("unchecked")
                    T l1Result = (T) l1Value;
                    return l1Result;
                }
                RedisLookup<T> l2 = queryCollectionFromRedis(redisKey, javaType, localCache);
                if (l2.isHit()) {
                    return l2.value();
                }
                if (l2.isNullSentinel()) {
                    return null;
                }
            }

            RLock lock = redissonClient.getLock(LOCK_CACHE_RECONSTRUCT_KEY + redisKey);

            // 每次抢锁前重新计算剩余预算：必须在重检缓存与取得锁对象之后计算，
            // 不得复用本轮 Redis 查询前的旧值；预算耗尽则终止，不再开始下一次抢锁
            long remainingNanos = deadlineNanos - nanoTimeSource.getAsLong();
            if (remainingNanos <= 0) {
                throw new CacheReconstructException(
                        "缓存重建锁竞争等待预算耗尽（仅限锁等待，不含 DB 耗时）, key=" + redisKey);
            }

            boolean locked;
            try {
                long waitMillis = Math.min(LOCK_TRY_ONCE_MILLIS, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                locked = lock.tryLock(waitMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CacheReconstructException("缓存重建抢锁等待被中断，终止回源, key=" + redisKey, e);
            } catch (Exception e) {
                throw new CacheReconstructException("缓存重建锁服务故障，快速失败, key=" + redisKey, e);
            }

            if (!locked) {
                retrying = true;
                sleepWithinBudget(redisKey, deadlineNanos);
                continue;
            }

            try {
                // ── Double Check（锁内二次查询，保持三态语义） ──
                RedisLookup<T> secondLookup = queryCollectionFromRedis(redisKey, javaType, localCache);
                if (secondLookup.isHit()) {
                    return secondLookup.value();
                }
                if (secondLookup.isNullSentinel()) {
                    // 锁内二次查询命中哨兵：其他线程已确认该数据不存在，停止回源
                    return null;
                }

                // ── 回源前中断检查：持锁状态下发现中断立即终止（保留中断标记、DB 未查询）；
                //    无论哪条路径退出，finally 都会安全释放锁 ──
                if (Thread.currentThread().isInterrupted()) {
                    throw new CacheReconstructException(
                            "缓存重建回源前检测到线程中断，终止回源（DB 未查询）, key=" + redisKey);
                }

                // ── 查 DB：每请求仅此一次；异常原样传播，不重试、不二次回源 ──
                T dbValue = dbFallback.apply(id);

                if (dbValue == null) {
                    cacheNullSentinel(redisKey, localCache);
                    return null;
                }

                cacheRealData(redisKey, dbValue, localCache, redisTtlSeconds);
                return dbValue;
            } finally {
                releaseLockQuietly(lock, redisKey);
            }
        }
    }

    // ==================== 锁等待与释放工具 ====================

    /**
     * 单次抢锁失败后的休眠：时长受剩余预算约束（截断到剩余毫秒数）。
     * 中断时恢复中断标记并终止（抛 CacheReconstructException，不再回源）。
     */
    private void sleepWithinBudget(String redisKey, long deadlineNanos) {
        long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - nanoTimeSource.getAsLong());
        long sleepMillis = Math.min(retrySleepMillis, remainingMillis);
        if (sleepMillis <= 0) {
            return;  // 预算已尽，下一轮立即超时退出
        }
        try {
            Thread.sleep(sleepMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CacheReconstructException("缓存重建等待被中断，终止回源, key=" + redisKey, e);
        }
    }

    /**
     * 释放重建锁：所有权检查或 unlock 的异常只记录，不向上传播——
     * 既不能掩盖 try 块中的原始业务异常，也不能把已获得的数据变成失败。
     */
    private void releaseLockQuietly(RLock lock, String redisKey) {
        try {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        } catch (Exception e) {
            log.error("释放缓存重建锁失败（不掩盖业务异常）, key={}", redisKey, e);
        }
    }

    // ==================== 缓存写入工具方法 ====================

    /**
     * DB 不存在 → 写入空值哨兵。
     * 写入失败（Redis/L1 故障）只记录：业务结论"不存在"已确认，不因缓存写失败而失败，
     * 也不触发第二次 DB 查询；Redis 未写成功则该 key 后续读仍会回源（行为同未缓存）。
     */
    private void cacheNullSentinel(String redisKey, Cache<String, Object> localCache) {
        try {
            localCache.put(redisKey, NULL_SENTINEL);
            stringRedisTemplate.opsForValue().set(
                    redisKey, NULL_SENTINEL_REDIS,
                    CACHE_NULL_REDIS_TTL + RandomUtil.randomLong(10),
                    TimeUnit.SECONDS);
            log.debug("DB 不存在 → 写入空值哨兵, key={}", redisKey);
        } catch (Exception e) {
            log.error("空值哨兵写入失败（返回不存在的结论不受影响）, key={}", redisKey, e);
        }
    }

    /**
     * 缓存重建数据写入两级缓存。
     * 写入失败只记录：已获得的 DB 结果正常返回，不触发第二次 DB 查询；
     * Redis 写失败时 L1 也不回填（两级行为保持一致，后续读按未缓存回源）。
     */
    private void cacheRealData(String redisKey, Object dbValue,
                               Cache<String, Object> localCache, long redisTtlSeconds) {
        try {
            String jsonToCache = objectMapper.writeValueAsString(dbValue);
            long ttlWithJitter = redisTtlSeconds + RandomUtil.randomLong(redisTtlSeconds / 5);
            stringRedisTemplate.opsForValue().set(redisKey, jsonToCache, ttlWithJitter, TimeUnit.SECONDS);
            localCache.put(redisKey, dbValue);
            log.info("缓存重建完成, key={}, redisTtl={}s", redisKey, ttlWithJitter);
        } catch (Exception e) {
            log.error("缓存写入失败（返回已查询结果不受影响）, key={}", redisKey, e);
        }
    }

    // ==================== 内部工具方法 ====================

    /**
     * 根据缓存类型路由到对应的 Caffeine Cache 实例
     */
    private Cache<String, Object> selectLocalCache(String cacheType) {
        switch (cacheType) {
            case "shop":
                return shopCache;
            case "voucher":
            case "voucher_shop":
                return voucherCache;
            default:
                log.warn("未知缓存类型 cacheType={}, 降级使用 shopCache", cacheType);
                return shopCache;
        }
    }

    /**
     * 构造 Redis key
     */
    private String buildRedisKey(String cacheType, Long id) {
        switch (cacheType) {
            case "shop":
                return RedisConstants.CACHE_SHOP_KEY + id;
            case "voucher":
                return RedisConstants.CACHE_VOUCHER_KEY + id;
            case "voucher_shop":
                return RedisConstants.CACHE_VOUCHER_KEY + "shop:" + id;
            default:
                return "cache:" + cacheType + ":" + id;
        }
    }

    /**
     * 类型安全转换（消除 unchecked cast 警告）
     */
    @SuppressWarnings("unchecked")
    private static <T> T cast(Object obj, Class<T> type) {
        if (type.isInstance(obj)) {
            return (T) obj;
        }
        throw new ClassCastException(
                String.format("缓存对象类型不匹配: expected=%s, actual=%s",
                        type.getName(), obj.getClass().getName()));
    }
}
