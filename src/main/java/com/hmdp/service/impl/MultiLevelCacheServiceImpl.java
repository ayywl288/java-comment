package com.hmdp.service.impl;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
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

import static com.hmdp.utils.RedisConstants.*;

/**
 * 多级缓存服务实现
 * <p>
 * 三级读链路：Caffeine(L1) → Redis(L2) → DB(L3)
 * <p>
 * 关键设计决策：
 * - L1 命中：零网络、零拷贝（直接返回不可变对象引用），< 1μs 延迟
 * - L1 未命中 → L2 命中：JSON 反序列化 → 写入 L1 → 返回（仅首次有反序列化开销）
 * - L1 + L2 均未命中：Redisson 分布式锁 → 单线程回写 DB → 写入 L2 + L1
 * - L1 TTL=8s（Caffeine expireAfterWrite），L2 TTL 可配置（默认 60s + 随机偏移）
 * <p>
 * 一致性保障（AP 模型）：
 * - 主路径：RocketMQ 广播 → 各节点立即 evict L1
 * - 兜底：Caffeine 8s TTL → 最坏情况 8s 后自动过期
 * - 并发控制：Redisson 分布式锁防击穿
 *
 * @author architecture-refactor
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MultiLevelCacheServiceImpl implements IMultiLevelCacheService {

    private final Cache<String, Object> shopCache;       // Caffeine L1: 商铺
    private final Cache<String, Object> voucherCache;     // Caffeine L1: 优惠券
    private final Cache<String, Object> nullValueCache;   // Caffeine L1: 空值哨兵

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
            localCache.invalidate(key);
            nullValueCache.invalidate(key);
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
     * 查询 Redis + 反序列化 + 回填 Caffeine，空哨兵也处理
     *
     * @return 三态结果：HIT（正常数据，含空集合）/ NULL_SENTINEL（空值哨兵，停止回源）/ MISS（降级查 DB）
     */
    private <T> RedisLookup<T> queryFromRedis(String redisKey, Class<T> type, Cache<String, Object> localCache) {
        String redisJson = stringRedisTemplate.opsForValue().get(redisKey);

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
        String redisJson = stringRedisTemplate.opsForValue().get(redisKey);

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

    private <T> T queryFromDbWithLock(
            String redisKey, Long id, Class<T> type,
            Function<Long, T> dbFallback,
            Cache<String, Object> localCache, long redisTtlSeconds) {

        String lockKey = LOCK_CACHE_RECONSTRUCT_KEY + redisKey;
        RLock lock = redissonClient.getLock(lockKey);

        try {
            // waitTime=1s，不传 leaseTime → 看门狗自动续期
            if (!lock.tryLock(1, TimeUnit.SECONDS)) {
                log.debug("获取重建锁失败，休眠重试, key={}", redisKey);
                Thread.sleep(50);
                return queryWithMultiLevelCache(
                        extractCacheTypeFromKey(redisKey), id, type, dbFallback, redisTtlSeconds);
            }

            // ── Double Check ──
            RedisLookup<T> secondLookup = queryFromRedis(redisKey, type, localCache);
            if (secondLookup.isHit()) {
                return secondLookup.value();
            }
            if (secondLookup.isNullSentinel()) {
                // 锁内二次查询命中哨兵：其他线程已确认该数据不存在，停止回源（锁由 finally 释放）
                return null;
            }

            // ── 查 DB ──
            T dbValue = dbFallback.apply(id);

            if (dbValue == null) {
                cacheNullSentinel(redisKey, localCache);
                return null;
            }

            cacheRealData(redisKey, dbValue, localCache, redisTtlSeconds);
            return dbValue;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("缓存重建被中断, key={}", redisKey, e);
            return dbFallback.apply(id);
        } catch (Exception e) {
            log.error("缓存重建异常, key={}", redisKey, e);
            return dbFallback.apply(id);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    // ==================== L3 DB 查询 + 防击穿锁（泛型集合） ====================

    private <T> T queryCollectionFromDbWithLock(
            String redisKey, Long id, JavaType javaType,
            Function<Long, T> dbFallback,
            Cache<String, Object> localCache, long redisTtlSeconds) {

        String lockKey = LOCK_CACHE_RECONSTRUCT_KEY + redisKey;
        RLock lock = redissonClient.getLock(lockKey);

        try {
            if (!lock.tryLock(1, TimeUnit.SECONDS)) {
                log.debug("获取重建锁失败(集合)，休眠重试, key={}", redisKey);
                Thread.sleep(50);
                return queryCollectionWithMultiLevelCache(
                        extractCacheTypeFromKey(redisKey), id, javaType, dbFallback, redisTtlSeconds);
            }

            // ── Double Check ──
            RedisLookup<T> secondLookup = queryCollectionFromRedis(redisKey, javaType, localCache);
            if (secondLookup.isHit()) {
                return secondLookup.value();
            }
            if (secondLookup.isNullSentinel()) {
                // 锁内二次查询命中哨兵：其他线程已确认该数据不存在，停止回源（锁由 finally 释放）
                return null;
            }

            // ── 查 DB ──
            T dbValue = dbFallback.apply(id);

            if (dbValue == null) {
                cacheNullSentinel(redisKey, localCache);
                return null;
            }

            cacheRealData(redisKey, dbValue, localCache, redisTtlSeconds);
            return dbValue;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("缓存重建被中断(集合), key={}", redisKey, e);
            return dbFallback.apply(id);
        } catch (Exception e) {
            log.error("缓存重建异常(集合), key={}", redisKey, e);
            return dbFallback.apply(id);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    // ==================== 缓存写入工具方法 ====================

    private void cacheNullSentinel(String redisKey, Cache<String, Object> localCache) {
        localCache.put(redisKey, NULL_SENTINEL);
        stringRedisTemplate.opsForValue().set(
                redisKey, NULL_SENTINEL_REDIS,
                CACHE_NULL_REDIS_TTL + RandomUtil.randomLong(10),
                TimeUnit.SECONDS);
        log.debug("DB 不存在 → 写入空值哨兵, key={}", redisKey);
    }

    private void cacheRealData(String redisKey, Object dbValue,
                               Cache<String, Object> localCache, long redisTtlSeconds) {
        try {
            String jsonToCache = objectMapper.writeValueAsString(dbValue);
            long ttlWithJitter = redisTtlSeconds + RandomUtil.randomLong(redisTtlSeconds / 5);
            stringRedisTemplate.opsForValue().set(redisKey, jsonToCache, ttlWithJitter, TimeUnit.SECONDS);
            localCache.put(redisKey, dbValue);
            log.info("缓存重建完成, key={}, redisTtl={}s", redisKey, ttlWithJitter);
        } catch (Exception e) {
            log.error("缓存序列化写入失败, key={}", redisKey, e);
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
     * 从 Redis key 反推 cacheType（用于递归调用时重建参数）
     */
    private String extractCacheTypeFromKey(String redisKey) {
        if (redisKey.startsWith(CACHE_SHOP_KEY)) return "shop";
        if (redisKey.contains("shop:")) return "voucher_shop";
        if (redisKey.startsWith(CACHE_VOUCHER_KEY)) return "voucher";
        return "shop";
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
