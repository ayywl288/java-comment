package com.hmdp.service.impl;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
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

    // ==================== 读链路 ====================

    @Override
    public <T> T queryWithMultiLevelCache(
            String cacheType,
            Long id,
            Class<T> type,
            Function<Long, T> dbFallback,
            long redisTtlSeconds) {

        String redisKey = buildRedisKey(cacheType, id);
        Cache<String, Object> localCache = selectLocalCache(cacheType);

        // ──────────────────────────────────────────
        // 第一步：查 L1（Caffeine 本地缓存）
        // ──────────────────────────────────────────
        Object l1Value = localCache.getIfPresent(redisKey);
        if (l1Value != null) {
            if (l1Value == NULL_SENTINEL) {
                log.debug("L1 命中空值哨兵, key={}", redisKey);
                return null;
            }
            log.debug("L1 命中, key={}, type={}", redisKey, cacheType);
            return cast(l1Value, type);
        }

        // ──────────────────────────────────────────
        // 第二步：查 L2（Redis 分布式缓存）
        // ──────────────────────────────────────────
        String redisJson = stringRedisTemplate.opsForValue().get(redisKey);
        if (StrUtil.isNotBlank(redisJson)) {
            // Redis 命中 → 反序列化 → 写入 L1 → 返回
            try {
                T value = objectMapper.readValue(redisJson, type);
                localCache.put(redisKey, value);
                log.debug("L2 命中 → 回填 L1, key={}, type={}", redisKey, cacheType);
                return value;
            } catch (Exception e) {
                // JSON 反序列化异常 —— 可能数据损坏，删除 Redis 脏数据后降级查 DB
                log.error("L2 JSON 反序列化失败，删除脏缓存后降级查 DB, key={}", redisKey, e);
                stringRedisTemplate.delete(redisKey);
            }
        }

        // Redis 返回空串 → 空值哨兵 → 返回 null（防穿透）
        if (NULL_SENTINEL_REDIS.equals(redisJson)) {
            nullValueCache.put(redisKey, NULL_SENTINEL);
            log.debug("L2 命中空值哨兵, key={}", redisKey);
            return null;
        }

        // ──────────────────────────────────────────
        // 第三步：L1 + L2 均未命中 → 查 DB（防击穿）
        // ──────────────────────────────────────────
        String lockKey = LOCK_CACHE_RECONSTRUCT_KEY + redisKey;
        RLock lock = redissonClient.getLock(lockKey);
        T dbValue;

        try {
            // 尝试获取分布式锁
            // waitTime=1s：最多等 1 秒，超过则放弃等待、休眠重试
            // 不传 leaseTime → Redisson 看门狗自动续期（默认 30s 锁，每 10s 续一次）
            // 避免 DB 慢查询 > 固定 leaseTime 导致的"幽灵锁释放 → 多线程击穿 DB"
            if (!lock.tryLock(1, TimeUnit.SECONDS)) {
                // 获取锁失败 → 其他线程正在重建缓存 → 短暂休眠后递归重试
                log.debug("获取重建锁失败，休眠重试, key={}", redisKey);
                Thread.sleep(50);
                return queryWithMultiLevelCache(cacheType, id, type, dbFallback, redisTtlSeconds);
            }

            // 获取锁成功 → Double Check（可能其他线程已完成重建）
            redisJson = stringRedisTemplate.opsForValue().get(redisKey);
            if (StrUtil.isNotBlank(redisJson)) {
                try {
                    T value = objectMapper.readValue(redisJson, type);
                    localCache.put(redisKey, value);
                    log.debug("DoubleCheck L2 已存在，无需重建, key={}", redisKey);
                    return value;
                } catch (Exception e) {
                    log.error("DoubleCheck JSON 反序列化失败, key={}", redisKey, e);
                    stringRedisTemplate.delete(redisKey);
                }
            }

            // ──────────────────────────────────────────
            // 第四步：查 DB 并回写双层缓存
            // ──────────────────────────────────────────
            dbValue = dbFallback.apply(id);

            if (dbValue == null) {
                // DB 中不存在 → 写入空值哨兵（防穿透）
                nullValueCache.put(redisKey, NULL_SENTINEL);
                stringRedisTemplate.opsForValue().set(
                        redisKey,
                        NULL_SENTINEL_REDIS,
                        CACHE_NULL_REDIS_TTL + RandomUtil.randomLong(10),
                        TimeUnit.SECONDS
                );
                log.debug("DB 不存在 → 写入空值哨兵, key={}", redisKey);
                return null;
            }

            // DB 存在 → 序列化写入 Redis（L2）+ Caffeine（L1）
            String jsonToCache = objectMapper.writeValueAsString(dbValue);
            long ttlWithJitter = redisTtlSeconds + RandomUtil.randomLong(redisTtlSeconds / 5);
            stringRedisTemplate.opsForValue().set(redisKey, jsonToCache, ttlWithJitter, TimeUnit.SECONDS);
            localCache.put(redisKey, dbValue);
            log.info("缓存重建完成, key={}, redisTtl={}s", redisKey, ttlWithJitter);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("缓存重建被中断, key={}", redisKey, e);
            // 中断时降级：尝试直接查 DB
            return dbFallback.apply(id);
        } catch (Exception e) {
            log.error("缓存重建异常, key={}", redisKey, e);
            // 其他异常：降级直接查 DB
            return dbFallback.apply(id);
        } finally {
            // 无论如何释放锁
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }

        return dbValue;
    }

    // ==================== 写链路（缓存失效） ====================

    @Override
    public void evictLocalCache(String cacheType, String key) {
        Cache<String, Object> localCache = selectLocalCache(cacheType);
        if (localCache != null) {
            localCache.invalidate(key);
            // 同时清理空值缓存
            nullValueCache.invalidate(key);
            log.info("L1 本地缓存已失效, cacheType={}, key={}", cacheType, key);
        }
    }

    @Override
    public void evictRedisCache(String key) {
        stringRedisTemplate.delete(key);
        log.info("L2 Redis 缓存已删除, key={}", key);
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
                return voucherCache;
            default:
                log.warn("未知缓存类型, cacheType={}, 降级使用 shopCache", cacheType);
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
