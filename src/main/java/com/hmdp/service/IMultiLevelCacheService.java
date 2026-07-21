package com.hmdp.service;

import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * 多级缓存服务接口（Caffeine L1 → Redis L2 → DB L3）
 *
 * @author architecture-refactor
 */
public interface IMultiLevelCacheService {

    /**
     * 三级缓存读（防击穿 + 防穿透 + 防雪崩）
     *
     * @param cacheType       缓存类型标识（"shop" / "voucher"），用于路由到正确的 Caffeine Cache
     * @param id              实体主键 ID
     * @param type            VO 的 Class（用于 JSON 反序列化）
     * @param dbFallback      DB 查询回调（Service 层负责 Entity → VO 转换后返回）
     * @param redisTtlSeconds Redis 缓存过期时间（秒）
     * @param <T>             VO 类型
     * @return 缓存 VO，不存在则返回 null
     */
    <T> T queryWithMultiLevelCache(
            String cacheType,
            Long id,
            Class<T> type,
            Function<Long, T> dbFallback,
            long redisTtlSeconds
    );

    /**
     * 清除本地 Caffeine 缓存（由 RocketMQ 广播消费者调用）
     *
     * @param cacheType 缓存类型标识
     * @param key       缓存 key
     */
    void evictLocalCache(String cacheType, String key);

    /**
     * 删除 Redis 缓存
     *
     * @param key Redis key
     */
    void evictRedisCache(String key);
}
