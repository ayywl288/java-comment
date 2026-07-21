package com.hmdp.service;

import com.fasterxml.jackson.databind.JavaType;

import java.util.function.Function;

/**
 * 多级缓存服务接口（Caffeine L1 → Redis L2 → DB L3）
 *
 * @author architecture-refactor
 */
public interface IMultiLevelCacheService {

    /**
     * 三级缓存读——单实体（防击穿 + 防穿透 + 防雪崩）
     * <p>
     * 适用于 Shop、Voucher 等单条记录查询，Jackson 反序列化使用 {@code Class<T>}。
     *
     * @param cacheType       缓存类型标识（"shop"/"voucher"），路由到对应的 Caffeine Cache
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
     * 三级缓存读——泛型集合（防击穿 + 防穿透 + 防雪崩）
     * <p>
     * 适用于"按 shopId 查 List&lt;VoucherCacheVO&gt;"这类泛型场景。
     * 因为 Jackson 的 {@code readValue(json, List.class)} 会丢失内部类型信息，
     * 所以需要传入 {@link JavaType}（通过 {@code TypeFactory.constructCollectionType} 构建）。
     * <p>
     * 使用示例：
     * <pre>{@code
     * JavaType javaType = objectMapper.getTypeFactory()
     *     .constructCollectionType(List.class, VoucherCacheVO.class);
     * }</pre>
     *
     * @param cacheType       缓存类型标识
     * @param id              查询参数 ID（如 shopId）
     * @param javaType        Jackson JavaType（用于正确反序列化泛型集合）
     * @param dbFallback      DB 查询回调
     * @param redisTtlSeconds Redis 缓存过期时间（秒）
     * @param <T>             VO 类型（如 {@code List<VoucherCacheVO>}）
     * @return 缓存结果，不存在则返回 null
     */
    <T> T queryCollectionWithMultiLevelCache(
            String cacheType,
            Long id,
            JavaType javaType,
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
