package com.hmdp.event;

/**
 * 缓存失效事件（事务提交后由 {@link CacheEvictionListener} 处理）
 * <p>
 * 只携带稳定的失效定位信息（缓存类型 + Redis key），不引用业务实体对象——
 * 发布后实体可能被继续修改，携带引用会造成跨阶段可变状态。
 * <p>
 * 发布方：事务方法内（ShopServiceImpl / VoucherServiceImpl）；
 * 处理时机：AFTER_COMMIT，见 {@link CacheEvictionListener}。
 *
 * @author cache-fix-02
 */
public class CacheEvictionEvent {

    /** 缓存类型标识（"shop" / "voucher_shop"），用于消费者路由 Caffeine 实例 */
    private final String cacheType;

    /** 需删除的 Redis 展示缓存完整 key（如 "cache:shop:1"） */
    private final String redisKey;

    public CacheEvictionEvent(String cacheType, String redisKey) {
        this.cacheType = cacheType;
        this.redisKey = redisKey;
    }

    public String getCacheType() {
        return cacheType;
    }

    public String getRedisKey() {
        return redisKey;
    }

    @Override
    public String toString() {
        return "CacheEvictionEvent{cacheType='" + cacheType + "', redisKey='" + redisKey + "'}";
    }
}
