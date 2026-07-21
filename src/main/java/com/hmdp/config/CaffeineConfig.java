package com.hmdp.config;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * Caffeine 本地缓存（L1）配置
 * <p>
 * 核心原则：
 * 1. Caffeine 命中必须做到零网络依赖、零对象拷贝 —— 直接返回不可变对象引用
 * 2. expireAfterWrite 设为 8 秒 —— 短 TTL 兜底 RocketMQ 广播延迟，保证最终一致性 ≤ 8s
 * 3. recordStats 开启统计 —— 用于监控命中率，验证 L1 是否拦截了 >90% 流量
 * 4. maximumSize 硬限制 —— 防止本地缓存撑爆 JVM 堆内存
 * <p>
 * 为什么是 8 秒？
 * - 足够短：即使 RocketMQ 广播消息延迟/丢失，脏数据窗口 ≤ 8s（符合 AP 模型）
 * - 足够长：对热 key 而言，8s 内的重复请求全部本地命中，省去 N 次 Redis 网络往返
 *
 * @author architecture-refactor
 */
@Slf4j
@Configuration
public class CaffeineConfig {

    /**
     * 商铺缓存（L1）
     * <p>
     * 容量估算：假设 10,000 个商铺，每个 ShopCacheVO ≈ 2KB → 20MB 内存
     */
    @Bean
    public Cache<String, Object> shopCache() {
        Cache<String, Object> cache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterWrite(8, TimeUnit.SECONDS)
                .recordStats()
                .removalListener((key, value, cause) ->
                        log.debug("Caffeine[shop] 淘汰: key={}, cause={}", key, cause))
                .build();
        log.info("Caffeine[shop] L1 缓存初始化完成: maximumSize=10000, expireAfterWrite=8s");
        return cache;
    }

    /**
     * 优惠券缓存（L1）
     * <p>
     * 容量估算：假设 5,000 个优惠券，每个 VoucherCacheVO ≈ 1KB → 5MB 内存
     */
    @Bean
    public Cache<String, Object> voucherCache() {
        Cache<String, Object> cache = Caffeine.newBuilder()
                .maximumSize(5_000)
                .expireAfterWrite(8, TimeUnit.SECONDS)
                .recordStats()
                .removalListener((key, value, cause) ->
                        log.debug("Caffeine[voucher] 淘汰: key={}, cause={}", key, cause))
                .build();
        log.info("Caffeine[voucher] L1 缓存初始化完成: maximumSize=5000, expireAfterWrite=8s");
        return cache;
    }

    /**
     * 缓存空值穿透标记专用缓存（L1）
     * <p>
     * 容量小、TTL 短，专门存储已确认不存在的 key，防止穿透到 DB。
     */
    @Bean
    public Cache<String, Object> nullValueCache() {
        Cache<String, Object> cache = Caffeine.newBuilder()
                .maximumSize(1_000)
                .expireAfterWrite(5, TimeUnit.SECONDS)
                .recordStats()
                .build();
        log.info("Caffeine[nullValue] L1 空值缓存初始化完成: maximumSize=1000, expireAfterWrite=5s");
        return cache;
    }
}
