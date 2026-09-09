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
 * 1. Caffeine 命中零网络依赖、零对象拷贝 —— 直接返回不可变对象引用
 * 2. expireAfterWrite 设为 8 秒 —— 这只是单节点单条目的本地过期上限，
 *    不构成全系统一致性上界：广播正常时旧值窗口通常远小于 8s；
 *    广播延迟/丢失时各节点旧值最多驻留至自身条目自然过期，当前无主动恢复机制
 * 3. recordStats 开启统计 —— 仅提供命中率观测能力（当前无已实测的命中率结论）
 * 4. maximumSize 硬限制 —— 防止本地缓存撑爆 JVM 堆内存
 * <p>
 * 为什么是 8 秒？
 * - 足够短：即使 RocketMQ 广播消息延迟/丢失，本地旧值的驻留也有明确上限（符合 AP 模型）
 * - 足够长：对热 key 而言，8s 内的重复请求全部本地命中，省去 N 次 Redis 网络往返
 * <p>
 * 空值哨兵（防穿透标记）与正常值共用下方对应业务缓存（shopCache/voucherCache），
 * 不设独立哨兵缓存；本地失效一次 invalidate 即同时清除正常值与哨兵。
 *
 * @author architecture-refactor
 */
@Slf4j
@Configuration
public class CaffeineConfig {

    /**
     * 商铺缓存（L1）：正常值与空值哨兵共用本缓存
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
     * 优惠券缓存（L1）：正常值与空值哨兵共用本缓存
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
}
