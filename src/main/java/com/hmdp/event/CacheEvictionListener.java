package com.hmdp.event;

import com.hmdp.mq.CacheEvictionProducer;
import com.hmdp.service.IMultiLevelCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * 缓存失效事件监听器（AFTER_COMMIT 阶段）
 * <p>
 * 职责：数据库事务真正提交成功后，执行"删除 Redis 展示缓存 → 发送 Caffeine 失效广播"。
 * 事务回滚时 Spring 不触发 AFTER_COMMIT 监听器，缓存操作自动跳过。
 * <p>
 * 关键设计：
 * 1. {@code fallbackExecution = true}：无事务上下文时事件照常执行，
 *    避免复用入口在非事务环境下静默丢弃失效任务
 * 2. 顺序与策略：先删 Redis（L2 立即生效），删除失败则记录失败阶段与 key、
 *    停止本次广播——不宣称缓存已一致；删除成功后发送广播
 * 3. 全流程吞异常：监听器在提交之后同步执行，若异常传播到调用方，用户会看到
 *    "失败"，但 DB 实际已提交——因此提交后的失效失败只记录，不改写业务结果
 * 4. 本机制提供的是"提交后失效"，不等于强一致，已知边界：
 *    - Redis 删除失败与广播丢失均不自动重试，残留数据不会主动补偿；
 *    - 各节点 Caffeine 旧值最多驻留至自身 expireAfterWrite(8s) 自然过期，
 *      8s 只是单节点本地缓存的驻留上限，不能保证整个系统 8s 内一致；
 *    - "DB 提交 → 缓存删除"窗口内，并发旧读回填旧值的边界仍然存在
 *
 * @author cache-fix-02
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CacheEvictionListener {

    private final IMultiLevelCacheService multiLevelCacheService;
    private final CacheEvictionProducer cacheEvictionProducer;

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onCacheEviction(CacheEvictionEvent event) {
        String cacheType = event.getCacheType();
        String redisKey = event.getRedisKey();
        try {
            // 1. 删除 Redis 展示缓存（L2）；失败则停止本次广播
            try {
                multiLevelCacheService.evictRedisCache(redisKey);
            } catch (Exception e) {
                log.error("提交后 Redis 展示缓存删除失败，停止本次广播, phase=AFTER_COMMIT, cacheType={}, key={}",
                        cacheType, redisKey, e);
                return;
            }

            // 2. 发送 Caffeine 失效广播；发送结果明确判定，失败仅记录（TTL 兜底）
            boolean sent = cacheEvictionProducer.sendCacheEvictionMessage(cacheType, redisKey);
            if (!sent) {
                log.error("提交后缓存失效广播未确认成功, phase=AFTER_COMMIT, cacheType={}, key={}",
                        cacheType, redisKey);
            } else {
                log.info("提交后缓存失效完成, phase=AFTER_COMMIT, cacheType={}, key={}", cacheType, redisKey);
            }
        } catch (Exception e) {
            // 兜底：任何提交后协调异常都不能传播给业务调用方（DB 已提交，不可改写业务结果）
            log.error("提交后缓存失效协调异常, phase=AFTER_COMMIT, cacheType={}, key={}",
                    cacheType, redisKey, e);
        }
    }
}
