package com.hmdp.job;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 秒杀事务流水对账任务（ZSET 时间索引 + 滑动窗口版）
 * <p>
 * 功能：检测 RocketMQ 事务消息丢失导致的 "Redis 已扣库存但 DB 无订单" 的数据不一致，
 * 并自动执行 Redis 补偿回滚。
 * <p>
 * 为什么用 ZSET 而不是 SCAN？
 * Redis ZSET 底层由跳表（SkipList）实现，ZRANGEBYSCORE 时间复杂度为 O(log N + M)，
 * N 为总元素数，M 为返回元素数。即使 ZSET 中有百万级 orderId，范围查询依然在微秒级。
 * 而 SCAN 需要遍历整个 key 空间，在高并发秒杀场景下会造成 Redis CPU 飙高和网卡 I/O 抖动。
 * <p>
 * 滑动窗口设计（5 分钟缓冲）：
 * - 只处理创建时间 > 5 分钟的 orderId，给 RocketMQ Consumer 充足的
 *   重试时间（maxReconsumeTimes=3）和网络抖动缓冲
 * - 处于 0~5 分钟窗口内的最新数据直接跳过，由 Consumer 异步处理
 * <p>
 * 补偿流程：
 * <ol>
 *   <li>ZRANGEBYSCORE seckill:tx:zset 0 (now-300) → 拉取 >5min 的待对账 orderId</li>
 *   <li>批量查询 MySQL tb_voucher_order 是否存在</li>
 *   <li>若订单存在 → ZREM 清理索引（正常流转）</li>
 *   <li>若订单不存在 → 执行补偿 Lua：
 *       INCRBY stock +1 | SREM users | HSET status=CANCELLED | ZREM zset</li>
 * </ol>
 * <p>
 * Consumer 防碰撞：
 * Consumer 在写 DB 前会检查 seckill:tx:{orderId} status 是否为 CANCELLED，
 * 若已 CANCELLED 则中断落盘。因此即使对账任务与 Consumer 并发执行，也不会出现
 * "补偿恢复库存后 Consumer 又写入订单" 的超卖问题。
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillReconciliationJob {

    private final StringRedisTemplate stringRedisTemplate;
    private final VoucherOrderMapper voucherOrderMapper;
    private final RedissonClient redissonClient;

    private static final String LOCK_KEY_PREFIX = "lock:order:";

    /**
     * 对账补偿 Lua 脚本
     */
    private static final DefaultRedisScript<Long> COMPENSATE_SCRIPT;

    static {
        COMPENSATE_SCRIPT = new DefaultRedisScript<>();
        COMPENSATE_SCRIPT.setLocation(new ClassPathResource("seckill_compensate.lua"));
        COMPENSATE_SCRIPT.setResultType(Long.class);
    }

    /**
     * 每 10 分钟执行一次对账
     * <p>
     * Cron: 秒 分 时 日 月 周 → 每小时的 0,10,20,30,40,50 分触发
     */
    @Scheduled(cron = "0 */10 * * * ?")
    public void reconcile() {
        log.info("========== 秒杀对账任务开始 ==========");

        long now = System.currentTimeMillis() / 1000;
        long cutoff = now - RedisConstants.RECONCILIATION_WINDOW_SECONDS; // 5 分钟前
        long expiredThreshold = now - RedisConstants.SECKILL_TX_TTL;      // 15 分钟前（TTL 到期）

        try {
            // ===== 步骤 1：清理 ZSET 中已过期的索引（超过 TTL 的 orderId） =====
            Long removed = stringRedisTemplate.opsForZSet()
                    .removeRangeByScore(RedisConstants.SECKILL_TX_ZSET_KEY, 0, expiredThreshold);
            if (removed != null && removed > 0) {
                log.debug("清理 ZSET 过期索引：{} 条（score < {}）", removed, expiredThreshold);
            }

            // ===== 步骤 2：ZRANGEBYSCORE 拉取 > 5 分钟的待对账 orderId =====
            // O(log N + M)：跳表范围查询，10 万级索引也只需微秒级
            Set<String> orderIds = stringRedisTemplate.opsForZSet()
                    .rangeByScore(RedisConstants.SECKILL_TX_ZSET_KEY, 0, cutoff);

            if (orderIds == null || orderIds.isEmpty()) {
                log.info("对账任务：无待对账订单（cutoff={}），ZSET 状态正常", cutoff);
                return;
            }

            log.info("对账任务：拉取到 {} 条待对账订单（score < {}）", orderIds.size(), cutoff);

            // ===== 步骤 3：逐条对账 =====
            int normalCount = 0;
            int lostCount = 0;

            for (String orderIdStr : orderIds) {
                try {
                    // 3a. 从事务流水 Hash 中获取 voucherId 和 userId
                    String txKey = RedisConstants.SECKILL_TX_KEY + orderIdStr;
                    Map<Object, Object> txData = stringRedisTemplate.opsForHash().entries(txKey);

                    if (txData.isEmpty()) {
                        // TX key 已过期（在 ZSET 中存在但 Hash 已 TTL 过期）
                        // 正常情况：订单已落库且超过 15 分钟，安全清理 ZSET 索引
                        stringRedisTemplate.opsForZSet()
                                .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr);
                        log.debug("TX key 已过期，清理 ZSET 索引, orderId={}", orderIdStr);
                        continue;
                    }

                    // 3b. 查询 MySQL 订单是否已落库
                    Long orderId = Long.parseLong(orderIdStr);
                    VoucherOrder order = voucherOrderMapper.selectById(orderId);

                    if (order != null) {
                        // 订单已正常落库 → 仅清理 ZSET 索引（TX Hash 由 TTL 自然过期）
                        stringRedisTemplate.opsForZSet()
                                .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr);
                        normalCount++;
                        log.debug("对账正常：orderId={} 已在 MySQL 落库，清理 ZSET 索引", orderId);
                        continue;
                    }

                    // 3c. 订单未落库 → 消息丢失！执行补偿
                    String voucherId = getField(txData, "voucherId");
                    String userId = getField(txData, "userId");

                    if (voucherId == null || userId == null) {
                        log.error("对账异常：orderId={} 的 TX Hash 缺少 voucherId/userId，跳过补偿", orderId);
                        continue;
                    }

                    log.error("对账异常：orderId={} Redis已扣库存但MySQL无订单，执行补偿, voucherId={}, userId={}",
                            orderId, voucherId, userId);

                    // 获取用户级分布式锁，与 Consumer 互斥，防止 TOCTOU 竞态
                    RLock userLock = redissonClient.getLock(LOCK_KEY_PREFIX + userId);
                    boolean lockAcquired = false;
                    try {
                        lockAcquired = userLock.tryLock(3, TimeUnit.SECONDS);
                        if (!lockAcquired) {
                            log.warn("对账补偿获取用户锁失败，跳过本单下次重试, orderId={}, userId={}", orderId, userId);
                            continue;
                        }

                        // Double Check：持有锁后再次确认 MySQL 是否已落库
                        VoucherOrder doubleCheck = voucherOrderMapper.selectById(orderId);
                        if (doubleCheck != null) {
                            // Consumer 在锁竞争期间已完成落库 → 仅清理 ZSET 索引
                            stringRedisTemplate.opsForZSet()
                                    .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr);
                            log.info("对账 Double Check：orderId={} 已落库（Consumer 抢先完成），跳过补偿", orderId);
                            continue;
                        }

                        // 执行补偿 Lua（原子操作：INCRBY stock + SREM users + HSET CANCELLED + ZREM zset）
                        List<String> keys = Arrays.asList(
                                RedisConstants.SECKILL_STOCK_KEY + voucherId,   // KEYS[1]
                                RedisConstants.SECKILL_USERS_KEY + voucherId,   // KEYS[2]
                                RedisConstants.SECKILL_TX_KEY + orderIdStr,     // KEYS[3]
                                RedisConstants.SECKILL_TX_ZSET_KEY              // KEYS[4]
                        );

                        stringRedisTemplate.execute(
                                COMPENSATE_SCRIPT,
                                keys,
                                userId,      // ARGV[1]
                                orderIdStr   // ARGV[2]
                        );

                        lostCount++;
                        log.info("补偿完成：orderId={} 已回滚 Redis 库存并标记 CANCELLED", orderId);

                    } finally {
                        if (lockAcquired && userLock.isHeldByCurrentThread()) {
                            userLock.unlock();
                        }
                    }

                } catch (Exception e) {
                    log.error("对账任务处理单条异常, orderId={}", orderIdStr, e);
                }
            }

            log.info("========== 秒杀对账任务完成：正常={}, 补偿={}, 总计={} ==========",
                    normalCount, lostCount, orderIds.size());

        } catch (Exception e) {
            log.error("========== 秒杀对账任务异常 ==========", e);
        }
    }

    /**
     * 安全获取 Hash 字段值
     */
    private String getField(Map<Object, Object> map, String field) {
        Object value = map.get(field);
        return value != null ? value.toString() : null;
    }
}
