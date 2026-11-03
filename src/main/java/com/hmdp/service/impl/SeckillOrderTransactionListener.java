package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_TX_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_TX_TTL;
import static com.hmdp.utils.RedisConstants.SECKILL_TX_ZSET_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_USERS_KEY;

/**
 * 秒杀订单事务消息监听器（事务流水 + ZSET 时间索引版）
 * <p>
 * 核心职责：
 * 1. executeLocalTransaction：执行 Redis Lua 原子预扣（库存+防重+事务流水+ZSET索引）
 * 2. checkLocalTransaction：O(1) 查询 seckill:tx:{orderId} Hash 的 status 字段裁决
 * <p>
 * 设计原则：
 * - "宁可 COMMIT 不可 ROLLBACK"：COMMIT 最多生成一条冗余订单（用户可退）；
 *   ROLLBACK 会导致 Redis 已扣库存但 DB 永无订单（库存泄漏，不可恢复）
 * - "事务流水为唯一真相源"：Lua 原子写入 HSET + ZADD，回查只需 HGET O(1)
 * - "Redis 不可达则返回 UNKNOW"：让 Broker 稍后重试；实际回查次数/间隔由 Broker 决定
 *   （application.yaml 的 max-check-times 在 rocketmq-spring-boot-starter 2.2.3 中无绑定字段，
 *   见 docs/seckill-repair-plan.md §1.2；本设计不依赖任何回查上界）
 * <p>
 * 与旧版的区别：
 * - Lua 脚本新增：HSET seckill:tx:{orderId} + ZADD seckill:tx:zset
 * - checkLocalTransaction：HGET tx key O(1) 替代 SISMEMBER users set O(log N)
 * - 对账任务可通过 ZRANGEBYSCORE 高效拉取待对账 orderId，无需 SCAN
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillOrderTransactionListener implements TransactionListener {

    private final StringRedisTemplate stringRedisTemplate;
    private final ISeckillReconcileService seckillReconcileService;

    /**
     * 秒杀校验 Lua 脚本（库存校验 + 防重 + 扣库存 + 事务流水 + ZSET 索引）
     */
    private static final DefaultRedisScript<Long> SECKILL_VALIDATE_SCRIPT;

    static {
        SECKILL_VALIDATE_SCRIPT = new DefaultRedisScript<>();
        SECKILL_VALIDATE_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_VALIDATE_SCRIPT.setResultType(Long.class);
    }

    // ==================== executeLocalTransaction ====================

    /**
     * 执行本地事务：Redis Lua 原子预扣（含事务流水 + ZSET 时间索引）
     * <p>
     * 此时半消息已成功刷入 RocketMQ CommitLog，本方法负责执行"本地事务"
     * （Redis Lua 原子操作）并返回事务状态。
     * <p>
     * Lua 脚本原子执行以下操作：
     * <ol>
     *   <li>GET stock → 校验库存</li>
     *   <li>SISMEMBER users → 校验重复下单</li>
     *   <li>INCRBY stock -1 → 扣库存</li>
     *   <li>SADD users userId → 标记用户</li>
     *   <li>HSET seckill:tx:{orderId} → 写事务流水 Hash</li>
     *   <li>ZADD seckill:tx:zset {now} {orderId} → 写时间索引</li>
     * </ol>
     *
     * @param msg 半消息体，body 为 JSON 格式的 SeckillMessageDTO
     * @param arg sendMessageInTransaction 传入的附加参数（本项目未使用）
     * @return COMMIT_MESSAGE / ROLLBACK_MESSAGE / UNKNOW
     */
    @Override
    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        SeckillMessageDTO dto = parseMessageBody(msg);
        if (dto == null) {
            log.error("事务消息体解析失败，直接 ROLLBACK, keys={}", msg.getKeys());
            return LocalTransactionState.ROLLBACK_MESSAGE;
        }

        Long voucherId = dto.getVoucherId();
        Long userId = dto.getUserId();
        Long orderId = dto.getOrderId();

        log.info("开始执行本地事务：voucherId={}, userId={}, orderId={}", voucherId, userId, orderId);

        // 构造 KEYS 数组（供 Lua 脚本 Redis Cluster 兼容）
        List<String> keys = Arrays.asList(
                SECKILL_USERS_KEY + voucherId,   // KEYS[1]
                SECKILL_STOCK_KEY + voucherId,   // KEYS[2]
                SECKILL_TX_KEY + orderId,        // KEYS[3]
                SECKILL_TX_ZSET_KEY              // KEYS[4]
        );

        // 当前秒级时间戳（ZSET score）
        String nowSeconds = String.valueOf(System.currentTimeMillis() / 1000);

        try {
            Long result = stringRedisTemplate.execute(
                    SECKILL_VALIDATE_SCRIPT,
                    keys,
                    userId.toString(),           // ARGV[1]
                    voucherId.toString(),        // ARGV[2]
                    String.valueOf(SECKILL_TX_TTL), // ARGV[3]  txTtl
                    orderId.toString(),          // ARGV[4]  ZSET member
                    nowSeconds                   // ARGV[5]  ZSET score
            );

            if (result == null) {
                log.warn("Lua 脚本返回 null，返回 UNKNOW 等待 Broker 回查, orderId={}", orderId);
                return LocalTransactionState.UNKNOW;
            }

            int r = result.intValue();
            if (r == 0) {
                // Lua 原子执行成功：库存已扣 + 用户已标记 + 事务流水已写 + ZSET 已索引
                log.info("本地事务执行成功，COMMIT, orderId={}", orderId);
                return LocalTransactionState.COMMIT_MESSAGE;
            } else {
                // Lua 业务失败（r=1 库存不足，r=2 重复下单），Redis 未被修改
                log.info("本地事务业务失败，ROLLBACK, orderId={}, resultCode={}", orderId, r);
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }

        } catch (Exception e) {
            // Redis 执行异常（超时/连接断开/脚本错误）
            // 不能直接 ROLLBACK — Redis 可能在超时前已执行 Lua
            // 返回 UNKNOW，让 Broker 通过 checkLocalTransaction 查 tx key 裁决
            log.error("执行 Lua 脚本异常，返回 UNKNOW 等待 Broker 回查, orderId={}", orderId, e);
            return LocalTransactionState.UNKNOW;
        }
    }

    // ==================== checkLocalTransaction ====================

    /**
     * 反查本地事务状态（Broker 未收到 COMMIT/ROLLBACK 时的回查回调）
     * <p>
     * 触发场景：
     * - 场景 A：executeLocalTransaction 抛出异常返回 UNKNOW → Broker 回查
     * - 场景 B：executeLocalTransaction 成功返回 COMMIT，但网络丢包 Broker 没收到 → Broker 回查
     * - 场景 C：JVM 崩溃，executeLocalTransaction 从未执行 → Broker 超时回查
     * <p>
     * 裁决逻辑（seckill-repair-plan §5.2）：
     * <ul>
     *   <li>status == SUCCESS → COMMIT（预扣正面证据）</li>
     *   <li>status == ORDERED → COMMIT（提示；Consumer 以 DB 核实兜底）</li>
     *   <li>status == CANCELLED → ROLLBACK（取消事实）</li>
     *   <li>Hash 缺失/状态未知 → <b>先 ensure-row PENDING 保全 orderId/userId/voucherId</b>，
     *       成功后 ROLLBACK；登记写入失败 → UNKNOW（不弃投，下轮回查重试保全）</li>
     *   <li>Redis 异常 → UNKNOW</li>
     * </ul>
     * 放弃半消息这一唯一消息载体之前必须先完成持久证据保全；保全后的任务仍可能
     * 终结于 MANUAL，因此这里不宣称“缺失=可恢复的确定失败”。
     *
     * @param msg 半消息（Broker 存储的原始消息）
     * @return COMMIT_MESSAGE / ROLLBACK_MESSAGE / UNKNOW
     */
    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
        SeckillMessageDTO dto = parseMessageExtBody(msg);
        if (dto == null) {
            log.error("回查消息体解析失败，ROLLBACK, msgId={}", msg.getMsgId());
            return LocalTransactionState.ROLLBACK_MESSAGE;
        }

        Long orderId = dto.getOrderId();
        Long userId = dto.getUserId();
        Long voucherId = dto.getVoucherId();
        String txKey = SECKILL_TX_KEY + orderId;

        log.info("Broker 回查本地事务状态：orderId={}, reconsumeTimes={}",
                orderId, msg.getReconsumeTimes());

        try {
            Object statusObj = stringRedisTemplate.opsForHash().get(txKey, "status");
            String status = statusObj != null ? statusObj.toString() : null;

            if ("SUCCESS".equals(status)) {
                log.info("回查结果：tx status=SUCCESS → COMMIT, orderId={}", orderId);
                return LocalTransactionState.COMMIT_MESSAGE;
            }

            if ("ORDERED".equals(status)) {
                log.info("回查结果：tx status=ORDERED（落库提示）→ COMMIT, orderId={}", orderId);
                return LocalTransactionState.COMMIT_MESSAGE;
            }

            if ("CANCELLED".equals(status)) {
                log.warn("回查结果：tx status=CANCELLED（已被补偿）→ ROLLBACK, orderId={}", orderId);
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }

            // Hash 缺失/状态未知：放弃消息前先持久保全三 ID
            log.warn("回查结果：tx 缺失或状态未知(status={})，先登记保全再 ROLLBACK, orderId={}",
                    status, orderId);
            try {
                seckillReconcileService.ensurePending(orderId, userId, voucherId,
                        ReconcileStates.SOURCE_TX_CHECK);
            } catch (RuntimeException e) {
                // 保全失败：不得弃投，返回 UNKNOW 让 Broker 下次回查继续尝试
                log.error("回查保全登记失败，返回 UNKNOW（不弃投）, orderId={}, reconsumeTimes={}",
                        orderId, msg.getReconsumeTimes(), e);
                return LocalTransactionState.UNKNOW;
            }
            return LocalTransactionState.ROLLBACK_MESSAGE;

        } catch (Exception e) {
            // Redis 不可达（网络分区/Redis 宕机）
            log.error("回查 Redis 异常，返回 UNKNOW 等待下次回查, orderId={}, reconsumeTimes={}",
                    orderId, msg.getReconsumeTimes(), e);
            return LocalTransactionState.UNKNOW;
        }
    }

    // ==================== 私有工具方法 ====================

    private SeckillMessageDTO parseMessageBody(Message msg) {
        try {
            String body = new String(msg.getBody(), StandardCharsets.UTF_8);
            return JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            log.error("解析事务消息体失败", e);
            return null;
        }
    }

    private SeckillMessageDTO parseMessageExtBody(MessageExt msg) {
        try {
            String body = new String(msg.getBody(), StandardCharsets.UTF_8);
            return JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            log.error("解析回查消息体失败", e);
            return null;
        }
    }
}
