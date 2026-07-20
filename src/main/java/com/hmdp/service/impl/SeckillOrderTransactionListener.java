package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.SeckillMessageDTO;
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
import java.util.Collections;

/**
 * 秒杀订单事务消息监听器
 * <p>
 * 核心职责：
 * 1. executeLocalTransaction：执行 Redis Lua 脚本预扣库存，决定 COMMIT 或 ROLLBACK
 * 2. checkLocalTransaction：当 Broker 未收到 COMMIT/ROLLBACK 时，反查 Redis 状态作为最终裁决
 * <p>
 * 设计原则：
 * - "以 Redis 为唯一真相源"：checkLocalTransaction 绝不瞎猜，只看 Redis 真实状态
 * - "宁可 COMMIT 不可 ROLLBACK"：COMMIT 最多生成一条冗余订单（用户可退）；
 *   ROLLBACK 会导致 Redis 已扣库存但 DB 永无订单（库存泄漏，不可恢复）
 * - "Redis 不可达则返回 UNKNOW"：让 Broker 稍后重试，最多回查 15 次
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillOrderTransactionListener implements TransactionListener {

    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 加载秒杀校验 Lua 脚本（与旧版完全相同的脚本，仅去掉了 XADD 命令）
     */
    private static final DefaultRedisScript<Long> SECKILL_VALIDATE_SCRIPT;

    static {
        SECKILL_VALIDATE_SCRIPT = new DefaultRedisScript<>();
        SECKILL_VALIDATE_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_VALIDATE_SCRIPT.setResultType(Long.class);
    }

    // ==================== Redis Key 常量 ====================
    private static final String SECKILL_STOCK_KEY_PREFIX = "seckill:stock:";
    private static final String SECKILL_USERS_KEY_PREFIX = "seckill:users:";

    // ==================== executeLocalTransaction ====================

    /**
     * 执行本地事务：在 Redis 中原子性地校验 + 预扣库存
     * <p>
     * 此时半消息已成功刷入 RocketMQ CommitLog（步骤④-⑤），
     * 本方法负责执行"本地事务"（Redis Lua 原子操作）并返回事务状态。
     *
     * @param msg 半消息体，body 为 JSON 格式的 SeckillMessageDTO
     * @param arg sendMessageInTransaction 传入的附加参数（本项目未使用）
     * @return COMMIT_MESSAGE / ROLLBACK_MESSAGE
     */
    @Override
    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        SeckillMessageDTO dto = parseMessageBody(msg);
        if (dto == null) {
            // 消息体解析失败 → 不可恢复，直接回滚
            log.error("事务消息体解析失败，直接 ROLLBACK, keys={}", msg.getKeys());
            return LocalTransactionState.ROLLBACK_MESSAGE;
        }

        Long voucherId = dto.getVoucherId();
        Long userId = dto.getUserId();
        Long orderId = dto.getOrderId();

        log.info("开始执行本地事务：voucherId={}, userId={}, orderId={}", voucherId, userId, orderId);

        try {
            // 执行 Lua 脚本（原子操作：校验库存 + 校验重复 + 扣库存 + 标记用户）
            Long result = stringRedisTemplate.execute(
                    SECKILL_VALIDATE_SCRIPT,
                    Collections.emptyList(),
                    voucherId.toString(), userId.toString(), String.valueOf(orderId)
            );

            if (result == null) {
                // Redis 返回 null（极端情况：脚本加载失败或 Redis 内部错误）
                // 此时不确定 Lua 是否执行，返回 UNKNOW 让 Broker 稍后反查 Redis
                log.warn("Lua 脚本返回 null，返回 UNKNOW 等待 Broker 回查, orderId={}", orderId);
                return LocalTransactionState.UNKNOW;
            }

            int r = result.intValue();
            if (r == 0) {
                // Lua 执行成功：Redis 库存已扣，用户已标记 → 坚决 COMMIT
                log.info("本地事务执行成功，COMMIT, orderId={}", orderId);
                return LocalTransactionState.COMMIT_MESSAGE;
            } else {
                // Lua 返回业务失败码（r=1 库存不足，r=2 重复下单）
                // Redis 未被修改 → 安全 ROLLBACK
                log.info("本地事务业务失败，ROLLBACK, orderId={}, resultCode={}", orderId, r);
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }

        } catch (Exception e) {
            // Redis 执行异常（超时/连接断开/脚本错误）
            // ⚠️ 关键：不能直接 ROLLBACK！因为 Redis 可能在超时前已经执行了 Lua 脚本
            // 返回 UNKNOW，让 Broker 触发 checkLocalTransaction 去 Redis 反查真实状态
            log.error("执行 Lua 脚本异常，返回 UNKNOW 等待 Broker 回查, orderId={}", orderId, e);
            return LocalTransactionState.UNKNOW;
        }
    }

    // ==================== checkLocalTransaction ====================

    /**
     * 反查本地事务状态（Broker 未收到 COMMIT/ROLLBACK 时的回查回调）
     * <p>
     * 触发场景（从时序图角度看）：
     * - 场景 A：executeLocalTransaction 抛出异常返回 UNKNOW → Broker 回查
     * - 场景 B：executeLocalTransaction 成功返回 COMMIT，但网络丢包 Broker 没收到 → Broker 回查
     * - 场景 C：JVM 在步骤⑤~⑥之间崩溃，executeLocalTransaction 从未执行 → Broker 超时回查
     * <p>
     * 裁决逻辑（以 Redis 真实状态为唯一真相源）：
     * - 用户在 seckill:users:{voucherId} 集合中 → Lua 已执行 → COMMIT
     * - 用户不在集合中 → Lua 未执行 → ROLLBACK
     * - Redis 不可达 → UNKNOW（等下次回查）
     *
     * @param msg 半消息（Broker 存储的原始消息）
     * @return COMMIT_MESSAGE / ROLLBACK_MESSAGE / UNKNOW
     */
    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
        SeckillMessageDTO dto = parseMessageExtBody(msg);
        if (dto == null) {
            // 消息体无法解析 → 这条消息本身有问题，ROLLBACK 避免消费者收到无效消息
            log.error("回查消息体解析失败，ROLLBACK, msgId={}", msg.getMsgId());
            return LocalTransactionState.ROLLBACK_MESSAGE;
        }

        Long voucherId = dto.getVoucherId();
        Long userId = dto.getUserId();
        String usersKey = SECKILL_USERS_KEY_PREFIX + voucherId;

        log.info("Broker 回查本地事务状态：voucherId={}, userId={}, reconsumeTimes={}",
                voucherId, userId, msg.getReconsumeTimes());

        try {
            // 核心反查：用户是否在 Redis 的已下单集合中？
            Boolean isMember = stringRedisTemplate.opsForSet().isMember(usersKey, userId.toString());

            if (Boolean.TRUE.equals(isMember)) {
                // Redis 中用户已存在 → Lua 脚本已经执行成功 → 必须 COMMIT
                // 原理：如果 Redis 显示用户已下单，说明 Lua 的 SADD 已经执行，
                // 此时必须将半消息变为可见消息让消费者同步到 DB，否则 Redis 与 DB 永久不一致
                log.info("回查结果：用户在 Redis 已下单集合中 → COMMIT, voucherId={}, userId={}",
                        voucherId, userId);
                return LocalTransactionState.COMMIT_MESSAGE;
            } else {
                // Redis 中用户不存在 → Lua 脚本未执行或已回滚 → 安全 ROLLBACK
                log.info("回查结果：用户不在 Redis 已下单集合中 → ROLLBACK, voucherId={}, userId={}",
                        voucherId, userId);
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }

        } catch (Exception e) {
            // Redis 不可达（网络分区/Redis 宕机）
            // 核心原则：此时不知道真相，返回 UNKNOW 让 Broker 稍后继续回查
            // RocketMQ 最多回查 maxCheckTimes（我们在 yaml 配了 15 次），
            // 超过后 Broker 会主动丢弃该半消息
            log.error("回查 Redis 异常，返回 UNKNOW 等待下次回查, voucherId={}, userId={}, reconsumeTimes={}",
                    voucherId, userId, msg.getReconsumeTimes(), e);
            return LocalTransactionState.UNKNOW;
        }
    }

    // ==================== 私有工具方法 ====================

    /**
     * 从半消息中解析 SeckillMessageDTO
     */
    private SeckillMessageDTO parseMessageBody(Message msg) {
        try {
            String body = new String(msg.getBody(), StandardCharsets.UTF_8);
            return JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            log.error("解析事务消息体失败", e);
            return null;
        }
    }

    /**
     * 从 Broker 存储的消息中解析 SeckillMessageDTO（用于回查）
     */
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
