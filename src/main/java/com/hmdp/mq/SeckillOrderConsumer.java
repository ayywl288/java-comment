package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * 秒杀订单消费者（RocketMQ 事务消息消费端）
 * <p>
 * 核心职责：
 * 1. 接收 RocketMQ COMMIT 后的可见消息，解析订单数据
 * 2. 防碰撞校验：检查 seckill:tx:{orderId} 是否已被对账任务标记为 CANCELLED
 * 3. 分布式锁串行化同一用户的订单处理（防止并发导致 DB 重复写入）
 * 4. 调用 createVoucherOrder 执行 DB 操作（乐观锁扣库存 + 幂等校验 + 插入订单）
 * 5. 异常分类：不可恢复异常（DUPLICATE/STOCK）→ ACK；可恢复异常 → 抛出让 RocketMQ 重投
 * <p>
 * 幂等设计（四层防护）：
 * - 第〇层（防碰撞）：HGET seckill:tx:{orderId} status → CANCELLED 则中断落盘
 * - 第一层（本层）：通过 orderId 快速判断消息是否已处理，避免无效加锁
 * - 第二层（createVoucherOrder）：SELECT count(*) WHERE user_id AND voucher_id
 * - 第三层（DB 终极防线）：tb_voucher_order 表主键 id 唯一约束，重复 INSERT 直接报错
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "seckill-order-topic",
        consumerGroup = "seckill-order-consumer-group",
        selectorExpression = "*"
)
public class SeckillOrderConsumer implements RocketMQListener<MessageExt> {

    private final IVoucherOrderService voucherOrderService;
    private final RedissonClient redissonClient;
    private final StringRedisTemplate stringRedisTemplate;

    private static final String LOCK_KEY_PREFIX = "lock:order:";

    @Override
    public void onMessage(MessageExt messageExt) {
        // 1. 解析消息体
        String body = new String(messageExt.getBody(), StandardCharsets.UTF_8);
        SeckillMessageDTO dto;
        try {
            dto = JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            log.error("消费者消息体解析失败，消息被丢弃, msgId={}, body={}", messageExt.getMsgId(), body, e);
            return;
        }

        Long voucherId = dto.getVoucherId();
        Long userId = dto.getUserId();
        Long orderId = dto.getOrderId();

        log.info("收到秒杀订单消息：voucherId={}, userId={}, orderId={}, reconsumeTimes={}",
                voucherId, userId, orderId, messageExt.getReconsumeTimes());

        // 2. 第一层幂等校验（快速路径）：通过主键查是否已有订单
        VoucherOrder existing = voucherOrderService.getById(orderId);
        if (existing != null) {
            log.info("订单已存在，跳过处理, orderId={}", orderId);
            return;  // 幂等 ACK
        }

        // 3. 构造 VoucherOrder 实体
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setId(orderId);
        voucherOrder.setUserId(userId);
        voucherOrder.setVoucherId(voucherId);

        // 4. 获取用户级分布式锁
        RLock lock = redissonClient.getLock(LOCK_KEY_PREFIX + userId);
        if (!lock.tryLock()) {
            log.warn("获取分布式锁失败，稍后重试, userId={}, orderId={}", userId, orderId);
            throw new RuntimeException("RETRY:获取分布式锁失败，userId=" + userId);
        }

        try {
            // 5. 第〇层防碰撞校验（必须在锁内！与对账任务的补偿 Lua 互斥）
            //    若对账任务在 Consumer 持有锁之前已执行补偿，则此时 tx status 已为 CANCELLED，
            //    Consumer 必须中断落盘，防止"补偿恢复库存后 Consumer 又写入订单"。
            //    注：对账任务在执行补偿前也会获取同一把用户锁，保证双方互斥。
            String txKey = RedisConstants.SECKILL_TX_KEY + orderId;
            try {
                Object statusObj = stringRedisTemplate.opsForHash().get(txKey, "status");
                if ("CANCELLED".equals(statusObj)) {
                    log.warn("订单已被对账任务取消（CANCELLED），跳过落盘, orderId={}, userId={}, voucherId={}",
                            orderId, userId, voucherId);
                    // 清理 ZSET 索引（对账任务已完成 ZREM，此处幂等清理）
                    stringRedisTemplate.opsForZSet().remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderId.toString());
                    return;  // ACK — 不可恢复，消息不重试
                }
            } catch (Exception e) {
                // Redis 查询失败不阻塞落盘 — CANCELLED 是极小概率事件，
                // 若此时 Redis 不可达，继续正常流程（落盘后有 DB 幂等兜底）
                log.warn("查询 CANCELLED 状态异常，跳过防碰撞校验继续落盘, orderId={}", orderId, e);
            }

            // 6. 执行 DB 操作（@Transactional 保证原子性）
            voucherOrderService.createVoucherOrder(voucherOrder);
            log.info("订单创建成功, orderId={}", orderId);

        } catch (RuntimeException e) {
            String msg = e.getMessage();

            // 7. 不可恢复异常：DUPLICATE（重复下单）/ STOCK（库存不足）
            if (msg != null && (msg.startsWith("DUPLICATE:") || msg.startsWith("STOCK:"))) {
                log.warn("不可恢复异常，消息 ACK, orderId={}, reason={}", orderId, msg);
                return;  // ACK — 消息不重试
            }

            // 8. 可恢复异常 → 抛出 → RocketMQ 重新投递
            log.error("可恢复异常，消息将重试, orderId={}, reconsumeTimes={}",
                    orderId, messageExt.getReconsumeTimes(), e);
            throw e;

        } finally {
            // 9. 无论如何释放锁
            lock.unlock();
        }
    }
}
