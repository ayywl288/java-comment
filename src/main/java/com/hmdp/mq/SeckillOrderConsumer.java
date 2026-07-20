package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * 秒杀订单消费者（RocketMQ 事务消息消费端）
 * <p>
 * 核心职责：
 * 1. 接收 RocketMQ COMMIT 后的可见消息，解析订单数据
 * 2. 分布式锁串行化同一用户的订单处理（防止并发导致 DB 重复写入）
 * 3. 调用 createVoucherOrder 执行 DB 操作（乐观锁扣库存 + 幂等校验 + 插入订单）
 * 4. 异常分类：不可恢复异常（DUPLICATE/STOCK）→ ACK；可恢复异常 → 抛出让 RocketMQ 重投
 * <p>
 * 幂等设计（三层防护）：
 * - 第一层（本层）：通过 orderId 快速判断消息是否已处理，避免无效加锁
 * - 第二层（createVoucherOrder 步骤⑥a）：SELECT count(*) WHERE user_id AND voucher_id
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

    private static final String LOCK_KEY_PREFIX = "lock:order:";

    @Override
    public void onMessage(MessageExt messageExt) {
        // 1. 解析消息体
        String body = new String(messageExt.getBody(), StandardCharsets.UTF_8);
        SeckillMessageDTO dto;
        try {
            dto = JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            // 消息体损坏 → 不可恢复，直接 ACK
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
            // 获取锁失败 → 同一用户有其他消息正在处理 → 可恢复，稍后重试
            log.warn("获取分布式锁失败，稍后重试, userId={}, orderId={}", userId, orderId);
            throw new RuntimeException("RETRY:获取分布式锁失败，userId=" + userId);
        }

        try {
            // 5. 执行 DB 操作（@Transactional 保证原子性）
            voucherOrderService.createVoucherOrder(voucherOrder);
            log.info("订单创建成功, orderId={}", orderId);

        } catch (RuntimeException e) {
            String msg = e.getMessage();

            // 6. 不可恢复异常：DUPLICATE（重复下单）/ STOCK（库存不足）
            //    createVoucherOrder 内部已做补偿 Redis 操作，直接 ACK
            if (msg != null && (msg.startsWith("DUPLICATE:") || msg.startsWith("STOCK:"))) {
                log.warn("不可恢复异常，消息 ACK, orderId={}, reason={}", orderId, msg);
                return;  // ACK — 消息不重试
            }

            // 7. 可恢复异常（RETRY:锁获取失败 / DB 连接超时 / 未知异常）
            //    抛出 → RocketMQ 重新投递
            log.error("可恢复异常，消息将重试, orderId={}, reconsumeTimes={}",
                    orderId, messageExt.getReconsumeTimes(), e);
            throw e;

        } finally {
            // 8. 无论如何释放锁
            lock.unlock();
        }
    }
}
