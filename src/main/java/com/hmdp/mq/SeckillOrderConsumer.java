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
 * 2. 快速幂等：DB 已存在本 orderId 订单则直接 ACK，避免无效加锁
 * 3. 精确 SUCCESS 门禁：在用户级分布式锁内读取 seckill:tx:{orderId} 的 status，
 *    仅当状态<b>精确等于 SUCCESS</b> 才允许调用 createVoucherOrder 落库
 * 4. 异常分类：不可恢复异常（DUPLICATE/STOCK）→ ACK；可恢复异常 → 抛出让 RocketMQ 重投
 * <p>
 * seckill-fix-01 批次边界（局部失败关闭，不宣称最终一致性已解决）：
 * - SUCCESS：建单；
 * - CANCELLED：正常返回、不建单；本批不在此清理任何 Redis 证据（原 ZREM 已移除，
 *   证据清理属后续补偿链路批次的职责）；
 * - null、空串、未知值、ORDERED：抛出可重投异常，不建单、不补偿、不改写或删除 Redis 证据；
 * - Redis 读取异常：包装并保留 cause 向外传播，不吞掉后继续建单，
 *   也不会进入 DUPLICATE/STOCK 分类被误判为 ACK；
 * - 解锁仅在 isHeldByCurrentThread 为真时执行，未取得锁不解锁，
 *   释放失败只记录日志、不掩盖原处理结果。
 *   注：锁失效后的落库/补偿竞争由后续批次的持久登记门闩解决，本批不宣称已解决。
 * <p>
 * 幂等防线（本批视角）：
 * - 第一层（本层）：通过 orderId 主键快速判断消息是否已处理，避免无效加锁
 * - 第二层（createVoucherOrder）：SELECT count(*) WHERE user_id AND voucher_id
 * - 第三层（DB 终极防线）：tb_voucher_order 表主键 id 唯一约束，重复 INSERT 直接报错
 * <p>
 * 已知未覆盖（后续批次处理）：对账 Job 删除证据、旧 Java 补偿不幂等、锁失效竞争、
 * 持久接管、重试耗尽/DLQ、身份与多源冲突、tb_voucher_order 除主键外的唯一约束、
 * 活动窗口校验、查询与初始化闭环。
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
            // 5. 精确 SUCCESS 门禁（必须在锁内读取：与对账任务的补偿链路互斥；
            //    锁内读取缩小但不消除状态变化窗口，锁失效竞争本批不宣称解决）
            String status = readTxStatus(orderId);

            if ("CANCELLED".equals(status)) {
                log.warn("订单事务状态为 CANCELLED，正常返回不建单, orderId={}, userId={}, voucherId={}",
                        orderId, userId, voucherId);
                // 本批边界：不在此清理任何 Redis 证据（原 ZREM 已移除），
                // 证据清理属后续补偿链路批次的职责
                return;  // ACK — 已取消，消息不重试
            }

            if (!"SUCCESS".equals(status)) {
                // null、空串、未知值、ORDERED：证据不足或状态未定 —— 不建单、不补偿、
                // 不改写或删除 Redis 证据，抛出可重投异常等待状态明确
                log.warn("订单事务状态非 SUCCESS（status={}），拒绝建单等待重投, orderId={}, reconsumeTimes={}",
                        status, orderId, messageExt.getReconsumeTimes());
                throw new RuntimeException("RETRY:订单事务状态非 SUCCESS（status=" + status + "），orderId=" + orderId);
            }

            // 6. 执行 DB 操作（@Transactional 保证原子性）
            try {
                voucherOrderService.createVoucherOrder(voucherOrder);
                log.info("订单创建成功, orderId={}", orderId);
            } catch (RuntimeException e) {
                // 不可恢复异常：DUPLICATE（重复下单）/ STOCK（库存不足）
                String msg = e.getMessage();
                if (msg != null && (msg.startsWith("DUPLICATE:") || msg.startsWith("STOCK:"))) {
                    log.warn("不可恢复异常，消息 ACK, orderId={}, reason={}", orderId, msg);
                    return;  // ACK — 消息不重试
                }

                // 可恢复异常 → 抛出 → RocketMQ 重新投递
                log.error("可恢复异常，消息将重试, orderId={}, reconsumeTimes={}",
                        orderId, messageExt.getReconsumeTimes(), e);
                throw e;
            }

        } finally {
            // 7. 仅在仍持锁时释放；未取得锁/锁已失效均不解锁。
            //    释放失败只记录日志，不掩盖 try 块中的原处理结果。
            try {
                if (lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            } catch (Exception releaseEx) {
                log.warn("释放分布式锁异常, userId={}, orderId={}", userId, orderId, releaseEx);
            }
        }
    }

    /**
     * 锁内读取订单事务状态（Redis 读失败必须向外传播，不得吞掉后继续建单）：
     * 包装为可重投异常并保留 cause —— 既不落入 DUPLICATE/STOCK 分类被误判为 ACK，
     * 也不在证据缺失时冒充状态可判定。
     */
    private String readTxStatus(Long orderId) {
        String txKey = RedisConstants.SECKILL_TX_KEY + orderId;
        try {
            Object statusObj = stringRedisTemplate.opsForHash().get(txKey, "status");
            return statusObj == null ? null : statusObj.toString();
        } catch (RuntimeException e) {
            log.error("读取订单事务状态失败，拒绝建单并抛出可重投异常, orderId={}", orderId, e);
            throw new RuntimeException("RETRY:读取订单事务状态失败, orderId=" + orderId, e);
        }
    }
}
