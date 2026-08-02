package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.hmdp.config.RocketMQConfig;
import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.GlobalIdGenerator;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    private final ISeckillVoucherService seckillVoucherService;

    private final GlobalIdGenerator globalIdGenerator;
    private final StringRedisTemplate stringRedisTemplate;

    private final RocketMQTemplate rocketMQTemplate;

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 1. 预生成全局唯一订单 ID（雪花算法）
        Long orderId = globalIdGenerator.nextId("order");

        // 2. 构造事务消息体，设置 Key 便于 RocketMQ 和日志追踪
        SeckillMessageDTO dto = new SeckillMessageDTO(voucherId, userId, orderId);
        Message<String> message = MessageBuilder
                .withPayload(JSONUtil.toJsonStr(dto))
                .setHeader("KEYS", String.valueOf(orderId))  // 消息 Key = 订单ID，便于消费端幂等
                .build();

        // 3. 发送事务消息（内部触发：半消息投递 → executeLocalTransaction → COMMIT/ROLLBACK）
        // 注：Producer Group 已通过 RocketMQConfig 注入，此处只需指定 Topic
        TransactionSendResult sendResult;
        try {
            sendResult = rocketMQTemplate.sendMessageInTransaction(
                    RocketMQConfig.SECKILL_ORDER_TOPIC,
                    message,
                    null
            );
        } catch (Exception e) {
            // RocketMQ 不可达 / 发送超时 / 序列化失败
            // 此时半消息并未成功投递，Redis 也未操作（TransactionListener 的 Lua 脚本还没跑），
            // 整个流程相当于什么都没发生 → 安全返回错误给用户
            log.error("RocketMQ 事务消息发送失败, voucherId={}, userId={}, orderId={}",
                    voucherId, userId, orderId, e);
            return Result.fail("系统繁忙，请稍后重试！");
        }

        // 4. 根据本地事务状态返回结果给用户
        LocalTransactionState state = sendResult.getLocalTransactionState();
        if (state == LocalTransactionState.ROLLBACK_MESSAGE) {
            // Lua 脚本返回库存不足(r=1)或重复下单(r=2)，Redis 未操作
            log.info("秒杀失败（库存不足/重复下单），orderId={}, userId={}, state={}",
                    orderId, userId, state);
            return Result.fail("库存不足或不能重复下单！");
        }

        // COMMIT（抢到）或 UNKNOW（Redis 超时等 Broker 反查裁决）
        // 两种情况都返回 orderId，UNKNOW 最终由 checkLocalTransaction 兜底
        return Result.ok(orderId);
    }



    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 1. 一人一单功能（DB 二次兜底校验）
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        if (count > 0) {
            // 不可恢复：Lua 脚本已前置校验，DB 兜底拦截重复下单
            log.warn("用户 {} 重复下单券 {}，订单 {} 已被拦截", userId, voucherId, voucherOrder.getId());
            throw new RuntimeException("DUPLICATE:用户不能重复下单！");
        }

        // 2. 扣减库存（乐观锁：WHERE stock > 0）
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();
        if (!success) {
            // 不可恢复：Redis 与 DB 库存不一致，补偿 Redis
            compensateRedisStock(voucherId, userId, voucherOrder.getId());
            log.error("券 {} 库存扣减失败，orderId={}，已补偿 Redis 库存并标记 CANCELLED", voucherId, voucherOrder.getId());
            throw new RuntimeException("STOCK:库存扣减失败！");
        }
        // 3. 保存订单
        save(voucherOrder);
    }

    /**
     * 补偿 Redis 库存：当 DB 扣减失败时，回滚 Lua 脚本在 Redis 中的操作。
     * <p>
     * 除恢复库存和移除用户防重标记外，还必须：
     * <ol>
     *   <li>HSET seckill:tx:{orderId} status=CANCELLED —— 阻止 Consumer 落盘（防碰撞校验）</li>
     *   <li>ZREM seckill:tx:zset {orderId} —— 阻止对账任务二次补偿（否则对账任务发现
     *       tx status=SUCCESS 且 DB 无订单，会再次 INCRBY stock+1，导致库存漂移）</li>
     * </ol>
     *
     * @param voucherId 优惠券 ID
     * @param userId    用户 ID
     * @param orderId   订单 ID（雪花算法预生成）
     */
    private void compensateRedisStock(Long voucherId, Long userId, Long orderId) {
        try {
            stringRedisTemplate.opsForValue().increment(SECKILL_STOCK_KEY + voucherId, 1);
            stringRedisTemplate.opsForSet().remove(SECKILL_USERS_KEY + voucherId, userId.toString());
            // 标记 CANCELLED + 从 ZSET 移除，防止对账任务二次补偿 → 库存漂移
            String txKey = SECKILL_TX_KEY + orderId;
            stringRedisTemplate.opsForHash().put(txKey, "status", "CANCELLED");
            stringRedisTemplate.expire(txKey, CANCELLED_STATUS_TTL, TimeUnit.SECONDS);
            stringRedisTemplate.opsForZSet().remove(SECKILL_TX_ZSET_KEY, orderId.toString());
        } catch (Exception e) {
            log.error("补偿 Redis 库存失败，需人工处理：voucherId={}, userId={}, orderId={}",
                    voucherId, userId, orderId, e);
        }
    }
}
