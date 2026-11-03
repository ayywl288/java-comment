package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.hmdp.config.RocketMQConfig;
import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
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

import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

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

    private final ISeckillReconcileService seckillReconcileService;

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
            // 发送超时/异常不能证明本地事务未执行：Lua 可能已在超时前完成，
            // 半消息也可能已投递。当前批不改响应契约（fix-03 处理“确认中+orderId”），
            // 但不得再断言“什么都没发生”；该订单的收敛由 tx/登记/ZSET 通道负责。
            log.error("RocketMQ 事务消息发送异常（结果不确定，Lua 可能已执行）, voucherId={}, userId={}, orderId={}",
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



    /**
     * 落库事务（门闩版，seckill-repair-plan §6.3/§6.4）。
     * <p>
     * 关键顺序：
     * <ol>
     *   <li>在同一事务内声明登记行 LANDED（与 Job 的 CANCELLING 认领在同一行上
     *       由 InnoDB 行锁串行化，恰一方获胜）；</li>
     *   <li>同人同券 count 预检（快速失败）；</li>
     *   <li>乐观锁扣减 DB 库存；</li>
     *   <li>保存订单，检查布尔返回值；DuplicateKeyException 二分：
     *       同 orderId 已在 DB → 同单重放幂等返回；否则 count>0 → 异单重复，
     *       抛出 DUPLICATE 由 Consumer 回滚本单 Redis 预扣。</li>
     * </ol>
     * 任何异常都向外传播，Spring 事务回滚会连同 LANDED 声明一起回滚。
     */
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        Long orderId = voucherOrder.getId();

        // 1. 门闩：与订单同事务声明 LANDED；被取消/人工拒绝时抛 GATE_* 并回滚
        seckillReconcileService.declareLanding(orderId, userId, voucherId);

        // 2. 一人一单功能（DB 二次兜底校验）
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        if (count > 0) {
            // 不可恢复：Lua 脚本已前置校验，DB 兜底拦截重复下单
            log.warn("用户 {} 重复下单券 {}，订单 {} 已被拦截", userId, voucherId, orderId);
            throw new SeckillOrderException(SeckillOrderException.Code.DUPLICATE,
                    "用户不能重复下单, orderId=" + orderId);
        }

        // 3. 扣减库存（乐观锁：WHERE stock > 0）
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();
        if (!success) {
            // 不可恢复：Redis 与 DB 库存不一致，由 Consumer 走统一补偿时序回滚本单预扣
            log.error("券 {} 库存扣减失败，orderId={}，交由统一补偿时序回滚 Redis 预扣", voucherId, orderId);
            throw new SeckillOrderException(SeckillOrderException.Code.STOCK,
                    "库存扣减失败, orderId=" + orderId);
        }

        // 4. 保存订单，显式检查返回值并分类唯一键冲突
        try {
            boolean saved = save(voucherOrder);
            if (!saved) {
                throw new SeckillOrderException(SeckillOrderException.Code.SAVE_FAILED,
                        "订单保存返回 false, orderId=" + orderId);
            }
        } catch (DuplicateKeyException e) {
            VoucherOrder sameOrder = getById(orderId);
            if (sameOrder != null) {
                // 同单重放：订单已存在，事务正常提交（LANDED 声明成立）
                log.info("同单主键重放，幂等跳过重复插入, orderId={}", orderId);
                return;
            }
            int duplicate = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
            if (duplicate > 0) {
                // 异单重复：唯一约束（uk_user_voucher）拦截，本单不得落库
                log.warn("异单重复触发唯一约束, orderId={}, userId={}, voucherId={}",
                        orderId, userId, voucherId);
                throw new SeckillOrderException(SeckillOrderException.Code.DUPLICATE,
                        "同人同券已存在其他订单, orderId=" + orderId, e);
            }
            // 无法归类的主键/唯一键冲突：向外抛出，由消息重投
            throw e;
        }
    }
}
