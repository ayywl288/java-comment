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
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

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

    private final RedissonClient redissonClient;
    private final RocketMQTemplate rocketMQTemplate;

    // 当前线程代理对象（解决 @Transactional 自调用失效问题）
    private IVoucherOrderService proxy;

    // 2. 利用自动注入，配合 @Lazy 延迟加载，把自己的代理类安全地注入给自己
    @Autowired
    public void setSeckillOrderProxy(@Lazy IVoucherOrderService seckillOrderProxy) {
        this.proxy = seckillOrderProxy;
    }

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
        try {
            rocketMQTemplate.sendMessageInTransaction(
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

        // 4. 返回订单 ID 给用户
        // 设计意图：不等消费者写 DB 完成，异步返回，减少用户感知延迟。
        // 用户在订单列表暂时查不到 → 前端轮询订单状态或通过 WebSocket 推送。
        return Result.ok(orderId);
    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        if (!lock.tryLock()) {
            // 获取锁失败说明该用户有订单正在处理中，稍后 RocketMQ 会重新投递
            throw new RuntimeException("RETRY:获取分布式锁失败，userId=" + userId);
        }
        try {
            proxy.createVoucherOrder(voucherOrder);
        } finally {
            lock.unlock();
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 1. 一人一单功能（DB 二次兜底校验）
        int count = query().eq("voucher_id", voucherId).eq("user_id", userId).count();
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
            compensateRedisStock(voucherId, userId);
            log.error("券 {} 库存扣减失败，已补偿 Redis 库存并移除用户下单记录", voucherId);
            throw new RuntimeException("STOCK:库存扣减失败！");
        }
        // 3. 保存订单
        save(voucherOrder);
    }

    /**
     * 补偿 Redis 库存：当 DB 扣减失败时，回滚 Lua 脚本在 Redis 中的操作
     */
    private void compensateRedisStock(Long voucherId, Long userId) {
        try {
            stringRedisTemplate.opsForValue().increment("seckill:stock:" + voucherId, 1);
            stringRedisTemplate.opsForSet().remove("seckill:users:" + voucherId, userId.toString());
        } catch (Exception e) {
            log.error("补偿 Redis 库存失败，需人工处理：voucherId={}, userId={}", voucherId, userId, e);
        }
    }

    /*// 定义异步执行的任务task
    private BlockingQueue<VoucherOrder> seckillOrderTasks = new ArrayBlockingQueue<>(1024 * 1024);
    private class VoucherOrderHandler implements Runnable {
        @Override
        public void run() {
            while (true) {
                try {
                    // 1. 从阻塞队列取出订单
                    VoucherOrder voucherOrder = seckillOrderTasks.take();
                    // 2. 下单
                    handleVoucherOrder(voucherOrder);
                } catch (InterruptedException e) {
                    log.error("处理订单异常", e);
                }
            }
        }
    }*/

    /*@Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 1. 执行lua脚本 校验用户下单合法性
        Long result = stringRedisTemplate.execute(
                SECKILL_VALIDATE_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString()
        );
        int r = result.intValue();
        // 2. 不合法 直接返回
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足！" : "不能重复下单！");
        }
        // 3. 创建订单并丢给阻塞队列异步处理
        Long orderId = globalIdGenerator.nextId("order");
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setVoucherId(voucherId);
        voucherOrder.setUserId(userId);
        voucherOrder.setId(orderId);
        seckillOrderTasks.add(voucherOrder);
        proxy = (IVoucherOrderService) AopContext.currentProxy();
        // 4. 返回订单号
        return Result.ok(orderId);
    }*/

    /*@Override
    public Result seckillVoucher(Long voucherId) {
        // 通过id查询并判断优惠券时间合法性
        SeckillVoucher seckillVoucher = seckillVoucherService.getById(voucherId);
        if (seckillVoucher.getBeginTime().isAfter(LocalDateTime.now())
                || seckillVoucher.getEndTime().isBefore(LocalDateTime.now())) {
            return Result.fail("秒杀尚未开始!");
        }

        // 判断库存
        if (seckillVoucher.getStock() < 1) {
            return Result.fail("库存不足!");
        }

        Long userId = UserHolder.getUser().getId();
        // synchronized (userId.toString().intern()) {...}

        // 获取锁
        // SimpleRedisLock lock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        if (!lock.tryLock()) {
            return Result.fail("不能重复下单!");
        }
        try {
            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
            return proxy.createVoucherOrder(voucherId);
        } finally {
            lock.unlock();
        }
    }*/

    /*@Transactional(rollbackFor = Exception.class)
    public Result createVoucherOrder(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 一人一单功能
        int count = query().eq("voucher_id", voucherId).eq("user_id", userId).count();
        if (count > 0) {
            return Result.fail("每人限购一单!");
        }

        // 扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();
        if (!success) {
            return Result.fail("扣减库存失败!");
        }
        // 创建订单并保存到数据库
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setVoucherId(voucherId);
        voucherOrder.setUserId(userId);
        Long orderId = globalIdGenerator.nextId("order");
        voucherOrder.setId(orderId);
        save(voucherOrder);
        return Result.ok(orderId);
    }*/
}
