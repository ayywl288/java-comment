package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.collection.CollUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.GlobalIdGenerator;
import com.hmdp.utils.SimpleRedisLock;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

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

    // 加载lua脚本
    private final static DefaultRedisScript<Long> SECKILL_VALIDATE_SCRIPT;

    static {
        SECKILL_VALIDATE_SCRIPT = new DefaultRedisScript<>();
        SECKILL_VALIDATE_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_VALIDATE_SCRIPT.setResultType(Long.class);
    }

    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();
    // 当前线程代理对象
    private IVoucherOrderService proxy;

    // 2. 利用自动注入，配合 @Lazy 延迟加载，把自己的代理类安全地注入给自己
    @Autowired
    public void setSeckillOrderProxy(@Lazy IVoucherOrderService seckillOrderProxy) {
        this.proxy = seckillOrderProxy;
    }

    @PostConstruct
    public void init() {
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }

    private class VoucherOrderHandler implements Runnable {
        String redisMQ = "stream.orders";
        @Override
        public void run() {
            while (true) {
                try {
                    // 1. 从消息队列中取出数据 XREADGROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
                    List<MapRecord<String, Object, Object>> read = stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2L)),
                            StreamOffset.create(redisMQ, ReadOffset.lastConsumed())
                    );
                    // 2. 消息队列为空 继续循环
                    if (CollUtil.isEmpty(read)) {
                        continue;
                    }
                    // 3. 解析消息队列信息
                    MapRecord<String, Object, Object> record = read.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    // 4. 下单 存入数据库
                    handleVoucherOrder(voucherOrder);
                    // 5. 确认消息处理完毕
                    stringRedisTemplate.opsForStream().acknowledge(redisMQ, "g1", record.getId());
                } catch (Exception e) {
                    // 6. 抛出异常 代表有消息未被处理 存入了PEL
                    handlePEL();
                }
            }
        }

        private void handlePEL() {
            while (true) {
                try {
                    // 1. 从PEL中取出数据 XREADGROUP g1 c1 COUNT 1 STREAMS stream.orders 0
                    List<MapRecord<String, Object, Object>> read = stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(redisMQ, ReadOffset.from("0"))
                    );
                    // 2. PEL为空 退出循环
                    if (CollUtil.isEmpty(read)) {
                        break;
                    }
                    // 3. 解析从PEL取出的信息
                    MapRecord<String, Object, Object> record = read.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    // 4. 下单 存入数据库
                    handleVoucherOrder(voucherOrder);
                    // 5. 确认消息处理完毕
                    stringRedisTemplate.opsForStream().acknowledge(redisMQ, "g1", record.getId());
                } catch (Exception e) {
                    // 6. 抛出异常 代表消息处理失败 继续循环
                    log.error("PEL消息处理异常！");
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException ex) {
                        throw new RuntimeException(ex);
                    }
                }
            }
        }
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        Long orderId = globalIdGenerator.nextId("order");
        // 1. 执行lua脚本 校验用户下单合法性 并将订单信息存入Redis消息队列
        Long result = stringRedisTemplate.execute(
                SECKILL_VALIDATE_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        int r = result.intValue();
        // 2. 不合法 直接返回
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足！" : "不能重复下单！");
        }
        proxy = (IVoucherOrderService) AopContext.currentProxy();
        // 3. 返回订单号
        return Result.ok(orderId);
    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        if (!lock.tryLock()) {
            log.error("获取锁失败！");
            return;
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
        // 一人一单功能
        int count = query().eq("voucher_id", voucherOrder.getVoucherId()).eq("user_id", userId).count();
        if (count > 0) {
            log.error("不能重复下单！");
        }

        // 扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherOrder.getVoucherId())
                .gt("stock", 0)
                .update();
        if (!success) {
            log.error("扣减库存失败!");
            return;
        }
        save(voucherOrder);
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
