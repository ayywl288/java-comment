package com.hmdp.mq;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link SeckillOrderConsumer} 精确 SUCCESS 门禁测试（seckill-fix-01）
 * <p>
 * 覆盖矩阵（本批验收用例）：
 * - SUCCESS 且 DB 无单：建单恰一次，orderId/userId/voucherId 三个 ID 正确，锁释放
 * - CANCELLED：正常返回、零建单、零 Redis 写入（原 ZREM 已移除），锁释放
 * - null/空串/未知值/ORDERED：逐项抛可重投异常、零建单、零 Redis 写入，锁释放
 * - Redis 读取异常：向外传播且 cause 可追溯，零建单，锁释放
 * - DB 已有订单：快速幂等路径，不重复建单、不加锁
 * - tryLock=false：抛异常、不读事务状态、不建单、不解锁
 * - 锁释放语义：持锁的成功/状态拒绝/读取异常路径正确释放；
 *   已不持锁（isHeldByCurrentThread=false）不 unlock；
 *   unlock 异常不掩盖原拒绝原因，也不把已获得的成功结果变成失败
 * <p>
 * 纯 Mockito 单元测试：直接构造 Consumer，不启动 Spring 全应用，
 * 不连接真实 MySQL / Redis / RocketMQ / Broker。
 */
class SeckillOrderConsumerTest {

    private static final Long VOUCHER_ID = 10L;
    private static final Long USER_ID = 20L;
    private static final Long ORDER_ID = 30L;
    private static final String TX_KEY = "seckill:tx:" + ORDER_ID;
    private static final String LOCK_KEY = "lock:order:" + USER_ID;

    private IVoucherOrderService voucherOrderService;
    private RedissonClient redissonClient;
    private StringRedisTemplate stringRedisTemplate;
    private RLock lock;
    @SuppressWarnings("unchecked")
    private final HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    private final ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);

    private SeckillOrderConsumer consumer;

    @BeforeEach
    void setUp() {
        voucherOrderService = mock(IVoucherOrderService.class);
        redissonClient = mock(RedissonClient.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        lock = mock(RLock.class);

        when(redissonClient.getLock(anyString())).thenReturn(lock);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOps);
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOps);

        consumer = new SeckillOrderConsumer(voucherOrderService, redissonClient, stringRedisTemplate);
    }

    /** 构造与真实链路同构的消息体（Controller → Listener → Consumer 携带的三个 ID） */
    private MessageExt message() {
        MessageExt messageExt = new MessageExt();
        String json = "{\"voucherId\":" + VOUCHER_ID + ",\"userId\":" + USER_ID + ",\"orderId\":" + ORDER_ID + "}";
        messageExt.setBody(json.getBytes(StandardCharsets.UTF_8));
        messageExt.setMsgId("consumer-test-msg-id");
        return messageExt;
    }

    /** DB 无单 + 持锁：进入门禁的前提桩 */
    private void stubGateReached() {
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(null);
        when(lock.tryLock()).thenReturn(true);
    }

    /**
     * SUCCESS 且 DB 无单：建单恰一次，三个 ID 正确；锁释放一次。
     */
    @Test
    void successStatus_noDbOrder_createsOrderOnce_withCorrectIds() {
        stubGateReached();
        when(hashOps.get(TX_KEY, "status")).thenReturn("SUCCESS");

        consumer.onMessage(message());

        ArgumentCaptor<VoucherOrder> captor = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(voucherOrderService, times(1)).createVoucherOrder(captor.capture());
        VoucherOrder saved = captor.getValue();
        assertEquals(ORDER_ID, saved.getId(), "orderId 应取自消息体");
        assertEquals(USER_ID, saved.getUserId(), "userId 应取自消息体");
        assertEquals(VOUCHER_ID, saved.getVoucherId(), "voucherId 应取自消息体");
        verify(lock, times(1)).tryLock();
        verify(redissonClient).getLock(LOCK_KEY);
        verify(lock, times(1)).unlock();
    }

    /**
     * CANCELLED：正常返回、零建单、零 Redis 写入
     * （本批边界：Consumer 不清理任何 Redis 证据，ZREM 已移除）；持锁路径锁正确释放。
     */
    @Test
    void cancelledStatus_returnsNormally_zeroCreate_zeroRedisWrite() {
        stubGateReached();
        when(hashOps.get(TX_KEY, "status")).thenReturn("CANCELLED");

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(stringRedisTemplate, never()).opsForZSet();
        verify(hashOps, times(1)).get(TX_KEY, "status");
        verifyNoMoreInteractions(hashOps);
        verify(lock, times(1)).unlock();
    }

    /**
     * null、空串、未知值、ORDERED：逐项抛可重投异常、零建单、零 Redis 写入；锁正确释放。
     */
    @Test
    void nonSuccessStatuses_eachThrows_zeroCreate_zeroRedisWrite() {
        stubGateReached();
        String[] statuses = {null, "", "PENDING", "ORDERED"};

        for (String status : statuses) {
            when(hashOps.get(TX_KEY, "status")).thenReturn(status);

            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> consumer.onMessage(message()),
                    "status=" + status + " 应拒绝建单并抛出可重投异常");
            assertTrue(thrown.getMessage().contains("RETRY"),
                    "status=" + status + " 的异常应标记可重投，实际：" + thrown.getMessage());
        }

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(stringRedisTemplate, never()).opsForZSet();
        verify(hashOps, never()).put(any(), any(), any());
        verify(lock, times(statuses.length)).unlock();
    }

    /**
     * Redis 读取异常：向外传播、cause 可追溯，零建单；持锁路径锁正确释放。
     */
    @Test
    void redisReadFails_propagatesWithTraceableCause_zeroCreate() {
        stubGateReached();
        RuntimeException cause = new RuntimeException("redis connection refused");
        when(hashOps.get(TX_KEY, "status")).thenThrow(cause);

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> consumer.onMessage(message()));

        assertEquals(cause, thrown.getCause(), "包装异常应保留 Redis 读取原始异常为 cause");
        assertTrue(thrown.getMessage().contains("RETRY"), "应标记可重投，实际：" + thrown.getMessage());
        assertTrue(thrown.getMessage().contains(ORDER_ID.toString()), "异常应携带 orderId 便于定位");
        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(lock, times(1)).unlock();
    }

    /**
     * DB 已有订单：快速幂等路径直接 ACK，不重复建单、不加锁、不读事务状态。
     */
    @Test
    void dbOrderExists_fastIdempotentAck_noDuplicateCreate() {
        VoucherOrder existing = new VoucherOrder();
        existing.setId(ORDER_ID);
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(existing);

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(redissonClient, never()).getLock(anyString());
        verify(stringRedisTemplate, never()).opsForHash();
        verify(lock, never()).unlock();
    }

    /**
     * tryLock=false：抛可重投异常、不读事务状态、不建单、不解锁。
     */
    @Test
    void tryLockFails_throws_noTxRead_noCreate_noUnlock() {
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(null);
        when(lock.tryLock()).thenReturn(false);

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> consumer.onMessage(message()));

        assertTrue(thrown.getMessage().contains("RETRY"), "抢锁失败应标记可重投");
        verify(stringRedisTemplate, never()).opsForHash();
        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(lock, never()).unlock();
    }

    /**
     * 持锁处理期间锁已失效（isHeldByCurrentThread=false）：不 unlock，避免
     * IllegalMonitorStateException 掩盖正常处理结果。
     */
    @Test
    void lockNotOwnedAtRelease_unlockNotCalled() {
        stubGateReached();
        when(hashOps.get(TX_KEY, "status")).thenReturn("SUCCESS");
        when(lock.isHeldByCurrentThread()).thenReturn(false);

        consumer.onMessage(message());

        verify(voucherOrderService, times(1)).createVoucherOrder(any());
        verify(lock, never()).unlock();
    }

    /**
     * unlock 异常不掩盖原拒绝原因：状态拒绝抛出的可重投异常必须原样向外传播。
     */
    @Test
    void unlockFails_doesNotMaskRejectionReason() {
        stubGateReached();
        when(hashOps.get(TX_KEY, "status")).thenReturn("ORDERED");
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> consumer.onMessage(message()));

        assertTrue(thrown.getMessage().contains("RETRY"), "应传播状态拒绝异常，实际：" + thrown.getMessage());
        assertTrue(thrown.getMessage().contains("ORDERED"), "拒绝原因应包含实际状态，实际：" + thrown.getMessage());
        assertFalse(thrown.getMessage().contains("unlock failed"), "解锁异常不得覆盖原拒绝原因");
        verify(voucherOrderService, never()).createVoucherOrder(any());
    }

    /**
     * unlock 异常不把已获得的成功结果变成失败：建单已完成则正常返回。
     */
    @Test
    void unlockFails_doesNotMaskSuccessResult() {
        stubGateReached();
        when(hashOps.get(TX_KEY, "status")).thenReturn("SUCCESS");
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();

        consumer.onMessage(message());

        verify(voucherOrderService, times(1)).createVoucherOrder(any());
    }
}
