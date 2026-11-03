package com.hmdp.mq;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillCompensationService;
import com.hmdp.utils.ReconcileStates;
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
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link SeckillOrderConsumer} 全决策表测试（seckill consistency core / §5.1）。
 * <p>
 * 覆盖：SUCCESS 门禁、CANCELLED 持久凭证补写、ORDERED 以 DB 为准、
 * tx 缺失/未知的登记先行、身份冲突隔离、DUPLICATE/STOCK 统一补偿、
 * 门闩拒绝 ACK、Redis 异常重投、MANUAL 持久前提、锁释放语义。
 * <p>
 * 纯 Mockito 单元测试：不启动 Spring，不连接真实 MySQL/Redis/Broker。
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
    private ISeckillReconcileService reconcileService;
    private SeckillCompensationService compensationService;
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
        reconcileService = mock(ISeckillReconcileService.class);
        compensationService = mock(SeckillCompensationService.class);
        lock = mock(RLock.class);

        when(redissonClient.getLock(anyString())).thenReturn(lock);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOps);
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOps);

        consumer = new SeckillOrderConsumer(voucherOrderService, redissonClient,
                stringRedisTemplate, reconcileService, compensationService);
    }

    // ==================== 桩与工具 ====================

    private MessageExt message() {
        MessageExt messageExt = new MessageExt();
        String json = "{\"voucherId\":" + VOUCHER_ID + ",\"userId\":" + USER_ID + ",\"orderId\":" + ORDER_ID + "}";
        messageExt.setBody(json.getBytes(StandardCharsets.UTF_8));
        messageExt.setMsgId("consumer-test-msg-id");
        return messageExt;
    }

    private Map<Object, Object> tx(String status) {
        Map<Object, Object> map = new HashMap<>();
        map.put("userId", String.valueOf(USER_ID));
        map.put("voucherId", String.valueOf(VOUCHER_ID));
        if (status != null) {
            map.put("status", status);
        }
        return map;
    }

    private SeckillReconcileLog row(String state) {
        return new SeckillReconcileLog()
                .setOrderId(ORDER_ID)
                .setUserId(USER_ID)
                .setVoucherId(VOUCHER_ID)
                .setState(state)
                .setAttemptCount(0)
                .setConflictCount(0);
    }

    private ISeckillReconcileService.EnsureResult ensured(String state) {
        return new ISeckillReconcileService.EnsureResult(row(state), false, false);
    }

    private void stubFastPathNoDbOrderAndLock() {
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(null);
        when(lock.tryLock()).thenReturn(true);
    }

    private RuntimeException assertRetry(Runnable action) {
        RuntimeException thrown = assertThrows(RuntimeException.class, action::run);
        assertTrue(thrown.getMessage() != null && thrown.getMessage().startsWith("RETRY:"),
                "应抛出 RETRY 异常，实际：" + thrown.getMessage());
        return thrown;
    }

    // ==================== SUCCESS ====================

    @Test
    void success_matchingIdentity_createsOrder_andWritesOrderedHint() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));

        consumer.onMessage(message());

        ArgumentCaptor<VoucherOrder> captor = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(voucherOrderService, times(1)).createVoucherOrder(captor.capture());
        assertEquals(ORDER_ID, captor.getValue().getId());
        assertEquals(USER_ID, captor.getValue().getUserId());
        assertEquals(VOUCHER_ID, captor.getValue().getVoucherId());
        verify(hashOps, times(1)).put(TX_KEY, "status", "ORDERED");
        verify(lock, times(1)).unlock();
    }

    @Test
    void success_orderAlreadyInDb_fastIdempotentAck_noLock_noTxRead() {
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(new VoucherOrder().setId(ORDER_ID));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(redissonClient, never()).getLock(anyString());
        verify(stringRedisTemplate, never()).opsForHash();
    }

    @Test
    void success_txIdentityMismatch_conflictPersisted_noCreate() {
        stubFastPathNoDbOrderAndLock();
        Map<Object, Object> mismatched = tx("SUCCESS");
        mismatched.put("userId", "999");
        when(hashOps.entries(TX_KEY)).thenReturn(mismatched);
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.MANUAL));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService, times(1)).recordConflict(eq(ORDER_ID), anyString());
    }

    @Test
    void success_identityFieldsMissing_conflictPersisted_noCreate() {
        stubFastPathNoDbOrderAndLock();
        Map<Object, Object> missing = new HashMap<>();
        missing.put("status", "SUCCESS");
        when(hashOps.entries(TX_KEY)).thenReturn(missing);
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.MANUAL));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService, times(1)).recordConflict(eq(ORDER_ID), anyString());
    }

    @Test
    void gateBlocked_isAcked_withoutCompensation() {
        assertGateAck(SeckillOrderException.Code.GATE_BLOCKED);
    }

    @Test
    void gateManual_isAcked_withoutCompensation() {
        assertGateAck(SeckillOrderException.Code.GATE_MANUAL);
    }

    @Test
    void gateConflict_persistsEvidenceAfterRollback_thenAcks() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                "gate", "CONFLICT_NOTE", null))
                .when(voucherOrderService).createVoucherOrder(any());
        when(reconcileService.persistConflictAfterRollback(ORDER_ID, "CONFLICT_NOTE"))
                .thenReturn(true);

        consumer.onMessage(message());

        verify(reconcileService, times(1))
                .persistConflictAfterRollback(ORDER_ID, "CONFLICT_NOTE");
        verify(compensationService, never()).compensate(any(), any(), any(), any());
        verify(lock, times(1)).unlock();
    }

    @Test
    void gateConflict_evidenceNotPersisted_throwsRetry_noAck() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                "gate", "CONFLICT_NOTE", null))
                .when(voucherOrderService).createVoucherOrder(any());
        when(reconcileService.persistConflictAfterRollback(ORDER_ID, "CONFLICT_NOTE"))
                .thenReturn(false);

        assertRetry(() -> consumer.onMessage(message()));

        verify(compensationService, never()).compensate(any(), any(), any(), any());
        verify(lock, times(1)).unlock();
    }

    @Test
    void gateConflict_persistenceThrows_throwsRetry_noAck() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                "gate", "CONFLICT_NOTE", null))
                .when(voucherOrderService).createVoucherOrder(any());
        when(reconcileService.persistConflictAfterRollback(ORDER_ID, "CONFLICT_NOTE"))
                .thenThrow(new RuntimeException("db down"));

        assertRetry(() -> consumer.onMessage(message()));

        verify(compensationService, never()).compensate(any(), any(), any(), any());
    }

    private void assertGateAck(SeckillOrderException.Code code) {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(code, "gate"))
                .when(voucherOrderService).createVoucherOrder(any());

        consumer.onMessage(message());

        verify(compensationService, never()).compensate(any(), any(), any(), any());
        verify(lock, times(1)).unlock();
    }

    // ==================== DUPLICATE / STOCK ====================

    @Test
    void duplicate_compensationCancelled_isAcked() {
        assertCompensationAck(SeckillOrderException.Code.DUPLICATE,
                new SeckillCompensationService.Outcome(
                        SeckillCompensationService.Status.CANCELLED, "rc=0"));
    }

    @Test
    void stock_compensationCancelled_isAcked() {
        assertCompensationAck(SeckillOrderException.Code.STOCK,
                new SeckillCompensationService.Outcome(
                        SeckillCompensationService.Status.CANCELLED, "rc=1"));
    }

    private void assertCompensationAck(SeckillOrderException.Code code,
                                       SeckillCompensationService.Outcome outcome) {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(code, "fail"))
                .when(voucherOrderService).createVoucherOrder(any());
        when(compensationService.compensate(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_CONSUMER)).thenReturn(outcome);

        consumer.onMessage(message());

        verify(compensationService, times(1)).compensate(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_CONSUMER);
        verify(lock, times(1)).unlock();
    }

    @Test
    void stock_compensationRetryLater_throwsRetry_noAck() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.STOCK, "fail"))
                .when(voucherOrderService).createVoucherOrder(any());
        when(compensationService.compensate(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_CONSUMER))
                .thenReturn(new SeckillCompensationService.Outcome(
                        SeckillCompensationService.Status.RETRY_LATER, "rc=3"));

        assertRetry(() -> consumer.onMessage(message()));
        verify(lock, times(1)).unlock();
    }

    @Test
    void compensationThrows_throwsRetry() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.DUPLICATE, "fail"))
                .when(voucherOrderService).createVoucherOrder(any());
        when(compensationService.compensate(any(), any(), any(), anyString()))
                .thenThrow(new RuntimeException("db down"));

        assertRetry(() -> consumer.onMessage(message()));
    }

    @Test
    void saveFailed_throwsRetry() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new SeckillOrderException(SeckillOrderException.Code.SAVE_FAILED, "false"))
                .when(voucherOrderService).createVoucherOrder(any());

        assertRetry(() -> consumer.onMessage(message()));
        verify(compensationService, never()).compensate(any(), any(), any(), any());
    }

    // ==================== CANCELLED ====================

    @Test
    void cancelled_rowAbsent_persistsCancelledRow_zrem_noCreate() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONSUMER_CANCELLED), eq(ReconcileStates.CANCELLED)))
                .thenReturn(ensured(ReconcileStates.CANCELLED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(zSetOps, times(1)).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void cancelled_existingCancelledRow_zrem_noCreate() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONSUMER_CANCELLED), eq(ReconcileStates.CANCELLED)))
                .thenReturn(ensured(ReconcileStates.CANCELLED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(zSetOps, times(1)).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void cancelled_butRowLanded_terminalRetained_conflictRecorded() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONSUMER_CANCELLED), eq(ReconcileStates.CANCELLED)))
                .thenReturn(ensured(ReconcileStates.LANDED));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.LANDED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService).recordConflict(eq(ORDER_ID), anyString());
        verify(zSetOps, never()).remove(eq("seckill:tx:zset"), eq(String.valueOf(ORDER_ID)));
    }

    @Test
    void cancelled_registrationWriteFails_throwsRetry() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(reconcileService.ensureRow(any(), any(), any(), anyString(), anyString()))
                .thenThrow(new RuntimeException("db down"));

        assertRetry(() -> consumer.onMessage(message()));
        verify(voucherOrderService, never()).createVoucherOrder(any());
    }

    // ==================== ORDERED ====================

    @Test
    void ordered_dbOrderMissing_conflictPersisted_noCreate() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("ORDERED"));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.MANUAL));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService).recordConflict(eq(ORDER_ID), anyString());
    }

    @Test
    void ordered_dbOrderExists_idempotentAck_backfillsLanded() {
        VoucherOrder existing = new VoucherOrder().setId(ORDER_ID);
        // 第一次快速检查返回 null；进入 ORDERED 分支后再次核 DB 命中
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(null, existing);
        when(lock.tryLock()).thenReturn(true);
        when(hashOps.entries(TX_KEY)).thenReturn(tx("ORDERED"));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONSUMER), eq(ReconcileStates.LANDED)))
                .thenReturn(ensured(ReconcileStates.LANDED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService, never()).markLandedFromOpen(any(), anyString());
    }

    // ==================== tx 缺失 / 未知 ====================

    @Test
    void txMissing_noRow_registersPending_thenThrowsRetry() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(reconcileService.getRow(ORDER_ID)).thenReturn(null);
        when(reconcileService.ensurePending(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_CONSUMER)).thenReturn(ensured(ReconcileStates.PENDING));

        assertRetry(() -> consumer.onMessage(message()));

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService).ensurePending(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_CONSUMER);
    }

    @Test
    void txMissing_registrationFails_throwsRetry_withoutAck() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(reconcileService.getRow(ORDER_ID)).thenReturn(null);
        when(reconcileService.ensurePending(any(), any(), any(), anyString()))
                .thenThrow(new RuntimeException("db down"));

        assertRetry(() -> consumer.onMessage(message()));
    }

    @Test
    void txMissing_rowCancelled_ackAndZrem() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(reconcileService.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(zSetOps, times(1)).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void txMissing_rowLandedButDbMissing_conflictPersisted() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(reconcileService.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED));
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.LANDED));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService).recordConflict(eq(ORDER_ID), anyString());
    }

    @Test
    void unknownStatus_rowManual_ackWithoutAction() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("PENDING"));
        when(reconcileService.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.MANUAL));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(compensationService, never()).compensate(any(), any(), any(), any());
    }

    @Test
    void unknownStatus_rowCancelling_throwsRetry() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("PENDING"));
        when(reconcileService.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING));

        assertRetry(() -> consumer.onMessage(message()));
    }

    @Test
    void rowIdentityMismatch_conflictPersisted() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        SeckillReconcileLog mismatched = row(ReconcileStates.MANUAL).setUserId(999L);
        when(reconcileService.getRow(ORDER_ID)).thenReturn(mismatched);
        when(reconcileService.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_CONFLICT), eq(ReconcileStates.MANUAL)))
                .thenReturn(ensured(ReconcileStates.MANUAL));

        consumer.onMessage(message());

        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(reconcileService).recordConflict(eq(ORDER_ID), anyString());
    }

    // ==================== Redis / 锁 ====================

    @Test
    void redisReadFails_propagatesRetry_zeroCreate_zeroCompensation() {
        stubFastPathNoDbOrderAndLock();
        RuntimeException cause = new RuntimeException("redis connection refused");
        when(hashOps.entries(TX_KEY)).thenThrow(cause);

        RuntimeException thrown = assertRetry(() -> consumer.onMessage(message()));

        assertEquals(cause, thrown.getCause(), "应保留 Redis 原始异常为 cause");
        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(compensationService, never()).compensate(any(), any(), any(), any());
        verify(lock, times(1)).unlock();
    }

    @Test
    void tryLockFails_throwsRetry_noTxRead_noUnlock() {
        when(voucherOrderService.getById(ORDER_ID)).thenReturn(null);
        when(lock.tryLock()).thenReturn(false);

        assertRetry(() -> consumer.onMessage(message()));

        verify(stringRedisTemplate, never()).opsForHash();
        verify(voucherOrderService, never()).createVoucherOrder(any());
        verify(lock, never()).unlock();
    }

    @Test
    void lockNotOwnedAtRelease_unlockNotCalled() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(lock.isHeldByCurrentThread()).thenReturn(false);

        consumer.onMessage(message());

        verify(voucherOrderService, times(1)).createVoucherOrder(any());
        verify(lock, never()).unlock();
    }

    @Test
    void unlockFails_doesNotMaskRejectionReason() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(reconcileService.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING));
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();

        RuntimeException thrown = assertRetry(() -> consumer.onMessage(message()));

        assertTrue(thrown.getMessage().contains("CANCELLING"),
                "拒绝原因应保留，实际：" + thrown.getMessage());
        assertFalse(thrown.getMessage().contains("unlock failed"));
    }

    @Test
    void unlockFails_doesNotMaskSuccess() {
        stubFastPathNoDbOrderAndLock();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();

        consumer.onMessage(message());

        verify(voucherOrderService, times(1)).createVoucherOrder(any());
    }
}
