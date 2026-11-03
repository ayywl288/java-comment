package com.hmdp.service.impl;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 补偿统一入口测试（seckill-repair-plan §4.1/§6.1）。
 * 使用 mock 覆盖 rc=0..5、调用歧义隔离、迟到执行者、DB 优先与 MANUAL 持久化分支；
 * 真实 Lua 行为由 {@link com.hmdp.mq.SeckillCompensateLuaTest} 在专用 Redis 上验证。
 */
class SeckillCompensationServiceTest {

    private static final Long ORDER_ID = 30L;
    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;
    private static final String TX_KEY = "seckill:tx:" + ORDER_ID;

    private StringRedisTemplate redis;
    private ISeckillReconcileService reconcile;
    private VoucherOrderMapper orderMapper;
    @SuppressWarnings("unchecked")
    private final HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    private final ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);

    private StubCompensationService service;

    @BeforeEach
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        reconcile = mock(ISeckillReconcileService.class);
        orderMapper = mock(VoucherOrderMapper.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        when(redis.opsForZSet()).thenReturn(zSetOps);
        service = new StubCompensationService(redis, reconcile, orderMapper);
    }

    /**
     * 测试替身：隔离子脚本调用，精确控制 rc 与调用异常。
     * 脚本本身（KEYS/ARGV/返回码）由专用 Redis 上的冻结测试验证。
     */
    private static final class StubCompensationService extends SeckillCompensationService {
        Long rc;
        RuntimeException error;
        int scriptCalls;

        StubCompensationService(StringRedisTemplate redis,
                                 ISeckillReconcileService reconcile,
                                 VoucherOrderMapper orderMapper) {
            super(redis, reconcile, orderMapper);
        }

        @Override
        Long executeCompensateScript(Long orderId, Long userId, Long voucherId) {
            scriptCalls++;
            if (error != null) {
                throw error;
            }
            return rc;
        }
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

    private void stubClaimedPending() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.PENDING), false, false));
        when(reconcile.claim(eq(ORDER_ID), anyString())).thenReturn(true);
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
    }

    private void stubRc(Long rc) {
        service.rc = rc;
        service.error = null;
    }

    private void stubRcThrows(RuntimeException error) {
        service.rc = null;
        service.error = error;
    }

    // ==================== rc=0/1 ====================

    @Test
    void rc0_fullCompensation_marksCancelled() {
        stubClaimedPending();
        stubRc(0L);
        when(reconcile.markCancelledFromOpen(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CANCELLED, outcome.getStatus());
        verify(reconcile).markCancelledFromOpen(eq(ORDER_ID), anyString());
        verify(zSetOps).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void rc1_alreadyCancelled_marksCancelledWithoutSecondWrite() {
        stubClaimedPending();
        stubRc(1L);
        when(reconcile.markCancelledFromOpen(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CANCELLED, outcome.getStatus());
        verify(zSetOps).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    // ==================== rc=2 ====================

    @Test
    void rc2_dbOrderExists_marksLanded() {
        stubClaimedPending();
        stubRc(2L);
        // 第一次 selectById 是认领前 Double Check；第二次是 rc=2 的 DB 核实
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null,
                new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.LANDED, outcome.getStatus());
    }

    @Test
    void rc2_dbOrderMissing_marksManualConflict() {
        stubClaimedPending();
        stubRc(2L);
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.markManualFromOpen(eq(ORDER_ID), eq(ReconcileStates.SOURCE_CONFLICT),
                anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
    }

    // ==================== rc=3/4/5 ====================

    @Test
    void rc3_noEvidence_releasesClaimForRetry() {
        stubClaimedPending();
        stubRc(3L);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING).setAttemptCount(1));
        when(reconcile.releaseClaim(eq(ORDER_ID), anyString(), any())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.RETRY_LATER, outcome.getStatus());
        verify(reconcile).releaseClaim(eq(ORDER_ID), anyString(), any());
    }

    @Test
    void rc4_paramOrIdentity_marksManual() {
        assertManualForRc(4L, ReconcileStates.SOURCE_PARAM_OR_IDENTITY);
    }

    @Test
    void rc5_fingerprintIncomplete_marksManual() {
        assertManualForRc(5L, ReconcileStates.SOURCE_FINGERPRINT_INCOMPLETE);
    }

    private void assertManualForRc(long rc, String expectedSource) {
        stubClaimedPending();
        stubRc(rc);
        when(reconcile.markManualFromOpen(eq(ORDER_ID), eq(expectedSource), anyString()))
                .thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
        verify(reconcile).markManualFromOpen(eq(ORDER_ID), eq(expectedSource), anyString());
    }

    // ==================== 调用歧义 ====================

    @Test
    void ambiguity_butStatusCancelled_confirmsTerminal() {
        stubClaimedPending();
        stubRcThrows(new RuntimeException("timeout"));
        when(hashOps.get(TX_KEY, "status")).thenReturn("CANCELLED");
        when(reconcile.markCancelledFromOpen(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CANCELLED, outcome.getStatus());
    }

    @Test
    void ambiguity_statusStillSuccess_isolatesAsManual_noReplay() {
        stubClaimedPending();
        stubRcThrows(new RuntimeException("timeout"));
        when(hashOps.get(TX_KEY, "status")).thenReturn("SUCCESS");
        when(reconcile.markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_AMBIGUOUS), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
        // 不得再次调用脚本（只调用过一次，且已异常）
        assertEquals(1, service.scriptCalls);
    }

    @Test
    void ambiguity_statusReadFails_isolatesAsManualReadFailure() {
        stubClaimedPending();
        stubRcThrows(new RuntimeException("timeout"));
        when(hashOps.get(TX_KEY, "status")).thenThrow(new RuntimeException("redis down"));
        when(reconcile.markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_AMBIGUOUS_READ), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
    }

    // ==================== 登记/DB 优先 ====================

    @Test
    void identityConflictFromEnsure_returnsConflict_noClaim() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.MANUAL), true, false));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CONFLICT, outcome.getStatus());
        verify(reconcile, never()).claim(any(), anyString());
        assertEquals(0, service.scriptCalls);
    }

    @Test
    void existingCancelledRow_returnsCancelled_withoutLua() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.CANCELLED), false, false));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CANCELLED, outcome.getStatus());
        verify(reconcile, never()).claim(any(), anyString());
        verify(zSetOps).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void existingManualRow_returnsManual_withoutLua() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.MANUAL), false, false));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
        verify(reconcile, never()).claim(any(), anyString());
    }

    @Test
    void dbOrderExistsBeforeClaim_marksLanded_noLua() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.PENDING), false, false));
        when(orderMapper.selectById(ORDER_ID))
                .thenReturn(new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.LANDED, outcome.getStatus());
        verify(reconcile, never()).claim(any(), anyString());
        assertEquals(0, service.scriptCalls);
        verify(zSetOps).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void claimNotWon_rowManual_returnsManual() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.PENDING), false, false));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.claim(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.MANUAL));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.MANUAL, outcome.getStatus());
        assertEquals(0, service.scriptCalls);
    }

    @Test
    void lateWriter_finalizeLosesToTerminal_rowNotOverwritten_conflictRecorded() {
        stubClaimedPending();
        stubRc(0L);
        when(reconcile.markCancelledFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED));
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CONFLICT, outcome.getStatus());
        verify(reconcile).recordConflict(eq(ORDER_ID), anyString());
        verify(reconcile, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    // ==================== Fix 2：DB 订单存在时的 LANDED 条件更新 ====================

    private void stubDbOrderExistsBeforeClaim() {
        when(reconcile.ensureRow(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                anyString(), eq(ReconcileStates.PENDING)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.PENDING), false, false));
        when(orderMapper.selectById(ORDER_ID))
                .thenReturn(new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
    }

    @Test
    void dbOrder_casFalse_rereadLanded_returnsLandedAndZrem() {
        stubDbOrderExistsBeforeClaim();
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.LANDED, outcome.getStatus());
        verify(zSetOps).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void dbOrder_casFalse_rereadCancelled_returnsConflict_keepsIndex() {
        assertDbOrderTerminalConflict(ReconcileStates.CANCELLED);
    }

    @Test
    void dbOrder_casFalse_rereadManual_returnsConflict_keepsIndex() {
        assertDbOrderTerminalConflict(ReconcileStates.MANUAL);
    }

    private void assertDbOrderTerminalConflict(String terminalState) {
        stubDbOrderExistsBeforeClaim();
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(terminalState));
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(true);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.CONFLICT, outcome.getStatus());
        verify(reconcile).recordConflict(eq(ORDER_ID), anyString());
        verify(zSetOps, never()).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
        assertEquals(0, service.scriptCalls);
    }

    @Test
    void dbOrder_casFalse_rereadThrows_returnsRetry_keepsIndex() {
        stubDbOrderExistsBeforeClaim();
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenThrow(new RuntimeException("db down"));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.RETRY_LATER, outcome.getStatus());
        verify(zSetOps, never()).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void dbOrder_conflictWriteFails_returnsRetry_keepsIndex() {
        stubDbOrderExistsBeforeClaim();
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED));
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(false);

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.RETRY_LATER, outcome.getStatus());
        verify(zSetOps, never()).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }

    @Test
    void dbOrder_casFalse_rereadOpen_returnsRetry_keepsIndex() {
        stubDbOrderExistsBeforeClaim();
        when(reconcile.markLandedFromOpen(eq(ORDER_ID), anyString())).thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING));

        SeckillCompensationService.Outcome outcome =
                service.compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_CONSUMER);

        assertEquals(SeckillCompensationService.Status.RETRY_LATER, outcome.getStatus());
        verify(reconcile, never()).recordConflict(any(), anyString());
        verify(zSetOps, never()).remove("seckill:tx:zset", String.valueOf(ORDER_ID));
    }
}
