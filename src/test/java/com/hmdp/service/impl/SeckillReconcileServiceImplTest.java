package com.hmdp.service.impl;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.mapper.SeckillReconcileLogMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 登记行状态机与门闩测试（seckill-repair-plan §3.3/§6.3）。
 * 纯 Mockito：验证条件更新的分支选择与终态不覆盖规则；真实 InnoDB 行锁行为需 T7。
 */
class SeckillReconcileServiceImplTest {

    private static final Long ORDER_ID = 30L;
    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;

    private SeckillReconcileLogMapper mapper;
    private SeckillReconcileServiceImpl service;

    @BeforeEach
    void setUp() {
        mapper = mock(SeckillReconcileLogMapper.class);
        service = new SeckillReconcileServiceImpl();
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
    }

    private SeckillReconcileLog row(String state, Long userId, Long voucherId) {
        return new SeckillReconcileLog()
                .setOrderId(ORDER_ID)
                .setUserId(userId)
                .setVoucherId(voucherId)
                .setState(state)
                .setAttemptCount(0)
                .setConflictCount(0);
    }

    private void assertCode(SeckillOrderException.Code expected, Runnable action) {
        SeckillOrderException ex = assertThrows(SeckillOrderException.class, action::run);
        assertEquals(expected, ex.getCode(), "异常编码不符，实际：" + ex.getMessage());
    }

    // ==================== ensure-row ====================

    @Test
    void ensurePending_rowAbsent_insertsPending() {
        when(mapper.selectById(ORDER_ID)).thenReturn(null);
        when(mapper.insert(any(SeckillReconcileLog.class))).thenReturn(1);

        ISeckillReconcileService.EnsureResult result =
                service.ensurePending(ORDER_ID, USER_ID, VOUCHER_ID, "TEST");

        assertTrue(result.isCreated());
        assertFalse(result.isIdentityConflict());
        assertEquals(ReconcileStates.PENDING, result.getRow().getState());
        ArgumentCaptor<SeckillReconcileLog> captor = ArgumentCaptor.forClass(SeckillReconcileLog.class);
        verify(mapper).insert(captor.capture());
        assertEquals(ReconcileStates.PENDING, captor.getValue().getState());
        assertEquals(USER_ID, captor.getValue().getUserId());
        assertEquals(VOUCHER_ID, captor.getValue().getVoucherId());
    }

    @Test
    void ensureRow_openIdentityMismatch_marksManualAndReportsConflict() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING, 1L, VOUCHER_ID));
        when(mapper.bumpConflict(eq(ORDER_ID), anyString())).thenReturn(1);
        when(mapper.markManualFromOpen(eq(ORDER_ID), eq(ReconcileStates.SOURCE_CONFLICT), anyString()))
                .thenReturn(1);

        ISeckillReconcileService.EnsureResult result =
                service.ensureRow(ORDER_ID, USER_ID, VOUCHER_ID, "TEST", ReconcileStates.PENDING);

        assertTrue(result.isIdentityConflict());
        verify(mapper).markManualFromOpen(eq(ORDER_ID), eq(ReconcileStates.SOURCE_CONFLICT), anyString());
    }

    @Test
    void ensureRow_terminalIdentityMismatch_keepsStateAndOnlyRecordsConflict() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED, 1L, VOUCHER_ID));
        when(mapper.bumpConflict(eq(ORDER_ID), anyString())).thenReturn(1);

        ISeckillReconcileService.EnsureResult result =
                service.ensureRow(ORDER_ID, USER_ID, VOUCHER_ID, "TEST", ReconcileStates.PENDING);

        assertTrue(result.isIdentityConflict());
        assertEquals(ReconcileStates.CANCELLED, result.getRow().getState());
        verify(mapper, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    @Test
    void ensureRow_nullIdentityFields_areFilledWithoutConflict() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING, null, null));
        when(mapper.fillMissingIdentity(ORDER_ID, USER_ID, VOUCHER_ID)).thenReturn(1);

        ISeckillReconcileService.EnsureResult result =
                service.ensurePending(ORDER_ID, USER_ID, VOUCHER_ID, "TEST");

        assertFalse(result.isIdentityConflict());
        assertEquals(USER_ID, result.getRow().getUserId());
        assertEquals(VOUCHER_ID, result.getRow().getVoucherId());
        verify(mapper).fillMissingIdentity(ORDER_ID, USER_ID, VOUCHER_ID);
    }

    // ==================== 门闩 declareLanding ====================

    @Test
    void declareLanding_rowAbsent_insertsLanded() {
        when(mapper.selectById(ORDER_ID)).thenReturn(null);
        when(mapper.insert(any(SeckillReconcileLog.class))).thenReturn(1);

        service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID);

        ArgumentCaptor<SeckillReconcileLog> captor = ArgumentCaptor.forClass(SeckillReconcileLog.class);
        verify(mapper).insert(captor.capture());
        assertEquals(ReconcileStates.LANDED, captor.getValue().getState());
        verify(mapper, never()).markLandedFromPending(any(), anyString());
    }

    @Test
    void declareLanding_pending_casWins() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING, USER_ID, VOUCHER_ID));
        when(mapper.markLandedFromPending(ORDER_ID, ReconcileStates.SOURCE_CONSUMER)).thenReturn(1);

        service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID);

        verify(mapper).markLandedFromPending(ORDER_ID, ReconcileStates.SOURCE_CONSUMER);
    }

    @Test
    void declareLanding_alreadyLanded_proceeds() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED, USER_ID, VOUCHER_ID));

        service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID);

        verify(mapper, never()).markLandedFromPending(any(), anyString());
        verify(mapper, never()).insert(any());
    }

    @Test
    void declareLanding_cancelled_gateBlocked() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED, USER_ID, VOUCHER_ID));

        assertCode(SeckillOrderException.Code.GATE_BLOCKED,
                () -> service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID));
    }

    @Test
    void declareLanding_cancelling_gateBlocked() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING, USER_ID, VOUCHER_ID));

        assertCode(SeckillOrderException.Code.GATE_BLOCKED,
                () -> service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID));
    }

    @Test
    void declareLanding_manual_gateManual() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.MANUAL, USER_ID, VOUCHER_ID));

        assertCode(SeckillOrderException.Code.GATE_MANUAL,
                () -> service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID));
    }

    @Test
    void declareLanding_identityMismatch_throwsWithNote_withoutWritingInsideOrderTransaction() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED, 1L, VOUCHER_ID));

        SeckillOrderException ex = assertThrows(SeckillOrderException.class,
                () -> service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID));

        assertEquals(SeckillOrderException.Code.CONFLICT, ex.getCode());
        assertTrue(ex.getConflictNote() != null
                        && ex.getConflictNote().contains("IDENTITY_CONFLICT"),
                "异常必须携带冲突摘要供回滚后独立持久化，实际：" + ex.getConflictNote());
        // 订单事务内不得写冲突证据：任何写入都会被回滚连带撤销
        verify(mapper, never()).bumpConflict(any(), anyString());
        verify(mapper, never()).markManualFromOpen(any(), anyString(), anyString());
        verify(mapper, never()).markLandedFromPending(any(), anyString());
        verify(mapper, never()).fillMissingIdentity(any(), any(), any());
    }

    // ==================== 回滚后的独立冲突持久化（Fix 1） ====================

    @Test
    void persistConflictAfterRollback_openRow_bumpsAndMarksManual() {
        when(mapper.bumpConflict(ORDER_ID, "note")).thenReturn(1);
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING, USER_ID, VOUCHER_ID));
        when(mapper.markManualFromOpen(ORDER_ID, ReconcileStates.SOURCE_CONFLICT, "note")).thenReturn(1);

        assertTrue(service.persistConflictAfterRollback(ORDER_ID, "note"));

        verify(mapper).bumpConflict(ORDER_ID, "note");
        verify(mapper).markManualFromOpen(ORDER_ID, ReconcileStates.SOURCE_CONFLICT, "note");
    }

    @Test
    void persistConflictAfterRollback_terminalRow_keepsStateAndOnlyBumps() {
        when(mapper.bumpConflict(ORDER_ID, "note")).thenReturn(1);
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED, USER_ID, VOUCHER_ID));

        assertTrue(service.persistConflictAfterRollback(ORDER_ID, "note"));

        verify(mapper).bumpConflict(ORDER_ID, "note");
        verify(mapper, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    @Test
    void persistConflictAfterRollback_rowMissing_returnsFalse() {
        when(mapper.bumpConflict(ORDER_ID, "note")).thenReturn(0);

        assertFalse(service.persistConflictAfterRollback(ORDER_ID, "note"));

        verify(mapper, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    @Test
    void persistConflictAfterRollback_mapperThrows_propagatesForRetry() {
        when(mapper.bumpConflict(ORDER_ID, "note"))
                .thenThrow(new RuntimeException("db down"));

        assertThrows(RuntimeException.class,
                () -> service.persistConflictAfterRollback(ORDER_ID, "note"));
        verify(mapper, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    @Test
    void declareLanding_pendingCasLosesToCancelling_gateBlocked() {
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING, USER_ID, VOUCHER_ID));
        when(mapper.markLandedFromPending(ORDER_ID, ReconcileStates.SOURCE_CONSUMER)).thenReturn(0);
        when(mapper.selectByIdForUpdate(ORDER_ID))
                .thenReturn(row(ReconcileStates.CANCELLING, USER_ID, VOUCHER_ID));

        assertCode(SeckillOrderException.Code.GATE_BLOCKED,
                () -> service.declareLanding(ORDER_ID, USER_ID, VOUCHER_ID));
        verify(mapper).selectByIdForUpdate(ORDER_ID);
    }

    // ==================== 认领与预算 ====================

    @Test
    void claim_success() {
        when(mapper.claim(eq(ORDER_ID), anyString(), any(), anyInt())).thenReturn(1);

        assertTrue(service.claim(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE));
    }

    @Test
    void claim_budgetExhausted_marksManual() {
        when(mapper.claim(eq(ORDER_ID), anyString(), any(), anyInt())).thenReturn(0);
        SeckillReconcileLog exhausted = row(ReconcileStates.PENDING, USER_ID, VOUCHER_ID)
                .setAttemptCount(5);
        when(mapper.selectById(ORDER_ID)).thenReturn(exhausted);
        when(mapper.markBudgetExhausted(eq(ORDER_ID), anyInt(), anyString())).thenReturn(1);

        assertFalse(service.claim(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE));
        verify(mapper).markBudgetExhausted(eq(ORDER_ID), anyInt(), anyString());
    }

    @Test
    void claim_notWonAndNotExhausted_returnsFalseWithoutManual() {
        when(mapper.claim(eq(ORDER_ID), anyString(), any(), anyInt())).thenReturn(0);
        when(mapper.selectById(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING, USER_ID, VOUCHER_ID));

        assertFalse(service.claim(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE));
        verify(mapper, never()).markBudgetExhausted(any(), anyInt(), anyString());
    }

    @Test
    void markManualFromOpen_casNotWon_returnsFalse() {
        // 终态保护由 SQL 的 WHERE state IN ('PENDING','CANCELLING') 提供；
        // 本单测只验证 affected=0 被如实返回，调用方必须重读分流。
        when(mapper.markManualFromOpen(eq(ORDER_ID), anyString(), anyString())).thenReturn(0);

        assertFalse(service.markManualFromOpen(ORDER_ID, "TEST", "note"));
        verify(mapper).markManualFromOpen(ORDER_ID, "TEST", "note");
    }
}
