package com.hmdp.job;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.service.impl.SeckillCompensationService;
import com.hmdp.utils.ReconcileStates;
import com.hmdp.utils.RedisConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 对账 Job 三通道分支测试（seckill-repair-plan §5.3）。
 * 重点：不再无条件删索引；Hash+DB 皆无 → MANUAL 且保留索引；租约矩阵；
 * PENDING 走统一补偿；Redis 读失败不改变状态。
 */
class SeckillReconciliationJobTest {

    private static final Long ORDER_ID = 30L;
    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;
    private static final String ORDER_ID_STR = String.valueOf(ORDER_ID);
    private static final String TX_KEY = "seckill:tx:" + ORDER_ID;
    private static final String ZSET_KEY = RedisConstants.SECKILL_TX_ZSET_KEY;

    private StringRedisTemplate redis;
    private VoucherOrderMapper orderMapper;
    private RedissonClient redisson;
    private ISeckillReconcileService reconcile;
    private SeckillCompensationService compensation;
    private RLock lock;
    @SuppressWarnings("unchecked")
    private final ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
    @SuppressWarnings("unchecked")
    private final HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);

    private SeckillReconciliationJob job;

    @BeforeEach
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        orderMapper = mock(VoucherOrderMapper.class);
        redisson = mock(RedissonClient.class);
        reconcile = mock(ISeckillReconcileService.class);
        compensation = mock(SeckillCompensationService.class);
        lock = mock(RLock.class);

        when(redis.opsForZSet()).thenReturn(zSetOps);
        when(redis.opsForHash()).thenReturn(hashOps);
        when(redisson.getLock(anyString())).thenReturn(lock);
        when(lock.isHeldByCurrentThread()).thenReturn(true);

        when(zSetOps.rangeByScore(eq(ZSET_KEY), anyDouble(), anyDouble()))
                .thenReturn(Collections.emptySet());
        when(reconcile.listPendingDue(anyInt())).thenReturn(Collections.emptyList());
        when(reconcile.listExpiredCancelling(anyInt(), anyInt())).thenReturn(Collections.emptyList());

        job = new SeckillReconciliationJob(redis, orderMapper, redisson, reconcile, compensation);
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

    private Map<Object, Object> tx(String status) {
        Map<Object, Object> map = new HashMap<>();
        map.put("userId", String.valueOf(USER_ID));
        map.put("voucherId", String.valueOf(VOUCHER_ID));
        map.put("createTime", String.valueOf(System.currentTimeMillis() / 1000 - 3600));
        if (status != null) {
            map.put("status", status);
        }
        return map;
    }

    private void zsetContainsOrder() {
        when(zSetOps.rangeByScore(eq(ZSET_KEY), anyDouble(), anyDouble()))
                .thenReturn(new LinkedHashSet<>(Arrays.asList(ORDER_ID_STR)));
    }

    private void stubLockAcquired() throws InterruptedException {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
    }

    // ==================== 通道一 ====================

    @Test
    void dbOrderExists_backfillsLanded_writesOrderedHint_andZrem() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(ORDER_ID))
                .thenReturn(new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING));
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET)).thenReturn(true);

        job.reconcile();

        verify(reconcile).markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET);
        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void cancellingRowWithCommittedDbOrder_marksLandedAndRecordsConflict() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(ORDER_ID))
                .thenReturn(new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLING));
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET)).thenReturn(true);
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(true);

        job.reconcile();

        verify(reconcile).markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET);
        verify(reconcile).recordConflict(eq(ORDER_ID), anyString());
        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void hashAndRowAndDbAllMissing_importsManual_andKeepsIndex() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(null);
        when(reconcile.ensureRow(eq(ORDER_ID), isNull(), isNull(),
                eq(ReconcileStates.SOURCE_JOB_HASH_LOST), eq(ReconcileStates.MANUAL)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        new SeckillReconcileLog().setOrderId(ORDER_ID)
                                .setState(ReconcileStates.MANUAL), false, true));

        job.reconcile();

        verify(reconcile).ensureRow(eq(ORDER_ID), isNull(), isNull(),
                eq(ReconcileStates.SOURCE_JOB_HASH_LOST), eq(ReconcileStates.MANUAL));
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void cancelledRow_removesIndex() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED));

        job.reconcile();

        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void manualRow_isSkipped_keepsIndex() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.MANUAL));

        job.reconcile();

        verify(compensation, never()).compensate(any(), any(), any(), any());
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void pendingRow_compensates_andRemovesIndexOnCancelled() throws InterruptedException {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING));
        stubLockAcquired();
        when(compensation.compensate(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_JOB_ZSET))
                .thenReturn(new SeckillCompensationService.Outcome(
                        SeckillCompensationService.Status.CANCELLED, "rc=0"));

        job.reconcile();

        verify(compensation).compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_JOB_ZSET);
        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void pendingRow_lockFails_skipsCompensation() throws InterruptedException {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.PENDING));
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);

        job.reconcile();

        verify(compensation, never()).compensate(any(), any(), any(), any());
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void invalidZsetMember_isPreserved() {
        when(zSetOps.rangeByScore(eq(ZSET_KEY), anyDouble(), anyDouble()))
                .thenReturn(new LinkedHashSet<>(Arrays.asList("not-a-number")));

        job.reconcile();

        verify(orderMapper, never()).selectById(any());
        verify(zSetOps, never()).remove(eq(ZSET_KEY), eq("not-a-number"));
    }

    // ==================== 租约矩阵 ====================

    @Test
    void leaseExpired_txCancelled_finalizesAndZrem() {
        zsetContainsOrder();
        SeckillReconcileLog expired = row(ReconcileStates.CANCELLING)
                .setClaimTime(LocalDateTime.now().minusMinutes(10));
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(expired);
        when(reconcile.markCancelledFromOpen(ORDER_ID, "LEASE_CHECK")).thenReturn(true);

        job.reconcile();

        verify(reconcile).markCancelledFromOpen(ORDER_ID, "LEASE_CHECK");
        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void leaseExpired_txSuccess_marksManual() {
        zsetContainsOrder();
        SeckillReconcileLog expired = row(ReconcileStates.CANCELLING)
                .setClaimTime(LocalDateTime.now().minusMinutes(10));
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(expired);
        when(reconcile.ensureRow(eq(ORDER_ID), isNull(), isNull(),
                eq(ReconcileStates.SOURCE_LEASE_LOST_STATUS_SUCCESS), eq(ReconcileStates.MANUAL)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        expired, false, false));
        when(reconcile.markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_LEASE_LOST_STATUS_SUCCESS), anyString()))
                .thenReturn(true);

        job.reconcile();

        verify(reconcile).markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_LEASE_LOST_STATUS_SUCCESS), anyString());
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void leaseExpired_txMissing_marksManualEvidence() {
        zsetContainsOrder();
        SeckillReconcileLog expired = row(ReconcileStates.CANCELLING)
                .setClaimTime(LocalDateTime.now().minusMinutes(10));
        when(hashOps.entries(TX_KEY)).thenReturn(new HashMap<>());
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.getRow(ORDER_ID)).thenReturn(expired);
        when(reconcile.ensureRow(eq(ORDER_ID), isNull(), isNull(),
                eq(ReconcileStates.SOURCE_LEASE_LOST_EVIDENCE), eq(ReconcileStates.MANUAL)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(expired, false, false));
        when(reconcile.markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_LEASE_LOST_EVIDENCE), anyString())).thenReturn(true);

        job.reconcile();

        verify(reconcile).markManualFromOpen(eq(ORDER_ID),
                eq(ReconcileStates.SOURCE_LEASE_LOST_EVIDENCE), anyString());
    }

    @Test
    void leaseExpired_redisReadFails_skipsWithoutStateChange() {
        // 通过通道二直接进入租约矩阵（通道一会先读 tx，读失败在更早处返回）
        SeckillReconcileLog expired = row(ReconcileStates.CANCELLING)
                .setClaimTime(LocalDateTime.now().minusMinutes(10));
        when(reconcile.listExpiredCancelling(anyInt(), anyInt()))
                .thenReturn(Collections.singletonList(expired));
        when(hashOps.entries(TX_KEY)).thenThrow(new RuntimeException("redis down"));

        job.reconcile();

        verify(reconcile, never()).markCancelledFromOpen(any(), anyString());
        verify(reconcile, never()).markManualFromOpen(any(), anyString(), anyString());
    }

    // ==================== 通道二 ====================

    // ==================== Fix 2：LANDED 条件更新结果必须检查 ====================

    @Test
    void channelOne_dbOrderCasFalse_rereadLanded_zrem() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        when(reconcile.getRow(ORDER_ID))
                .thenReturn(row(ReconcileStates.PENDING), row(ReconcileStates.LANDED));
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET))
                .thenReturn(false);

        job.reconcile();

        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
        verify(reconcile, never()).recordConflict(any(), anyString());
    }

    @Test
    void channelOne_dbOrderCasFalse_rereadCancelled_conflictNoZrem() {
        zsetContainsOrder();
        when(hashOps.entries(TX_KEY)).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        when(reconcile.getRow(ORDER_ID))
                .thenReturn(row(ReconcileStates.PENDING), row(ReconcileStates.CANCELLED));
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_ZSET))
                .thenReturn(false);
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(true);

        job.reconcile();

        verify(reconcile).recordConflict(eq(ORDER_ID), anyString());
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void channelTwo_dbOrderCasFalse_rereadLanded_zrem() throws InterruptedException {
        when(reconcile.listPendingDue(anyInt()))
                .thenReturn(Collections.singletonList(row(ReconcileStates.PENDING)));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        stubLockAcquired();
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE))
                .thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.LANDED));

        job.reconcile();

        verify(zSetOps).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void channelTwo_dbOrderCasFalse_rereadManual_conflictNoZrem() throws InterruptedException {
        when(reconcile.listPendingDue(anyInt()))
                .thenReturn(Collections.singletonList(row(ReconcileStates.PENDING)));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        stubLockAcquired();
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE))
                .thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.MANUAL));
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(true);

        job.reconcile();

        verify(reconcile).recordConflict(eq(ORDER_ID), anyString());
        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void channelTwo_dbOrderCasFalse_rereadThrows_retryNoZrem() throws InterruptedException {
        when(reconcile.listPendingDue(anyInt()))
                .thenReturn(Collections.singletonList(row(ReconcileStates.PENDING)));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        stubLockAcquired();
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE))
                .thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenThrow(new RuntimeException("db down"));

        job.reconcile();

        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    @Test
    void channelTwo_dbOrderCasFalse_conflictWriteNotPersisted_retryNoZrem() throws InterruptedException {
        when(reconcile.listPendingDue(anyInt()))
                .thenReturn(Collections.singletonList(row(ReconcileStates.PENDING)));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(dbOrder());
        stubLockAcquired();
        when(reconcile.markLandedFromOpen(ORDER_ID, ReconcileStates.SOURCE_JOB_TABLE))
                .thenReturn(false);
        when(reconcile.getRow(ORDER_ID)).thenReturn(row(ReconcileStates.CANCELLED));
        when(reconcile.recordConflict(eq(ORDER_ID), anyString())).thenReturn(false);

        job.reconcile();

        verify(zSetOps, never()).remove(ZSET_KEY, ORDER_ID_STR);
    }

    private VoucherOrder dbOrder() {
        return new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID);
    }

    @Test
    void channelTwo_pendingDue_isCompensated() throws InterruptedException {
        when(reconcile.listPendingDue(anyInt()))
                .thenReturn(Collections.singletonList(row(ReconcileStates.PENDING)));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        stubLockAcquired();
        when(compensation.compensate(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_JOB_TABLE))
                .thenReturn(new SeckillCompensationService.Outcome(
                        SeckillCompensationService.Status.MANUAL, "rc=4"));

        job.reconcile();

        verify(compensation).compensate(ORDER_ID, USER_ID, VOUCHER_ID, ReconcileStates.SOURCE_JOB_TABLE);
    }

    @Test
    void channelTwo_expiredCancelling_txCancelled_finalizes() {
        SeckillReconcileLog expired = row(ReconcileStates.CANCELLING)
                .setClaimTime(LocalDateTime.now().minusMinutes(10));
        when(reconcile.listExpiredCancelling(anyInt(), anyInt()))
                .thenReturn(Collections.singletonList(expired));
        when(hashOps.entries(TX_KEY)).thenReturn(tx("CANCELLED"));
        when(orderMapper.selectById(ORDER_ID)).thenReturn(null);
        when(reconcile.markCancelledFromOpen(ORDER_ID, "LEASE_CHECK")).thenReturn(true);

        job.reconcile();

        verify(reconcile).markCancelledFromOpen(ORDER_ID, "LEASE_CHECK");
    }
}
