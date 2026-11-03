package com.hmdp.job;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import com.hmdp.utils.RedisConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 历史数据清扫工具测试（seckill-repair-plan §9）。
 * 关键断言：历史 SUCCESS + DB 无单 → MANUAL，绝不调用任何补偿；DB 有单 → LANDED + ZREM。
 */
class SeckillLegacySweepToolTest {

    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;
    private static final String ZSET_KEY = RedisConstants.SECKILL_TX_ZSET_KEY;

    private StringRedisTemplate redis;
    private VoucherOrderMapper orderMapper;
    private ISeckillReconcileService reconcile;
    @SuppressWarnings("unchecked")
    private final ZSetOperations<String, String> zSetOps = mock(ZSetOperations.class);
    @SuppressWarnings("unchecked")
    private final HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);

    private SeckillLegacySweepTool tool;

    @BeforeEach
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        orderMapper = mock(VoucherOrderMapper.class);
        reconcile = mock(ISeckillReconcileService.class);
        when(redis.opsForZSet()).thenReturn(zSetOps);
        when(redis.opsForHash()).thenReturn(hashOps);
        tool = new SeckillLegacySweepTool(redis, orderMapper, reconcile);
    }

    private Map<Object, Object> tx(String status) {
        Map<Object, Object> map = new HashMap<>();
        map.put("userId", String.valueOf(USER_ID));
        map.put("voucherId", String.valueOf(VOUCHER_ID));
        map.put("status", status);
        return map;
    }

    private SeckillReconcileLog row(String state, Long orderId) {
        return new SeckillReconcileLog()
                .setOrderId(orderId)
                .setUserId(USER_ID)
                .setVoucherId(VOUCHER_ID)
                .setState(state)
                .setAttemptCount(0)
                .setConflictCount(0);
    }

    @Test
    void historicalSuccessWithoutDbOrder_importsManual_neverCompensates() {
        when(zSetOps.range(ZSET_KEY, 0, -1))
                .thenReturn(new LinkedHashSet<>(Arrays.asList("30")));
        when(hashOps.entries("seckill:tx:30")).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(30L)).thenReturn(null);
        when(reconcile.getRow(30L)).thenReturn(null);
        when(reconcile.ensureRow(eq(30L), eq(USER_ID), eq(VOUCHER_ID),
                eq("LEGACY_SUCC_NOT_COMPENSATED"), eq(ReconcileStates.MANUAL)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.MANUAL, 30L), false, true));

        SeckillLegacySweepTool.SweepReport report = tool.sweep();

        assertEquals(1, report.manualImported);
        assertEquals(0, report.dbOrders);
        assertEquals(0, report.errors);
        // 历史未完成记录不得自动清理索引或自动补偿（无 Lua 调用入口，索引保留）
        verify(zSetOps, never()).remove(ZSET_KEY, "30");
    }

    @Test
    void dbOrderExists_backfillsLanded_andRemovesIndex() {
        when(zSetOps.range(ZSET_KEY, 0, -1))
                .thenReturn(new LinkedHashSet<>(Arrays.asList("31")));
        when(hashOps.entries("seckill:tx:31")).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(31L))
                .thenReturn(new VoucherOrder().setId(31L).setUserId(USER_ID).setVoucherId(VOUCHER_ID));
        when(reconcile.getRow(31L)).thenReturn(row(ReconcileStates.PENDING, 31L));
        when(reconcile.ensureRow(eq(31L), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_JOB_SCAN), eq(ReconcileStates.LANDED)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        row(ReconcileStates.PENDING, 31L), false, false));
        when(reconcile.markLandedFromOpen(31L, ReconcileStates.SOURCE_JOB_SCAN)).thenReturn(true);

        SeckillLegacySweepTool.SweepReport report = tool.sweep();

        assertEquals(1, report.dbOrders);
        assertEquals(0, report.manualImported);
        verify(zSetOps).remove(ZSET_KEY, "31");
    }

    @Test
    void manualRow_isReportedAndNotTouched() {
        when(zSetOps.range(ZSET_KEY, 0, -1))
                .thenReturn(new LinkedHashSet<>(Arrays.asList("32")));
        when(hashOps.entries("seckill:tx:32")).thenReturn(tx("SUCCESS"));
        when(orderMapper.selectById(32L)).thenReturn(null);
        when(reconcile.getRow(32L)).thenReturn(row(ReconcileStates.MANUAL, 32L));

        SeckillLegacySweepTool.SweepReport report = tool.sweep();

        assertEquals(1, report.alreadyManual);
        verify(reconcile, never()).ensureRow(any(), any(), any(), anyString(), anyString());
        verify(reconcile, never()).recordConflict(any(), anyString());
    }
}
