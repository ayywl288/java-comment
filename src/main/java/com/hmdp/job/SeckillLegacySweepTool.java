package com.hmdp.job;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 历史数据清扫工具（seckill-repair-plan §9）。
 * <p>
 * <b>不会自动执行</b>，也不是 Spring 定时任务。部署切换时，在停止旧组件、启动新组件之前，
 * 由运维人员显式调用 {@link #sweep()}（例如通过受控的测试/运维入口），并保存审计报告。
 * <p>
 * 处置规则（严格收紧）：
 * <ul>
 *   <li>DB 有订单 → 回填 LANDED + ZREM（已证实事实，安全）；</li>
 *   <li>历史未完成记录（tx=SUCCESS 且 DB 无单、无新协议认领历史）→ 一律导入 MANUAL，
 *       <b>不做任何自动库存修正</b>，即使表面满足 SUCCESS+SISMEMBER=1 指纹；</li>
 *   <li>Hash 缺失 + DB 无单 → MANUAL(JOB_HASH_LOST)，保留索引；</li>
 *   <li>CANCELLING（新协议认领凭证）→ 不在此工具处理，交对账 Job 按租约矩阵继续；</li>
 *   <li>矛盾样本（LANDED 无单、终态与 DB 矛盾等）→ MANUAL/冲突记账，保留证据。</li>
 * </ul>
 * 本工具绝不调用补偿 Lua：无法证明“源自新协议且未发生歧义”的历史记录不得自动加库存。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillLegacySweepTool {

    private static final int SAMPLE_LIMIT = 1000;
    private static final String TX_SCAN_PATTERN = RedisConstants.SECKILL_TX_KEY + "*";

    private final StringRedisTemplate stringRedisTemplate;
    private final VoucherOrderMapper voucherOrderMapper;
    private final ISeckillReconcileService reconcileService;

    /**
     * 执行一次清扫审计。调用方负责：停旧启新窗口、结果留档、MANUAL 人工处置。
     */
    public SweepReport sweep() {
        SweepReport report = new SweepReport();

        Set<String> orderIds = new LinkedHashSet<>();
        try {
            Set<String> zsetIds = stringRedisTemplate.opsForZSet()
                    .range(RedisConstants.SECKILL_TX_ZSET_KEY, 0, -1);
            if (zsetIds != null) {
                orderIds.addAll(zsetIds);
                report.fromZset = zsetIds.size();
            }
        } catch (RuntimeException e) {
            report.errors++;
            log.error("清扫工具：读取 ZSET 失败", e);
        }

        Set<String> txKeys = scanTxKeys();
        if (txKeys != null) {
            report.fromScan = txKeys.size();
            for (String key : txKeys) {
                String suffix = key.substring(RedisConstants.SECKILL_TX_KEY.length());
                if (isDigits(suffix)) {
                    orderIds.add(suffix);
                }
            }
        }

        report.total = orderIds.size();
        log.warn("清扫工具开始：ZSET={}, SCAN={}, 去重任务={}", report.fromZset,
                report.fromScan, report.total);

        for (String orderIdStr : orderIds) {
            try {
                sweepOne(orderIdStr, report);
            } catch (Exception e) {
                report.errors++;
                report.addSample(report.errorSamples, orderIdStr);
                log.error("清扫工具：单条异常，保留全部证据交人工, orderId={}", orderIdStr, e);
            }
        }

        log.warn("清扫工具完成：{}", report);
        return report;
    }

    private void sweepOne(String orderIdStr, SweepReport report) {
        Long orderId;
        try {
            orderId = Long.parseLong(orderIdStr);
        } catch (NumberFormatException e) {
            report.errors++;
            report.addSample(report.errorSamples, orderIdStr);
            log.error("清扫工具：非数字 orderId，跳过, member={}", orderIdStr);
            return;
        }

        Map<Object, Object> tx;
        try {
            tx = stringRedisTemplate.opsForHash()
                    .entries(RedisConstants.SECKILL_TX_KEY + orderId);
        } catch (RuntimeException e) {
            report.errors++;
            report.addSample(report.errorSamples, orderIdStr);
            log.error("清扫工具：读取 tx 失败，保留证据, orderId={}", orderId, e);
            return;
        }

        VoucherOrder dbOrder;
        SeckillReconcileLog row;
        try {
            dbOrder = voucherOrderMapper.selectById(orderId);
            row = reconcileService.getRow(orderId);
        } catch (RuntimeException e) {
            report.errors++;
            report.addSample(report.errorSamples, orderIdStr);
            log.error("清扫工具：读取 DB/登记表失败，保留证据, orderId={}", orderId, e);
            return;
        }

        // 新协议认领中的任务：交对账 Job 的租约矩阵，不在此工具动手
        if (row != null && ReconcileStates.CANCELLING.equals(row.getState())) {
            report.newProtocolClaimed++;
            return;
        }

        if (dbOrder != null) {
            if (row != null && ReconcileStates.isTerminal(row.getState())
                    && !ReconcileStates.LANDED.equals(row.getState())) {
                recordConflict(orderId, row.getState(), report);
                return;
            }
            boolean ok = backfillLanded(orderId, tx, dbOrder, row);
            if (!ok) {
                report.errors++;
                report.addSample(report.errorSamples, orderIdStr);
                return;
            }
            zrem(orderIdStr, report);
            report.dbOrders++;
            return;
        }

        // DB 无订单
        if (row != null) {
            if (ReconcileStates.MANUAL.equals(row.getState())) {
                report.alreadyManual++;
                return;
            }
            if (ReconcileStates.CANCELLED.equals(row.getState())) {
                zrem(orderIdStr, report);
                report.alreadyCancelled++;
                return;
            }
            if (ReconcileStates.NOOP.equals(row.getState())) {
                zrem(orderIdStr, report);
                report.noop++;
                return;
            }
            if (ReconcileStates.LANDED.equals(row.getState())) {
                recordConflict(orderId, "LANDED_BUT_DB_ORDER_MISSING", report);
                return;
            }
        }

        String status = field(tx, "status");
        if (tx.isEmpty()) {
            importManual(orderId, null, null, ReconcileStates.SOURCE_JOB_HASH_LOST,
                    "HASH_LOST", report);
            return;
        }

        Long userId = parseLong(field(tx, "userId"));
        Long voucherId = parseLong(field(tx, "voucherId"));
        if ("SUCCESS".equals(status)) {
            // 历史未完成记录：即使表面指纹一致也不得自动补偿
            importManual(orderId, userId, voucherId, "LEGACY_SUCC_NOT_COMPENSATED",
                    "HISTORICAL_SUCCESS_WITHOUT_DB_ORDER", report);
            return;
        }
        if ("CANCELLED".equals(status)) {
            boolean ok = ensureCancelled(orderId, userId, voucherId);
            if (ok) {
                zrem(orderIdStr, report);
                report.alreadyCancelled++;
            } else {
                report.errors++;
            }
            return;
        }
        importManual(orderId, userId, voucherId, ReconcileStates.SOURCE_JOB_HASH_UNKNOWN,
                "UNEXPECTED_TX_STATUS=" + status, report);
    }

    // ==================== 写入辅助 ====================

    private boolean backfillLanded(Long orderId, Map<Object, Object> tx,
                                   VoucherOrder dbOrder, SeckillReconcileLog row) {
        Long userId = row != null && row.getUserId() != null
                ? row.getUserId() : parseLong(field(tx, "userId"));
        Long voucherId = row != null && row.getVoucherId() != null
                ? row.getVoucherId() : parseLong(field(tx, "voucherId"));
        if (userId == null) {
            userId = dbOrder.getUserId();
        }
        if (voucherId == null) {
            voucherId = dbOrder.getVoucherId();
        }
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, ReconcileStates.SOURCE_JOB_SCAN,
                    ReconcileStates.LANDED);
            if (ensured.isIdentityConflict()) {
                return false;
            }
            if (ReconcileStates.isOpen(ensured.getRow().getState())) {
                reconcileService.markLandedFromOpen(orderId, ReconcileStates.SOURCE_JOB_SCAN);
            }
            return true;
        } catch (RuntimeException e) {
            log.error("清扫工具：回填 LANDED 失败, orderId={}", orderId, e);
            return false;
        }
    }

    private boolean ensureCancelled(Long orderId, Long userId, Long voucherId) {
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, ReconcileStates.SOURCE_JOB_SCAN,
                    ReconcileStates.CANCELLED);
            if (ensured.isIdentityConflict()) {
                return false;
            }
            if (ReconcileStates.isOpen(ensured.getRow().getState())) {
                return reconcileService.markCancelledFromOpen(orderId,
                        ReconcileStates.SOURCE_JOB_SCAN);
            }
            return true;
        } catch (RuntimeException e) {
            log.error("清扫工具：补写 CANCELLED 失败, orderId={}", orderId, e);
            return false;
        }
    }

    private void importManual(Long orderId, Long userId, Long voucherId,
                              String source, String note, SweepReport report) {
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, source, ReconcileStates.MANUAL);
            if (ensured.isIdentityConflict()) {
                report.conflicts++;
                report.addSample(report.conflictSamples, orderId.toString());
                return;
            }
            SeckillReconcileLog row = ensured.getRow();
            if (ReconcileStates.isOpen(row.getState())) {
                if (!reconcileService.markManualFromOpen(orderId, source, note)) {
                    row = reconcileService.getRow(orderId);
                }
            }
            if (row != null && ReconcileStates.MANUAL.equals(row.getState())) {
                report.manualImported++;
                report.addSample(report.manualSamples, orderId.toString());
                log.error("清扫工具：历史未完成记录导入 MANUAL（不自动补偿）, orderId={}, source={}, note={}",
                        orderId, source, note);
                return;
            }
            if (row != null && ReconcileStates.isTerminal(row.getState())) {
                recordConflict(orderId, "MANUAL_IMPORT_BLOCKED_BY_" + row.getState(), report);
                return;
            }
            report.errors++;
            report.addSample(report.errorSamples, orderId.toString());
        } catch (RuntimeException e) {
            report.errors++;
            report.addSample(report.errorSamples, orderId.toString());
            log.error("清扫工具：导入 MANUAL 失败, orderId={}", orderId, e);
        }
    }

    private void recordConflict(Long orderId, String note, SweepReport report) {
        try {
            reconcileService.recordConflict(orderId, "LEGACY_SWEEP: " + note);
            report.conflicts++;
            report.addSample(report.conflictSamples, orderId.toString());
            log.error("清扫工具：矛盾样本保留证据交人工, orderId={}, note={}", orderId, note);
        } catch (RuntimeException e) {
            report.errors++;
            report.addSample(report.errorSamples, orderId.toString());
            log.error("清扫工具：冲突记账失败, orderId={}", orderId, e);
        }
    }

    private void zrem(String orderIdStr, SweepReport report) {
        try {
            stringRedisTemplate.opsForZSet()
                    .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr);
        } catch (RuntimeException e) {
            report.errors++;
            log.warn("清扫工具：清理 ZSET 失败（幂等，可重跑）, orderId={}", orderIdStr, e);
        }
    }

    private Set<String> scanTxKeys() {
        try {
            return stringRedisTemplate.execute((RedisCallback<Set<String>>) connection -> {
                Set<String> keys = new LinkedHashSet<>();
                try (Cursor<byte[]> cursor = connection.scan(
                        ScanOptions.scanOptions()
                                .match(TX_SCAN_PATTERN)
                                .count(RedisConstants.SECKILL_RECONCILE_SCAN_COUNT)
                                .build())) {
                    while (cursor.hasNext()) {
                        keys.add(new String(cursor.next(), StandardCharsets.UTF_8));
                    }
                }
                return keys;
            });
        } catch (RuntimeException e) {
            log.error("清扫工具：SCAN tx 键失败", e);
            return null;
        }
    }

    private static String field(Map<Object, Object> map, String name) {
        if (map == null) {
            return null;
        }
        Object value = map.get(name);
        return value == null ? null : value.toString();
    }

    private static Long parseLong(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static boolean isDigits(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    /** 清扫审计报告；调用方应持久留档（日志/文件/工单）。 */
    public static final class SweepReport {
        public int fromZset;
        public int fromScan;
        public int total;
        public int dbOrders;
        public int alreadyCancelled;
        public int noop;
        public int manualImported;
        public int alreadyManual;
        public int newProtocolClaimed;
        public int conflicts;
        public int errors;

        public final List<String> manualSamples = new ArrayList<>();
        public final List<String> conflictSamples = new ArrayList<>();
        public final List<String> errorSamples = new ArrayList<>();

        void addSample(List<String> samples, String orderId) {
            if (samples.size() < SAMPLE_LIMIT) {
                samples.add(orderId);
            }
        }

        @Override
        public String toString() {
            return "SweepReport{"
                    + "fromZset=" + fromZset
                    + ", fromScan=" + fromScan
                    + ", total=" + total
                    + ", dbOrders=" + dbOrders
                    + ", alreadyCancelled=" + alreadyCancelled
                    + ", noop=" + noop
                    + ", manualImported=" + manualImported
                    + ", alreadyManual=" + alreadyManual
                    + ", newProtocolClaimed=" + newProtocolClaimed
                    + ", conflicts=" + conflicts
                    + ", errors=" + errors
                    + ", manualSamples=" + manualSamples
                    + ", conflictSamples=" + conflictSamples
                    + ", errorSamples=" + errorSamples
                    + '}';
        }
    }
}
