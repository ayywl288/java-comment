package com.hmdp.job;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.service.impl.SeckillCompensationService;
import com.hmdp.utils.ReconcileStates;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 秒杀对账任务（三通道，seckill-repair-plan §5.3）。
 * <p>
 * 通道一：ZSET 时间索引扫描（>5 分钟），批量发现待对账任务；
 * 通道二：登记表扫描（PENDING 到期 + CANCELLING 租约过期），独立于 Redis 的持久发现入口；
 * 通道三：{@code SCAN seckill:tx:*} 低频巡检，发现“Hash 在而索引缺”的孤儿。
 * <p>
 * 硬性规则：
 * <ul>
 *   <li>不再“超过 TTL 就无条件删索引”；任何 ZREM 都以 DB/登记事实为依据；</li>
 *   <li>Hash 缺失 + DB 无单 → 禁止 ZREM，条件转 MANUAL(JOB_HASH_LOST)；</li>
 *   <li>MANUAL 不自动解封；终态不被覆盖；</li>
 *   <li>CANCELLING 租约过期按五态矩阵处置（读失败 ≠ 任务新事实，本轮跳过）；</li>
 *   <li>补偿统一走 {@link SeckillCompensationService}（v2 Lua 契约）。</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillReconciliationJob {

    private static final String LOCK_KEY_PREFIX = "lock:order:";
    private static final String TX_SCAN_PATTERN = RedisConstants.SECKILL_TX_KEY + "*";

    /**
     * 条件写 ORDERED 提示：仅当 Hash 存在且类型为 hash 时写入。
     * 目的：避免 EXISTS 与 HSET 之间 Hash 过期后凭空创建一个无 TTL 的孤儿 Hash。
     */
    private static final DefaultRedisScript<Long> ORDERED_HINT_SCRIPT =
            new DefaultRedisScript<>(
                    "if redis.call('EXISTS', KEYS[1]) == 1 "
                            + "and redis.call('TYPE', KEYS[1])['ok'] == 'hash' then "
                            + "redis.call('HSET', KEYS[1], 'status', 'ORDERED'); return 1 "
                            + "end return 0",
                    Long.class);

    private final StringRedisTemplate stringRedisTemplate;
    private final VoucherOrderMapper voucherOrderMapper;
    private final RedissonClient redissonClient;
    private final ISeckillReconcileService reconcileService;
    private final SeckillCompensationService compensationService;

    /** 低频通道三的轮次计数（每 N 轮执行一次；重启后重新计数，仅影响巡检频率）。 */
    private int scanRoundCounter = 0;

    @Scheduled(cron = "0 */10 * * * ?")
    public void reconcile() {
        long startedAt = System.currentTimeMillis();
        RoundStats stats = new RoundStats();

        log.info("========== 秒杀对账任务开始 ==========");

        runChannelOne(stats);
        runChannelTwo(stats);

        boolean runScan = scanRoundCounter % RedisConstants.SECKILL_RECONCILE_SCAN_EVERY_N_ROUNDS == 0;
        scanRoundCounter++;
        if (runScan) {
            runChannelThree(stats);
        } else {
            log.debug("通道三本轮跳过（低频巡检，每 {} 轮执行一次）",
                    RedisConstants.SECKILL_RECONCILE_SCAN_EVERY_N_ROUNDS);
        }

        long cost = System.currentTimeMillis() - startedAt;
        log.info("========== 秒杀对账任务完成：耗时={}ms, {} ==========", cost, stats);
        if (stats.manual > 0 || stats.conflicts > 0) {
            log.error("对账任务产生人工待办/冲突：MANUAL={}, CONFLICT={}，请 SQL 查询 seckill_reconcile_log",
                    stats.manual, stats.conflicts);
        }
    }

    // ==================== 通道一：ZSET ====================

    private void runChannelOne(RoundStats stats) {
        long now = System.currentTimeMillis() / 1000;
        long cutoff = now - RedisConstants.RECONCILIATION_WINDOW_SECONDS;

        Set<String> orderIds;
        try {
            orderIds = stringRedisTemplate.opsForZSet()
                    .rangeByScore(RedisConstants.SECKILL_TX_ZSET_KEY, 0, cutoff);
        } catch (RuntimeException e) {
            stats.redisErrors++;
            log.error("通道一：读取 ZSET 失败，本轮跳过", e);
            return;
        }

        if (orderIds == null || orderIds.isEmpty()) {
            log.info("通道一：无待对账条目（cutoff={}）", cutoff);
            return;
        }

        log.info("通道一：拉取到 {} 条待对账条目（score < {}）", orderIds.size(), cutoff);
        stats.zsetEntries += orderIds.size();
        for (String orderIdStr : orderIds) {
            try {
                processZsetEntry(orderIdStr, stats);
            } catch (Exception e) {
                stats.unexpectedErrors++;
                log.error("通道一：单条处理异常，保留索引待下轮, orderId={}", orderIdStr, e);
            }
        }
    }

    private void processZsetEntry(String orderIdStr, RoundStats stats) {
        Long orderId = parseOrderId(orderIdStr);
        if (orderId == null) {
            stats.invalidEntries++;
            log.error("通道一：ZSET member 非数字，保留待人工, member={}", orderIdStr);
            return;
        }

        Map<Object, Object> tx = readTx(orderId, stats);
        if (tx == null) {
            return; // Redis 读失败：本轮跳过，不改变任何状态
        }
        DbValue<VoucherOrder> dbOrder = selectOrder(orderId, stats);
        if (!dbOrder.ok) {
            return; // DB 读失败：本轮跳过
        }
        DbValue<SeckillReconcileLog> row = getRow(orderId, stats);
        if (!row.ok) {
            return;
        }

        processEntry(orderId, orderIdStr, tx, dbOrder.value, row.value, stats,
                ReconcileStates.SOURCE_JOB_ZSET, true);
    }

    /**
     * 通道一/三共用处置入口。
     *
     * @param indexed 是否存在于 ZSET（决定清理语义；通道三孤儿无需 ZREM）
     */
    private void processEntry(Long orderId, String orderIdStr, Map<Object, Object> tx,
                              VoucherOrder dbOrder, SeckillReconcileLog row,
                              RoundStats stats, String source, boolean indexed) {
        // 1) DB 订单事实优先
        if (dbOrder != null) {
            handleDbOrderExists(orderId, orderIdStr, tx, row, dbOrder, stats, source, indexed);
            return;
        }

        // 2) 无登记行
        if (row == null) {
            if (tx.isEmpty()) {
                handleHashLostWithoutRow(orderId, stats);
                return;
            }
            handleTxWithoutRow(orderId, orderIdStr, tx, stats, source, indexed);
            return;
        }

        // 3) 已有登记行按状态分流
        String state = row.getState();
        if (ReconcileStates.LANDED.equals(state)) {
            // LANDED 但 DB 无单：矛盾证据，保留登记行与索引，交人工
            recordConflict(orderId, "LANDED_BUT_DB_ORDER_MISSING", stats);
            return;
        }
        if (ReconcileStates.CANCELLED.equals(state)) {
            zrem(orderIdStr, stats);
            return;
        }
        if (ReconcileStates.NOOP.equals(state)) {
            zrem(orderIdStr, stats);
            return;
        }
        if (ReconcileStates.MANUAL.equals(state)) {
            stats.manualObserved++;
            return;
        }
        if (ReconcileStates.CANCELLING.equals(state)) {
            handleLease(row, orderId, orderIdStr, stats, indexed);
            return;
        }
        if (ReconcileStates.PENDING.equals(state)) {
            processPending(row, orderId, orderIdStr, stats, source, indexed);
            return;
        }

        log.error("通道一/三：登记行未知状态，保留证据, orderId={}, state={}", orderId, state);
        stats.conflicts++;
    }

    /** DB 有单：回填/确认 LANDED，尽力写 ORDERED 提示并清理索引。 */
    private void handleDbOrderExists(Long orderId, String orderIdStr, Map<Object, Object> tx,
                                     SeckillReconcileLog row, VoucherOrder dbOrder,
                                     RoundStats stats, String source, boolean indexed) {
        String txStatus = field(tx, "status");

        if (row != null && ReconcileStates.isTerminal(row.getState())
                && !ReconcileStates.LANDED.equals(row.getState())) {
            // 终态（CANCELLED/MANUAL/NOOP）与 DB 订单事实矛盾：保留终态，只记账，不删证据
            recordConflict(orderId,
                    "DB_ORDER_EXISTS_BUT_ROW_STATE=" + row.getState(), stats);
            return;
        }

        Long userId = resolveUserId(row, tx, dbOrder);
        Long voucherId = resolveVoucherId(row, tx, dbOrder);
        boolean wasCancelling = row != null
                && ReconcileStates.CANCELLING.equals(row.getState());

        // tx=CANCELLED 但 DB 有单：矛盾证据，不删索引，保留证据交人工
        if ("CANCELLED".equals(txStatus)) {
            try {
                ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                        orderId, userId, voucherId, source, ReconcileStates.LANDED);
                if (ensured.isIdentityConflict()) {
                    stats.conflicts++;
                    return;
                }
            } catch (RuntimeException e) {
                stats.dbErrors++;
                log.error("tx=CANCELLED 且 DB 有单，回填 LANDED 失败, orderId={}", orderId, e);
            }
            recordConflict(orderId, "TX_CANCELLED_BUT_DB_ORDER_EXISTS", stats);
            return;
        }

        try {
            if (row == null) {
                ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                        orderId, userId, voucherId, source, ReconcileStates.LANDED);
                if (ensured.isIdentityConflict()) {
                    stats.conflicts++;
                    return;
                }
            }
            // Fix 2：只有 CAS 成功或重读确认 LANDED 才允许继续清理索引
            if (!confirmLandedFromDb(orderId, source, stats)) {
                return;
            }
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("回填 LANDED 失败，保留索引待下轮, orderId={}", orderId, e);
            return;
        }

        // 门闩下 CANCELLING 与已提交订单不应共存；若出现，保留 LANDED 事实并标记冲突供人工核查
        if (wasCancelling) {
            recordConflict(orderId,
                    "DB_ORDER_EXISTS_WHILE_ROW_CANCELLING（门闩异常/历史数据）", stats);
        }

        // 只在 tx 仍处于 SUCCESS/ORDERED 时写提示；绝不覆盖 CANCELLED 等事实
        bestEffortOrderedHint(orderId, txStatus, !tx.isEmpty());
        if (indexed) {
            zrem(orderIdStr, stats);
        }
        stats.dbOrders++;
    }

    /**
     * Fix 2：DB 订单事实存在时确认 LANDED。
     * 只有 CAS 成功或重读确认 LANDED 才返回 true；终态非 LANDED 记录冲突并返回 false，
     * 调用方必须保留 ZSET 索引。重读/记账失败同样返回 false（可重试）。
     */
    private boolean confirmLandedFromDb(Long orderId, String source, RoundStats stats) {
        boolean landed;
        try {
            landed = reconcileService.markLandedFromOpen(orderId, source);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("DB 订单存在但 LANDED 条件更新异常，保留索引待下轮, orderId={}", orderId, e);
            return false;
        }
        if (landed) {
            return true;
        }

        SeckillReconcileLog current;
        try {
            current = reconcileService.getRow(orderId);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("LANDED 条件更新未获胜且重读失败，保留索引, orderId={}", orderId, e);
            return false;
        }
        if (current != null && ReconcileStates.LANDED.equals(current.getState())) {
            return true;
        }
        if (current != null && ReconcileStates.isOpen(current.getState())) {
            stats.retryLater++;
            log.warn("DB 订单存在但登记行仍为 {}，LANDED 条件更新未获胜，保留索引待下轮, orderId={}",
                    current.getState(), orderId);
            return false;
        }

        recordConflict(orderId, "DB_ORDER_EXISTS_BUT_ROW_STATE="
                + (current == null ? "MISSING" : current.getState()), stats);
        return false;
    }

    /** Hash 缺失 + DB 无单 + 无登记行：禁止 ZREM，条件转 MANUAL(JOB_HASH_LOST)。 */
    private void handleHashLostWithoutRow(Long orderId, RoundStats stats) {
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, null, null, ReconcileStates.SOURCE_JOB_HASH_LOST, ReconcileStates.MANUAL);
            if (ensured.isIdentityConflict()) {
                stats.conflicts++;
                return;
            }
            if (ReconcileStates.isOpen(ensured.getRow().getState())) {
                reconcileService.markManualFromOpen(orderId,
                        ReconcileStates.SOURCE_JOB_HASH_LOST, "HASH_AND_ROW_MISSING");
            }
            stats.manual++;
            log.error("Hash 与 DB 均无证据，登记 MANUAL 并保留 ZSET 索引, orderId={}", orderId);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("Hash 丢失登记 MANUAL 失败，保留索引待下轮, orderId={}", orderId, e);
        }
    }

    /** 有 tx Hash 但无登记行：按状态补登记后再分流。 */
    private void handleTxWithoutRow(Long orderId, String orderIdStr, Map<Object, Object> tx,
                                    RoundStats stats, String source, boolean indexed) {
        String status = field(tx, "status");
        Long userId = parseLong(field(tx, "userId"));
        Long voucherId = parseLong(field(tx, "voucherId"));

        if (userId == null || voucherId == null) {
            ensureManual(orderId, null, null, ReconcileStates.SOURCE_JOB_HASH_UNKNOWN,
                    "TX_IDENTITY_FIELDS_MISSING", stats);
            return;
        }

        if ("CANCELLED".equals(status)) {
            try {
                ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                        orderId, userId, voucherId, source, ReconcileStates.CANCELLED);
                if (ensured.isIdentityConflict()) {
                    stats.conflicts++;
                    return;
                }
                if (indexed) {
                    zrem(orderIdStr, stats);
                }
            } catch (RuntimeException e) {
                stats.dbErrors++;
                log.error("补写 CANCELLED 登记行失败, orderId={}", orderId, e);
            }
            return;
        }

        if ("SUCCESS".equals(status)) {
            ISeckillReconcileService.EnsureResult ensured;
            try {
                ensured = reconcileService.ensurePending(orderId, userId, voucherId, source);
            } catch (RuntimeException e) {
                stats.dbErrors++;
                log.error("补登记 PENDING 失败，保留索引待下轮, orderId={}", orderId, e);
                return;
            }
            if (ensured.isIdentityConflict()) {
                stats.conflicts++;
                return;
            }
            if (ReconcileStates.PENDING.equals(ensured.getRow().getState())) {
                processPending(ensured.getRow(), orderId, orderIdStr, stats, source, indexed);
            } else {
                // 并发下登记行已推进：按现值重新分流（不重复认领）
                processEntry(orderId, orderIdStr, tx, null, ensured.getRow(), stats, source, indexed);
            }
            return;
        }

        if ("ORDERED".equals(status)) {
            // ORDERED 提示但 DB 无单：矛盾
            ensureManual(orderId, userId, voucherId, ReconcileStates.SOURCE_CONFLICT,
                    "TX_ORDERED_BUT_DB_ORDER_MISSING", stats);
            return;
        }

        // status 缺失/未知
        ensureManual(orderId, userId, voucherId, ReconcileStates.SOURCE_JOB_HASH_UNKNOWN,
                "TX_STATUS_UNKNOWN=" + status, stats);
    }

    /** PENDING：持锁 → DB Double Check → 认领 → 统一补偿。 */
    private void processPending(SeckillReconcileLog row, Long orderId, String orderIdStr,
                                RoundStats stats, String source, boolean indexed) {
        Long userId = row.getUserId();
        Long voucherId = row.getVoucherId();

        if (userId == null || voucherId == null) {
            // 尝试从 tx 补齐（Hash 仍存在的情况下）
            Map<Object, Object> tx = readTx(orderId, stats);
            if (tx != null) {
                if (userId == null) {
                    userId = parseLong(field(tx, "userId"));
                }
                if (voucherId == null) {
                    voucherId = parseLong(field(tx, "voucherId"));
                }
            }
        }

        if (userId == null || voucherId == null) {
            ensureManual(orderId, userId, voucherId, ReconcileStates.SOURCE_PARAM_OR_IDENTITY,
                    "PENDING_ROW_MISSING_IDENTITY", stats);
            return;
        }

        RLock lock = redissonClient.getLock(LOCK_KEY_PREFIX + userId);
        boolean acquired = false;
        try {
            acquired = lock.tryLock(3, TimeUnit.SECONDS);
            if (!acquired) {
                stats.lockSkipped++;
                log.warn("对账获取用户锁失败，跳过本单下轮重试, orderId={}, userId={}", orderId, userId);
                return;
            }

            // Double Check：锁内再次确认 DB 是否已落库
            DbValue<VoucherOrder> doubleCheck = selectOrder(orderId, stats);
            if (!doubleCheck.ok) {
                return;
            }
            if (doubleCheck.value != null) {
                // Fix 2：CAS 未获胜/重读非 LANDED 时保留索引，不报告 LANDED
                if (!confirmLandedFromDb(orderId, source, stats)) {
                    return;
                }
                Map<Object, Object> hintTx = readTxQuietly(orderId);
                bestEffortOrderedHint(orderId, field(hintTx, "status"),
                        hintTx != null && !hintTx.isEmpty());
                if (indexed) {
                    zrem(orderIdStr, stats);
                }
                stats.dbOrders++;
                return;
            }

            SeckillCompensationService.Outcome outcome =
                    compensationService.compensate(orderId, userId, voucherId, source);
            applyOutcome(outcome, orderId, orderIdStr, stats, indexed);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("对账抢锁被中断, orderId={}", orderId);
        } catch (Exception e) {
            stats.unexpectedErrors++;
            log.error("对账补偿单条异常，登记行保留待下轮, orderId={}", orderId, e);
        } finally {
            if (acquired && lock.isHeldByCurrentThread()) {
                try {
                    lock.unlock();
                } catch (Exception e) {
                    log.warn("对账释放锁异常, orderId={}", orderId, e);
                }
            }
        }
    }

    private void applyOutcome(SeckillCompensationService.Outcome outcome, Long orderId,
                              String orderIdStr, RoundStats stats, boolean indexed) {
        switch (outcome.getStatus()) {
            case CANCELLED:
                stats.cancelled++;
                if (indexed) {
                    zrem(orderIdStr, stats);
                }
                break;
            case LANDED:
                stats.dbOrders++;
                if (indexed) {
                    zrem(orderIdStr, stats);
                }
                break;
            case MANUAL:
                stats.manual++;
                break;
            case CONFLICT:
                stats.conflicts++;
                break;
            case NOOP:
                if (indexed) {
                    zrem(orderIdStr, stats);
                }
                break;
            case RETRY_LATER:
            case IN_PROGRESS:
            default:
                stats.retryLater++;
                break;
        }
        log.info("对账补偿结果, orderId={}, outcome={}", orderId, outcome);
    }

    // ==================== CANCELLING 租约矩阵 ====================

    private void handleLease(SeckillReconcileLog row, Long orderId, String orderIdStr,
                             RoundStats stats, boolean indexed) {
        LocalDateTime leaseBefore = LocalDateTime.now()
                .minusSeconds(RedisConstants.SECKILL_RECONCILE_LEASE_SECONDS);
        if (row.getClaimTime() != null && row.getClaimTime().isAfter(leaseBefore)) {
            return; // 租约仍有效，让位
        }

        stats.leaseChecked++;
        Map<Object, Object> tx = readTx(orderId, stats);
        if (tx == null) {
            // Redis 读失败不是任务的新事实：本轮跳过，行保持 CANCELLING
            return;
        }

        String status = field(tx, "status");
        try {
            if ("CANCELLED".equals(status)) {
                if (reconcileService.markCancelledFromOpen(orderId, "LEASE_CHECK")) {
                    if (indexed) {
                        zrem(orderIdStr, stats);
                    }
                    stats.cancelled++;
                    log.info("租约过期：tx=CANCELLED，确认取消终态, orderId={}", orderId);
                } else {
                    SeckillReconcileLog current = reconcileService.getRow(orderId);
                    if (current != null && ReconcileStates.CANCELLED.equals(current.getState())) {
                        if (indexed) {
                            zrem(orderIdStr, stats);
                        }
                    } else if (current != null
                            && ReconcileStates.isTerminal(current.getState())) {
                        recordConflict(orderId,
                                "LEASE_TX_CANCELLED_BUT_ROW_STATE=" + current.getState(), stats);
                    }
                }
                return;
            }
            if ("SUCCESS".equals(status)) {
                markManual(orderId, ReconcileStates.SOURCE_LEASE_LOST_STATUS_SUCCESS,
                        "LEASE_EXPIRED_TX_SUCCESS（可能部分写入，禁止重放）", stats);
                return;
            }
            if ("ORDERED".equals(status)) {
                markManual(orderId, ReconcileStates.SOURCE_CONFLICT,
                        "LEASE_EXPIRED_TX_ORDERED", stats);
                return;
            }
            // 缺失/未知（含 Hash 已过期）
            markManual(orderId, ReconcileStates.SOURCE_LEASE_LOST_EVIDENCE,
                    "LEASE_EXPIRED_EVIDENCE_LOST status=" + status, stats);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("租约矩阵写入失败，保持 CANCELLING 待下轮, orderId={}", orderId, e);
        }
    }

    // ==================== 通道二：登记表 ====================

    private void runChannelTwo(RoundStats stats) {
        List<SeckillReconcileLog> pending;
        List<SeckillReconcileLog> expired;
        try {
            pending = reconcileService.listPendingDue(RedisConstants.SECKILL_RECONCILE_BATCH_SIZE);
            expired = reconcileService.listExpiredCancelling(
                    (int) RedisConstants.SECKILL_RECONCILE_LEASE_SECONDS,
                    RedisConstants.SECKILL_RECONCILE_BATCH_SIZE);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("通道二：读取登记表失败，本轮跳过", e);
            return;
        }

        if (pending != null) {
            if (pending.size() >= RedisConstants.SECKILL_RECONCILE_BATCH_SIZE) {
                log.warn("通道二：PENDING 达到单轮上限 {}，剩余任务下一轮继续", pending.size());
            }
            stats.tablePending += pending.size();
            for (SeckillReconcileLog row : pending) {
                try {
                    processPending(row, row.getOrderId(), row.getOrderId().toString(),
                            stats, ReconcileStates.SOURCE_JOB_TABLE, true);
                } catch (Exception e) {
                    stats.unexpectedErrors++;
                    log.error("通道二：PENDING 单条异常, orderId={}", row.getOrderId(), e);
                }
            }
        }

        if (expired != null) {
            if (expired.size() >= RedisConstants.SECKILL_RECONCILE_BATCH_SIZE) {
                log.warn("通道二：CANCELLING 达到单轮上限 {}，剩余任务下一轮继续", expired.size());
            }
            stats.tableCancelling += expired.size();
            for (SeckillReconcileLog row : expired) {
                try {
                    handleLease(row, row.getOrderId(), row.getOrderId().toString(), stats, true);
                } catch (Exception e) {
                    stats.unexpectedErrors++;
                    log.error("通道二：CANCELLING 单条异常, orderId={}", row.getOrderId(), e);
                }
            }
        }
    }

    // ==================== 通道三：SCAN 孤儿巡检 ====================

    private void runChannelThree(RoundStats stats) {
        Set<String> keys;
        try {
            keys = stringRedisTemplate.execute((RedisCallback<Set<String>>) connection -> {
                Set<String> collected = new LinkedHashSet<>();
                try (Cursor<byte[]> cursor = connection.scan(
                        ScanOptions.scanOptions()
                                .match(TX_SCAN_PATTERN)
                                .count(RedisConstants.SECKILL_RECONCILE_SCAN_COUNT)
                                .build())) {
                    while (cursor.hasNext()) {
                        collected.add(new String(cursor.next(), StandardCharsets.UTF_8));
                    }
                }
                return collected;
            });
        } catch (RuntimeException e) {
            stats.redisErrors++;
            log.error("通道三：SCAN 失败，本轮跳过", e);
            return;
        }

        if (keys == null || keys.isEmpty()) {
            log.info("通道三：无 tx 键");
            return;
        }

        for (String key : keys) {
            String orderIdStr = key.substring(RedisConstants.SECKILL_TX_KEY.length());
            Long orderId = parseOrderId(orderIdStr);
            if (orderId == null) {
                // seckill:tx:zset 等非订单键
                continue;
            }
            stats.orphansScanned++;
            try {
                if (stringRedisTemplate.opsForZSet()
                        .score(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr) != null) {
                    continue; // 已有索引，通道一负责
                }
                processOrphan(orderId, orderIdStr, stats);
            } catch (Exception e) {
                stats.unexpectedErrors++;
                log.error("通道三：孤儿单条异常, orderId={}", orderIdStr, e);
            }
        }
        log.info("通道三：SCAN 完成，键={}, 候选孤儿={}", keys.size(), stats.orphansScanned);
    }

    private void processOrphan(Long orderId, String orderIdStr, RoundStats stats) {
        Map<Object, Object> tx = readTx(orderId, stats);
        if (tx == null || tx.isEmpty()) {
            return;
        }

        // 复用通道一的 5 分钟窗口：只处置已过窗的孤儿，避免补偿在途预扣
        String createTime = field(tx, "createTime");
        Long createdSeconds = parseLong(createTime);
        if (createdSeconds == null) {
            log.warn("通道三：孤儿 tx 缺 createTime，不能证明已过窗，本轮跳过, orderId={}", orderId);
            return;
        }
        long cutoff = System.currentTimeMillis() / 1000
                - RedisConstants.RECONCILIATION_WINDOW_SECONDS;
        if (createdSeconds > cutoff) {
            return; // 在途窗口内，不处置
        }

        DbValue<VoucherOrder> dbOrder = selectOrder(orderId, stats);
        if (!dbOrder.ok) {
            return;
        }
        DbValue<SeckillReconcileLog> row = getRow(orderId, stats);
        if (!row.ok) {
            return;
        }

        processEntry(orderId, orderIdStr, tx, dbOrder.value, row.value, stats,
                ReconcileStates.SOURCE_JOB_SCAN, false);
    }

    // ==================== 工具与统计 ====================

    private Map<Object, Object> readTx(Long orderId, RoundStats stats) {
        try {
            return stringRedisTemplate.opsForHash()
                    .entries(RedisConstants.SECKILL_TX_KEY + orderId);
        } catch (RuntimeException e) {
            stats.redisErrors++;
            log.error("读取 tx Hash 失败，本轮跳过, orderId={}", orderId, e);
            return null;
        }
    }

    /** 尽力读取 tx（失败返回 null，不改变调用方的主流程结论）。 */
    private Map<Object, Object> readTxQuietly(Long orderId) {
        try {
            return stringRedisTemplate.opsForHash()
                    .entries(RedisConstants.SECKILL_TX_KEY + orderId);
        } catch (RuntimeException e) {
            log.warn("尽力读取 tx 失败（仅影响 ORDERED 提示）, orderId={}", orderId, e);
            return null;
        }
    }

    private DbValue<VoucherOrder> selectOrder(Long orderId, RoundStats stats) {
        try {
            return DbValue.ok(voucherOrderMapper.selectById(orderId));
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("查询 DB 订单失败，本轮跳过, orderId={}", orderId, e);
            return DbValue.fail();
        }
    }

    private DbValue<SeckillReconcileLog> getRow(Long orderId, RoundStats stats) {
        try {
            return DbValue.ok(reconcileService.getRow(orderId));
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("查询登记行失败，本轮跳过, orderId={}", orderId, e);
            return DbValue.fail();
        }
    }

    private void ensureManual(Long orderId, Long userId, Long voucherId,
                              String source, String note, RoundStats stats) {
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, source, ReconcileStates.MANUAL);
            if (ensured.isIdentityConflict()) {
                stats.conflicts++;
                return;
            }
            SeckillReconcileLog row = ensured.getRow();
            if (ReconcileStates.isOpen(row.getState())) {
                if (!reconcileService.markManualFromOpen(orderId, source, note)) {
                    row = reconcileService.getRow(orderId);
                }
            }
            if (row != null && ReconcileStates.MANUAL.equals(row.getState())) {
                stats.manual++;
                log.error("对账任务转 MANUAL, orderId={}, source={}, note={}",
                        orderId, source, note);
                return;
            }
            if (row != null && ReconcileStates.isTerminal(row.getState())) {
                // 终态不可覆盖：只记录矛盾
                recordConflict(orderId,
                        "MANUAL_REQUIRED_BUT_ROW_STATE=" + row.getState() + " note=" + note, stats);
                return;
            }
            log.warn("对账转 MANUAL 未获胜，保持未终结态待下轮, orderId={}, state={}",
                    orderId, row == null ? "MISSING" : row.getState());
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("对账转 MANUAL 失败，保留证据待下轮, orderId={}", orderId, e);
        }
    }

    private void markManual(Long orderId, String source, String note, RoundStats stats) {
        ensureManual(orderId, null, null, source, note, stats);
    }

    private void recordConflict(Long orderId, String note, RoundStats stats) {
        try {
            // 返回 false 表示登记行不存在/未更新，等同于记账未持久化
            if (!reconcileService.recordConflict(orderId, note)) {
                stats.dbErrors++;
                log.error("冲突记账未生效（登记行不存在），保留证据待下轮, orderId={}, note={}",
                        orderId, note);
                return;
            }
            stats.conflicts++;
            log.error("对账冲突，保留全部证据交人工, orderId={}, note={}", orderId, note);
        } catch (RuntimeException e) {
            stats.dbErrors++;
            log.error("冲突记账失败，保留证据待下轮, orderId={}", orderId, e);
        }
    }

    /**
     * 尽力写 ORDERED 提示。仅在 tx Hash 确认存在且状态为 SUCCESS/ORDERED 时执行；
     * 使用 Lua 条件写，避免“EXISTS 与 HSET 之间 Hash 过期”凭空创建一个无 TTL 的 Hash。
     */
    private void bestEffortOrderedHint(Long orderId, String currentStatus, boolean txExists) {
        if (!txExists) {
            return;
        }
        if (currentStatus != null
                && !"SUCCESS".equals(currentStatus)
                && !"ORDERED".equals(currentStatus)) {
            return; // 不覆盖 CANCELLED/未知状态
        }
        try {
            stringRedisTemplate.execute(ORDERED_HINT_SCRIPT,
                    Collections.singletonList(RedisConstants.SECKILL_TX_KEY + orderId));
        } catch (RuntimeException e) {
            log.warn("写 ORDERED 提示失败（不影响正确性）, orderId={}", orderId, e);
        }
    }

    private void zrem(String orderIdStr, RoundStats stats) {
        try {
            stringRedisTemplate.opsForZSet()
                    .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderIdStr);
        } catch (RuntimeException e) {
            stats.redisErrors++;
            log.warn("清理 ZSET 索引失败（幂等，下轮重试）, orderId={}", orderIdStr, e);
        }
    }

    private static Long parseOrderId(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return null;
            }
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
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

    private static String field(Map<Object, Object> map, String name) {
        if (map == null) {
            return null;
        }
        Object value = map.get(name);
        return value == null ? null : value.toString();
    }

    private static Long resolveUserId(SeckillReconcileLog row, Map<Object, Object> tx,
                                      VoucherOrder order) {
        if (row != null && row.getUserId() != null) {
            return row.getUserId();
        }
        Long fromTx = parseLong(field(tx, "userId"));
        return fromTx != null ? fromTx : order.getUserId();
    }

    private static Long resolveVoucherId(SeckillReconcileLog row, Map<Object, Object> tx,
                                         VoucherOrder order) {
        if (row != null && row.getVoucherId() != null) {
            return row.getVoucherId();
        }
        Long fromTx = parseLong(field(tx, "voucherId"));
        return fromTx != null ? fromTx : order.getVoucherId();
    }

    /** DB 读取结果：区分“查无记录”与“读取失败”，后者必须本轮跳过。 */
    private static final class DbValue<T> {
        private final T value;
        private final boolean ok;

        private DbValue(T value, boolean ok) {
            this.value = value;
            this.ok = ok;
        }

        static <T> DbValue<T> ok(T value) {
            return new DbValue<>(value, true);
        }

        static <T> DbValue<T> fail() {
            return new DbValue<>(null, false);
        }
    }

    /** 单轮统计（每个通道独立计数，不静默截断）。 */
    private static final class RoundStats {
        int zsetEntries;
        int tablePending;
        int tableCancelling;
        int orphansScanned;
        int dbOrders;
        int cancelled;
        int manual;
        int manualObserved;
        int conflicts;
        int retryLater;
        int lockSkipped;
        int leaseChecked;
        int redisErrors;
        int dbErrors;
        int invalidEntries;
        int unexpectedErrors;

        @Override
        public String toString() {
            return "zsetEntries=" + zsetEntries
                    + ", tablePending=" + tablePending
                    + ", tableCancelling=" + tableCancelling
                    + ", orphansScanned=" + orphansScanned
                    + ", dbOrders=" + dbOrders
                    + ", cancelled=" + cancelled
                    + ", manual=" + manual
                    + ", manualObserved=" + manualObserved
                    + ", conflicts=" + conflicts
                    + ", retryLater=" + retryLater
                    + ", lockSkipped=" + lockSkipped
                    + ", leaseChecked=" + leaseChecked
                    + ", redisErrors=" + redisErrors
                    + ", dbErrors=" + dbErrors
                    + ", invalidEntries=" + invalidEntries
                    + ", unexpectedErrors=" + unexpectedErrors;
        }
    }
}
