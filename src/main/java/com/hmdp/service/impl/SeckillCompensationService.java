package com.hmdp.service.impl;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;

import static com.hmdp.utils.RedisConstants.CANCELLED_STATUS_TTL;
import static com.hmdp.utils.RedisConstants.SECKILL_RECONCILE_RETRY_BACKOFF_SECONDS;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_UPPER_BOUND;
import static com.hmdp.utils.RedisConstants.SECKILL_TX_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_TX_ZSET_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_USERS_KEY;

/**
 * 秒杀补偿统一入口（Consumer 与对账 Job 共用，seckill-repair-plan §4.1 / §6.1）。
 * <p>
 * 调用前提：调用方已持有 {@code lock:order:{userId}}（Consumer 复用已持有的锁；
 * Job 在调用前获取）。锁只是优化，正确性由登记行认领（CANCELLING）与
 * Consumer 落库门闩（LANDED）在同一行上的条件更新串行化保证。
 * <p>
 * 时序：
 * <pre>
 * S1 登记先行   ensure-row（失败→不调 Lua、不 ZREM、返回可重投）
 * S2 认领       PENDING → CANCELLING（affected=1 才继续）
 * S3 Redis 补偿  seckill_compensate.lua（零写入校验 + rc 0..5）
 * S4 终态落地   条件写 CANCELLED / LANDED / MANUAL
 * S5 索引清理   rc=0 脚本内 ZREM；rc=1 显式幂等 ZREM
 * S6 由调用方决定 ACK/下一轮
 * </pre>
 * 返回非 0 码与调用歧义遵循“不确定即隔离”：绝不自动重放疑似部分写入的补偿。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SeckillCompensationService {

    private final StringRedisTemplate stringRedisTemplate;
    private final ISeckillReconcileService reconcileService;
    private final VoucherOrderMapper voucherOrderMapper;

    private static final DefaultRedisScript<Long> COMPENSATE_SCRIPT;

    static {
        COMPENSATE_SCRIPT = new DefaultRedisScript<>();
        COMPENSATE_SCRIPT.setLocation(new ClassPathResource("seckill_compensate.lua"));
        COMPENSATE_SCRIPT.setResultType(Long.class);
    }

    /** 补偿结果；只有 CANCELLED/LANDED/MANUAL/NOOP/CONFLICT 才允许 Consumer ACK。 */
    public enum Status {
        CANCELLED,
        LANDED,
        MANUAL,
        NOOP,
        CONFLICT,
        RETRY_LATER,
        IN_PROGRESS;

        public boolean isAckable() {
            return this == CANCELLED || this == LANDED || this == MANUAL
                    || this == NOOP || this == CONFLICT;
        }
    }

    public static final class Outcome {
        private final Status status;
        private final String detail;

        public Outcome(Status status, String detail) {
            this.status = status;
            this.detail = detail;
        }

        public Status getStatus() {
            return status;
        }

        public String getDetail() {
            return detail;
        }

        public boolean isAckable() {
            return status.isAckable();
        }

        @Override
        public String toString() {
            return status + (detail == null ? "" : "(" + detail + ")");
        }
    }

    /**
     * 执行（或发现）单笔订单的补偿/落库事实。
     *
     * @return 结果；RETRY_LATER/IN_PROGRESS 时 Consumer 必须抛出重投，不得 ACK
     */
    public Outcome compensate(Long orderId, Long userId, Long voucherId, String source) {
        // S1 登记先行：DB 异常直接向上抛出，调用方不得继续
        ISeckillReconcileService.EnsureResult ensured;
        try {
            ensured = reconcileService.ensureRow(orderId, userId, voucherId,
                    source, ReconcileStates.PENDING);
        } catch (RuntimeException e) {
            log.error("补偿登记先行失败，本轮放弃（不调 Lua、不删索引）, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "REGISTRATION_FAILED");
        }

        if (ensured.isIdentityConflict()) {
            return new Outcome(Status.CONFLICT, "IDENTITY_CONFLICT");
        }

        SeckillReconcileLog row = ensured.getRow();
        Outcome terminal = outcomeForExistingRow(row, orderId, true);
        if (terminal != null) {
            return terminal;
        }

        // 锁内 DB Double Check（调用方已持用户锁）：DB 订单事实优先于补偿
        VoucherOrder existingOrder;
        try {
            existingOrder = voucherOrderMapper.selectById(orderId);
        } catch (RuntimeException e) {
            log.error("补偿前 DB Double Check 失败，本轮不补偿, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "DB_CHECK_FAILED");
        }
        if (existingOrder != null) {
            return confirmLandedFromDb(orderId, source);
        }

        // S2 认领 PENDING → CANCELLING
        boolean claimed;
        try {
            claimed = reconcileService.claim(orderId, source);
        } catch (RuntimeException e) {
            log.error("补偿认领失败，返回重试, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "CLAIM_FAILED");
        }
        if (!claimed) {
            SeckillReconcileLog current = safeGetRow(orderId);
            if (current == null) {
                return new Outcome(Status.RETRY_LATER, "ROW_VANISHED_AFTER_CLAIM");
            }
            Outcome mapped = outcomeForExistingRow(current, orderId, true);
            return mapped != null ? mapped : new Outcome(Status.RETRY_LATER, "CLAIM_NOT_WON");
        }

        // S3 Redis 补偿（v2 契约：校验前置、非 0 码零写入）
        Long rc;
        try {
            rc = executeCompensateScript(orderId, userId, voucherId);
        } catch (RuntimeException e) {
            // 调用歧义：超时/异常 ≠ 未执行。立即重读状态再隔离，禁止盲目重试
            log.error("补偿 Lua 调用歧义，进入歧义隔离, orderId={}", orderId, e);
            return handleAmbiguity(orderId, source, e);
        }

        if (rc == null) {
            log.error("补偿 Lua 返回 null（调用结果不确定），进入歧义隔离, orderId={}", orderId);
            return handleAmbiguity(orderId, source, null);
        }

        switch (rc.intValue()) {
            case 0:
                // 本次完整补偿
                return finalizeCancelled(orderId, source, "LUA_RC=0");
            case 1:
                // 先前已完成：终态写入内部幂等清理索引，绝不二次 INCRBY
                return finalizeCancelled(orderId, source, "LUA_RC=1");
            case 2:
                // ORDERED 提示：DB 核实归属调用方
                return handleOrderedHint(orderId, source);
            case 3:
                // 无证据：释放认领回 PENDING 退避，绝不盲补偿
                return releaseForRetry(orderId, "LUA_RC=3_NO_EVIDENCE");
            case 4:
                // 参数/类型/身份/范围异常：零写入转人工
                return markManual(orderId, ReconcileStates.SOURCE_PARAM_OR_IDENTITY,
                        "LUA_RC=4_PARAM_OR_IDENTITY");
            case 5:
                // 指纹不完整：疑似部分补偿或数据丢失，零写入转人工
                return markManual(orderId, ReconcileStates.SOURCE_FINGERPRINT_INCOMPLETE,
                        "LUA_RC=5_FINGERPRINT_INCOMPLETE");
            default:
                return markManual(orderId, ReconcileStates.SOURCE_UNEXPECTED_RC,
                        "LUA_RC=" + rc);
        }
    }

    // ==================== Lua 与分支 ====================

    /** 包内可见以便单元测试替换脚本调用；生产路径固定执行 v2 契约脚本。 */
    Long executeCompensateScript(Long orderId, Long userId, Long voucherId) {
        List<String> keys = Arrays.asList(
                SECKILL_STOCK_KEY + voucherId,   // KEYS[1] stock
                SECKILL_USERS_KEY + voucherId,   // KEYS[2] users
                SECKILL_TX_KEY + orderId,        // KEYS[3] tx
                SECKILL_TX_ZSET_KEY              // KEYS[4] zset
        );
        return stringRedisTemplate.execute(
                COMPENSATE_SCRIPT,
                keys,
                voucherId.toString(),                    // ARGV[1]
                userId.toString(),                       // ARGV[2]
                orderId.toString(),                      // ARGV[3]
                String.valueOf(CANCELLED_STATUS_TTL),    // ARGV[4] cancelTtl
                String.valueOf(SECKILL_STOCK_UPPER_BOUND) // ARGV[5] stockUpperBound
        );
    }

    /**
     * DB 订单事实存在时确认 LANDED（Fix 2）。
     * <p>
     * 只有条件更新成功、或重读证实已是 LANDED 时，才返回 LANDED 并清理索引。
     * 条件更新失败且重读为 CANCELLED/MANUAL/NOOP → 保留终态、持久记录冲突、
     * <b>保留 ZSET 索引</b>并返回 CONFLICT；重读失败/仍为未终结态/冲突记账失败 →
     * 返回 RETRY_LATER，同样不清理索引。
     */
    private Outcome confirmLandedFromDb(Long orderId, String source) {
        boolean landed;
        try {
            landed = reconcileService.markLandedFromOpen(orderId, source);
        } catch (RuntimeException e) {
            log.error("DB 订单存在但 LANDED 条件更新异常，保留索引待重试, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "LANDED_CAS_FAILED");
        }
        if (landed) {
            bestEffortZrem(orderId);
            return new Outcome(Status.LANDED, "DB_ORDER_EXISTS_BEFORE_CLAIM");
        }

        SeckillReconcileLog current;
        try {
            current = reconcileService.getRow(orderId);
        } catch (RuntimeException e) {
            log.error("LANDED 条件更新未获胜且重读登记行失败，保留索引, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "LANDED_REREAD_FAILED");
        }
        if (current != null && ReconcileStates.LANDED.equals(current.getState())) {
            bestEffortZrem(orderId);
            return new Outcome(Status.LANDED, "DB_ORDER_EXISTS_ALREADY_LANDED");
        }
        if (current != null && ReconcileStates.isOpen(current.getState())) {
            // 瞬时竞争：未形成终态矛盾，不记账；保留索引等待下一轮
            log.warn("DB 订单存在但登记行仍为 {}，LANDED 条件更新未获胜，保留索引, orderId={}",
                    current.getState(), orderId);
            return new Outcome(Status.RETRY_LATER, "LANDED_CAS_NOT_WON_OPEN");
        }

        String state = current == null ? "MISSING" : current.getState();
        String note = "DB_ORDER_EXISTS_BUT_ROW_STATE=" + state;
        if (!recordConflictSafely(orderId, note)) {
            return new Outcome(Status.RETRY_LATER, "LANDED_CONFLICT_WRITE_FAILED");
        }
        log.error("DB 订单存在但登记行不可写（state={}），保留终态与索引交人工, orderId={}",
                state, orderId);
        return new Outcome(Status.CONFLICT, "DB_ORDER_EXISTS_TERMINAL_CONFLICT");
    }

    /**
     * rc=2：ORDERED 只是提示。DB 有单 → LANDED；DB 无单 → 矛盾 → MANUAL。
     */
    private Outcome handleOrderedHint(Long orderId, String source) {
        VoucherOrder order;
        try {
            order = voucherOrderMapper.selectById(orderId);
        } catch (RuntimeException e) {
            log.error("rc=2 后核 DB 失败，保持 CANCELLING 待租约检查, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "DB_CHECK_FAILED");
        }

        if (order == null) {
            return markManual(orderId, ReconcileStates.SOURCE_CONFLICT,
                    "LUA_RC=2_ORDERED_BUT_DB_ORDER_MISSING");
        }

        try {
            boolean landed = reconcileService.markLandedFromOpen(orderId, source + "_RC2");
            if (landed) {
                bestEffortZrem(orderId);
                return new Outcome(Status.LANDED, "RC2_DB_ORDER_EXISTS");
            }
            SeckillReconcileLog current = reconcileService.getRow(orderId);
            if (current != null && ReconcileStates.LANDED.equals(current.getState())) {
                bestEffortZrem(orderId);
                return new Outcome(Status.LANDED, "RC2_ALREADY_LANDED");
            }
            boolean persisted = recordConflictSafely(orderId,
                    "LUA_RC=2_DB_ORDER_EXISTS_BUT_ROW_STATE="
                            + (current == null ? "MISSING" : current.getState()));
            if (!persisted) {
                return new Outcome(Status.RETRY_LATER, "RC2_CONFLICT_WRITE_FAILED");
            }
            return new Outcome(Status.CONFLICT, "RC2_TERMINAL_CONFLICT");
        } catch (RuntimeException e) {
            log.error("rc=2 落库事实条件写入失败，返回重试, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "LANDED_WRITE_FAILED");
        }
    }

    /**
     * S4 取消终态。条件更新失败（行已非可写态）→ 迟到执行者冲突记账，不改写状态。
     */
    private Outcome finalizeCancelled(Long orderId, String source, String reason) {
        try {
            boolean cancelled = reconcileService.markCancelledFromOpen(orderId, source);
            if (cancelled) {
                bestEffortZrem(orderId);
                return new Outcome(Status.CANCELLED, reason);
            }
            SeckillReconcileLog current = reconcileService.getRow(orderId);
            if (current != null && ReconcileStates.CANCELLED.equals(current.getState())) {
                bestEffortZrem(orderId);
                return new Outcome(Status.CANCELLED, reason + "_ALREADY_CANCELLED");
            }
            String note = "LATE_WRITER " + reason + " 已执行但行已非可写态 state="
                    + (current == null ? "MISSING" : current.getState());
            boolean persisted = recordConflictSafely(orderId, note);
            log.error("补偿迟到执行者：Redis 补偿已发生但登记行不可写，已记录冲突, orderId={}, state={}",
                    orderId, current == null ? "MISSING" : current.getState());
            if (!persisted) {
                return new Outcome(Status.RETRY_LATER, "LATE_WRITER_CONFLICT_WRITE_FAILED");
            }
            return new Outcome(Status.CONFLICT, "LATE_WRITER_TERMINAL");
        } catch (RuntimeException e) {
            log.error("取消终态写入/冲突记账失败，返回重试, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "CANCELLED_WRITE_FAILED");
        }
    }

    /**
     * rc=3：释放认领回 PENDING + 退避。退避到期后由通道二重试；预算耗尽转 MANUAL。
     */
    private Outcome releaseForRetry(Long orderId, String reason) {
        try {
            SeckillReconcileLog current = reconcileService.getRow(orderId);
            int attempts = current == null || current.getAttemptCount() == null
                    ? 1 : Math.max(1, current.getAttemptCount());
            LocalDateTime next = LocalDateTime.now()
                    .plusSeconds(SECKILL_RECONCILE_RETRY_BACKOFF_SECONDS * attempts);
            boolean released = reconcileService.releaseClaim(orderId,
                    reason + " (attempt=" + attempts + ")", next);
            if (released) {
                return new Outcome(Status.RETRY_LATER, reason);
            }
            SeckillReconcileLog now = reconcileService.getRow(orderId);
            if (now != null && ReconcileStates.MANUAL.equals(now.getState())) {
                return new Outcome(Status.MANUAL, "BUDGET_EXHAUSTED_OR_MANUAL");
            }
            return new Outcome(Status.RETRY_LATER, reason + "_RELEASE_NOT_WON");
        } catch (RuntimeException e) {
            log.error("释放认领失败，保持 CANCELLING 待租约检查, orderId={}", orderId, e);
            return new Outcome(Status.RETRY_LATER, "RELEASE_FAILED");
        }
    }

    /**
     * 自动路径转 MANUAL 并要求已持久：
     * 条件更新未获胜时按现值分流；DB 写入失败返回 RETRY_LATER（不得 ACK）。
     */
    private Outcome markManual(Long orderId, String source, String note) {
        try {
            boolean manual = reconcileService.markManualFromOpen(orderId, source, note);
            if (manual) {
                log.error("补偿任务转 MANUAL, orderId={}, source={}, note={}", orderId, source, note);
                return new Outcome(Status.MANUAL, source);
            }
            SeckillReconcileLog current = reconcileService.getRow(orderId);
            if (current == null) {
                return new Outcome(Status.RETRY_LATER, "MANUAL_ROW_MISSING");
            }
            switch (current.getState()) {
                case ReconcileStates.MANUAL:
                    return new Outcome(Status.MANUAL, "ALREADY_MANUAL");
                case ReconcileStates.CANCELLED:
                    return new Outcome(Status.CANCELLED, "ALREADY_CANCELLED");
                case ReconcileStates.LANDED:
                    if (!recordConflictSafely(orderId,
                            "MANUAL_REQUIRED_BUT_ROW_LANDED: " + source + " / " + note)) {
                        return new Outcome(Status.RETRY_LATER, "MANUAL_CONFLICT_WRITE_FAILED");
                    }
                    return new Outcome(Status.CONFLICT, "MANUAL_REQUIRED_BUT_LANDED");
                case ReconcileStates.NOOP:
                    if (!recordConflictSafely(orderId,
                            "MANUAL_REQUIRED_BUT_ROW_NOOP: " + source + " / " + note)) {
                        return new Outcome(Status.RETRY_LATER, "MANUAL_CONFLICT_WRITE_FAILED");
                    }
                    return new Outcome(Status.CONFLICT, "MANUAL_REQUIRED_BUT_NOOP");
                default:
                    return new Outcome(Status.RETRY_LATER, "MANUAL_CAS_NOT_WON");
            }
        } catch (RuntimeException e) {
            log.error("转 MANUAL 持久化失败，禁止 ACK, orderId={}, source={}", orderId, source, e);
            return new Outcome(Status.RETRY_LATER, "MANUAL_WRITE_FAILED");
        }
    }

    /**
     * 调用歧义（超时/异常/null）：重读状态。
     * - CANCELLED：脚本已完成 → 终态；
     * - 其他/重读失败：无法区分“未执行/部分写入” → MANUAL，禁止自动重放。
     */
    private Outcome handleAmbiguity(Long orderId, String source, Throwable cause) {
        String status = null;
        boolean readOk = true;
        try {
            Object value = stringRedisTemplate.opsForHash()
                    .get(SECKILL_TX_KEY + orderId, "status");
            status = value == null ? null : value.toString();
        } catch (RuntimeException readError) {
            readOk = false;
            log.error("补偿歧义后重读 tx 状态失败, orderId={}", orderId, readError);
        }

        if ("CANCELLED".equals(status)) {
            return finalizeCancelled(orderId, source, "AMBIGUITY_CONFIRMED_CANCELLED");
        }

        String note = readOk
                ? "LUA_AMBIGUOUS status=" + status
                : "LUA_AMBIGUOUS_AND_STATUS_READ_FAILED cause="
                        + (cause == null ? "unknown" : cause.getClass().getSimpleName());
        return markManual(orderId,
                readOk ? ReconcileStates.SOURCE_AMBIGUOUS : ReconcileStates.SOURCE_AMBIGUOUS_READ,
                note);
    }

    // ==================== 既有行分流 ====================

    /**
     * 已存在的终态/进行中行直接分流；PENDING 返回 null 表示继续认领。
     */
    private Outcome outcomeForExistingRow(SeckillReconcileLog row, Long orderId, boolean allowZrem) {
        String state = row.getState();
        if (ReconcileStates.LANDED.equals(state)) {
            VoucherOrder order;
            try {
                order = voucherOrderMapper.selectById(orderId);
            } catch (RuntimeException e) {
                log.error("登记行 LANDED 但 DB 核实失败, orderId={}", orderId, e);
                return new Outcome(Status.RETRY_LATER, "LANDED_DB_CHECK_FAILED");
            }
            if (order != null) {
                if (allowZrem) {
                    bestEffortZrem(orderId);
                }
                return new Outcome(Status.LANDED, "ROW_LANDED_AND_DB_ORDER_EXISTS");
            }
            boolean persisted = recordConflictSafely(orderId, "ROW_LANDED_BUT_DB_ORDER_MISSING");
            log.error("登记行 LANDED 但 DB 无订单（矛盾证据），保留终态并记录冲突, orderId={}", orderId);
            if (!persisted) {
                return new Outcome(Status.RETRY_LATER, "LANDED_CONFLICT_WRITE_FAILED");
            }
            return new Outcome(Status.CONFLICT, "ROW_LANDED_DB_MISSING");
        }
        if (ReconcileStates.CANCELLED.equals(state)) {
            if (allowZrem) {
                bestEffortZrem(orderId);
            }
            return new Outcome(Status.CANCELLED, "ROW_ALREADY_CANCELLED");
        }
        if (ReconcileStates.NOOP.equals(state)) {
            if (allowZrem) {
                bestEffortZrem(orderId);
            }
            return new Outcome(Status.NOOP, "ROW_NOOP");
        }
        if (ReconcileStates.MANUAL.equals(state)) {
            return new Outcome(Status.MANUAL, "ROW_MANUAL");
        }
        if (ReconcileStates.CANCELLING.equals(state)) {
            return new Outcome(Status.IN_PROGRESS, "ROW_CANCELLING");
        }
        if (ReconcileStates.PENDING.equals(state)) {
            return null;
        }
        return new Outcome(Status.RETRY_LATER, "ROW_UNKNOWN_STATE_" + state);
    }

    // ==================== 工具 ====================

    private SeckillReconcileLog safeGetRow(Long orderId) {
        try {
            return reconcileService.getRow(orderId);
        } catch (RuntimeException e) {
            log.error("读取登记行失败, orderId={}", orderId, e);
            return null;
        }
    }

    private boolean recordConflictSafely(Long orderId, String note) {
        try {
            return reconcileService.recordConflict(orderId, note);
        } catch (RuntimeException e) {
            log.error("冲突记账失败, orderId={}, note={}", orderId, note, e);
            return false;
        }
    }

    private void bestEffortZrem(Long orderId) {
        try {
            stringRedisTemplate.opsForZSet()
                    .remove(SECKILL_TX_ZSET_KEY, orderId.toString());
        } catch (RuntimeException e) {
            // 索引清理失败不改变事实；通道一/三随后幂等清理
            log.warn("清理 ZSET 索引失败（不影响终态）, orderId={}", orderId, e);
        }
    }
}
