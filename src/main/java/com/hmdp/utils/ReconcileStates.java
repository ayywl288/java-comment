package com.hmdp.utils;

/**
 * 秒杀持久登记行 {@code seckill_reconcile_log} 的状态与来源常量。
 * <p>
 * 状态机以本类为唯一权威（seckill-repair-plan §3.3）：
 * <pre>
 * PENDING    → LANDED / CANCELLING / MANUAL
 * CANCELLING → CANCELLED / PENDING(释认领退避) / MANUAL
 * LANDED / CANCELLED / NOOP / MANUAL 为终态，自动路径不得覆盖
 * </pre>
 */
public final class ReconcileStates {

    private ReconcileStates() {
    }

    /** 未决任务，无主。 */
    public static final String PENDING = "PENDING";
    /** 补偿执行中，claim_time 为租约。 */
    public static final String CANCELLING = "CANCELLING";
    /** 订单与登记行同事务落库的落库事实（终态）。 */
    public static final String LANDED = "LANDED";
    /** Redis 补偿已完整执行的取消事实（终态）。 */
    public static final String CANCELLED = "CANCELLED";
    /** 人工证实无需动作（终态，仅人工写入）。 */
    public static final String NOOP = "NOOP";
    /** 人工队列（终态，自动路径不得解封）。 */
    public static final String MANUAL = "MANUAL";

    public static boolean isTerminal(String state) {
        return LANDED.equals(state) || CANCELLED.equals(state)
                || NOOP.equals(state) || MANUAL.equals(state);
    }

    public static boolean isOpen(String state) {
        return PENDING.equals(state) || CANCELLING.equals(state);
    }

    // ==================== source / 冲突注记 ====================

    public static final String SOURCE_CONSUMER = "CONSUMER";
    public static final String SOURCE_CONSUMER_CANCELLED = "CONSUMER_CANCELLED";
    public static final String SOURCE_TX_CHECK = "TX_CHECK";
    public static final String SOURCE_JOB_ZSET = "JOB_ZSET";
    public static final String SOURCE_JOB_TABLE = "JOB_TABLE";
    public static final String SOURCE_JOB_SCAN = "JOB_SCAN";
    public static final String SOURCE_CONFLICT = "CONFLICT";
    public static final String SOURCE_JOB_HASH_LOST = "JOB_HASH_LOST";
    public static final String SOURCE_JOB_HASH_UNKNOWN = "JOB_HASH_UNKNOWN";
    public static final String SOURCE_BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED";
    public static final String SOURCE_LEASE_LOST_EVIDENCE = "LEASE_LOST_EVIDENCE";
    public static final String SOURCE_LEASE_LOST_STATUS_SUCCESS = "LEASE_LOST_STATUS_SUCCESS";
    public static final String SOURCE_PARAM_OR_IDENTITY = "PARAM_OR_IDENTITY";
    public static final String SOURCE_FINGERPRINT_INCOMPLETE = "FINGERPRINT_INCOMPLETE";
    public static final String SOURCE_AMBIGUOUS = "AMBIGUOUS_AFTER_LUA";
    public static final String SOURCE_AMBIGUOUS_READ = "AMBIGUOUS_READ_FAILED";
    public static final String SOURCE_UNEXPECTED_RC = "UNEXPECTED_RC";
}
