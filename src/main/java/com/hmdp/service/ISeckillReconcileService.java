package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.entity.SeckillReconcileLog;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 秒杀持久登记行服务：登记先行、门闩、认领、终态与冲突记录。
 */
public interface ISeckillReconcileService extends IService<SeckillReconcileLog> {

    /** 登记先行（初始状态 PENDING）。 */
    EnsureResult ensurePending(Long orderId, Long userId, Long voucherId, String source);

    /**
     * 确保登记行存在；不存在时以指定初始状态插入。
     * 身份字段与既有行不一致时按计划处理冲突（终态保留原样并记账；非终态转 MANUAL）。
     */
    EnsureResult ensureRow(Long orderId, Long userId, Long voucherId, String source, String initialState);

    /**
     * Consumer 订单事务内声明 LANDED（与插单同事务）。
     * 门闩拒绝/冲突时抛出 {@link com.hmdp.exception.SeckillOrderException}。
     */
    void declareLanding(Long orderId, Long userId, Long voucherId);

    /**
     * 在独立事务（REQUIRES_NEW）中持久化身份冲突证据。
     * <p>
     * 专供订单事务因 {@link com.hmdp.exception.SeckillOrderException.Code#CONFLICT}
     * 回滚后的 Consumer 调用：调用时必须已离开订单事务，确保 bumpConflict /
     * MANUAL 条件更新不会被订单回滚连带撤销。
     *
     * @return true 表示冲突计数已持久化（终态行保持原状）；false 表示登记行不存在
     */
    boolean persistConflictAfterRollback(Long orderId, String note);

    /** PENDING → CANCELLING（含预算检查）；返回是否认领成功。 */
    boolean claim(Long orderId, String source);

    boolean markLandedFromPending(Long orderId, String source);

    boolean markLandedFromOpen(Long orderId, String source);

    boolean markCancelledFromOpen(Long orderId, String source);

    boolean markManualFromOpen(Long orderId, String source, String note);

    boolean releaseClaim(Long orderId, String note, LocalDateTime nextRetryAt);

    boolean recordConflict(Long orderId, String note);

    SeckillReconcileLog getRow(Long orderId);

    List<SeckillReconcileLog> listPendingDue(int limit);

    List<SeckillReconcileLog> listExpiredCancelling(int leaseSeconds, int limit);

    long countManual();

    /**
     * 登记/读取结果。
     * <p>{@code identityConflict=true} 表示已持久记录冲突（或冲突记录失败时抛出），
     * 调用方不得继续落库/补偿。
     */
    final class EnsureResult {
        private final SeckillReconcileLog row;
        private final boolean identityConflict;
        private final boolean created;

        public EnsureResult(SeckillReconcileLog row, boolean identityConflict, boolean created) {
            this.row = row;
            this.identityConflict = identityConflict;
            this.created = created;
        }

        public SeckillReconcileLog getRow() {
            return row;
        }

        public boolean isIdentityConflict() {
            return identityConflict;
        }

        public boolean isCreated() {
            return created;
        }
    }
}
