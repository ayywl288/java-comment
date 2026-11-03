package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.entity.SeckillReconcileLog;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 秒杀登记行 Mapper。
 * <p>
 * 所有状态推进都是带状态守卫的条件更新：affected rows = 0 表示未获胜，
 * 调用方必须重新读取并按现状分流，禁止把 0 当成成功。
 */
public interface SeckillReconcileLogMapper extends BaseMapper<SeckillReconcileLog> {

    /**
     * 认领 PENDING → CANCELLING。
     * <p>
     * attempt_count 达到预算时不认领（调用方随后条件转 MANUAL），
     * 避免通过无限重试掩盖未决任务。
     */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'CANCELLING', source = #{source}, claim_time = #{now}, "
            + "    attempt_count = attempt_count + 1, next_retry_at = NULL, last_error = NULL "
            + "WHERE order_id = #{orderId} AND state = 'PENDING' AND attempt_count < #{maxAttempts}")
    int claim(@Param("orderId") Long orderId,
              @Param("source") String source,
              @Param("now") LocalDateTime now,
              @Param("maxAttempts") int maxAttempts);

    /** 预算耗尽：仅对仍处于 PENDING 且次数已达预算的行条件转 MANUAL。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'MANUAL', source = 'BUDGET_EXHAUSTED', "
            + "    last_error = #{note}, claim_time = NULL, next_retry_at = NULL "
            + "WHERE order_id = #{orderId} AND state = 'PENDING' AND attempt_count >= #{maxAttempts}")
    int markBudgetExhausted(@Param("orderId") Long orderId,
                            @Param("maxAttempts") int maxAttempts,
                            @Param("note") String note);

    /** Consumer 事务内声明落库：仅 PENDING → LANDED。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'LANDED', source = #{source}, claim_time = NULL, next_retry_at = NULL "
            + "WHERE order_id = #{orderId} AND state = 'PENDING'")
    int markLandedFromPending(@Param("orderId") Long orderId, @Param("source") String source);

    /**
     * 以 DB 订单事实回填/确认 LANDED：允许 PENDING/CANCELLING → LANDED。
     * <p>
     * 终态行（CANCELLED/MANUAL/NOOP/LANDED）不受影响；与 DB 事实矛盾时由调用方记录冲突。
     */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'LANDED', source = #{source}, claim_time = NULL, next_retry_at = NULL "
            + "WHERE order_id = #{orderId} AND state IN ('PENDING', 'CANCELLING')")
    int markLandedFromOpen(@Param("orderId") Long orderId, @Param("source") String source);

    /** 取消事实终态：仅 PENDING/CANCELLING → CANCELLED。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'CANCELLED', source = #{source}, claim_time = NULL, "
            + "    next_retry_at = NULL, last_error = NULL "
            + "WHERE order_id = #{orderId} AND state IN ('PENDING', 'CANCELLING')")
    int markCancelledFromOpen(@Param("orderId") Long orderId, @Param("source") String source);

    /** 自动路径转人工：仅 PENDING/CANCELLING → MANUAL（终态不可覆盖）。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'MANUAL', source = #{source}, last_error = #{note}, "
            + "    claim_time = NULL, next_retry_at = NULL "
            + "WHERE order_id = #{orderId} AND state IN ('PENDING', 'CANCELLING')")
    int markManualFromOpen(@Param("orderId") Long orderId,
                           @Param("source") String source,
                           @Param("note") String note);

    /** rc=3：释放认领回 PENDING，写入退避到期时间。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET state = 'PENDING', claim_time = NULL, last_error = #{note}, "
            + "    next_retry_at = #{nextRetryAt} "
            + "WHERE order_id = #{orderId} AND state = 'CANCELLING'")
    int releaseClaim(@Param("orderId") Long orderId,
                     @Param("note") String note,
                     @Param("nextRetryAt") LocalDateTime nextRetryAt);

    /** 冲突只增记，绝不覆盖状态（终态身份冲突/迟到执行者共用出口）。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET conflict_count = conflict_count + 1, last_conflict_note = #{note} "
            + "WHERE order_id = #{orderId}")
    int bumpConflict(@Param("orderId") Long orderId, @Param("note") String note);

    /** 补齐缺失的身份字段（只填 NULL，不改写已有值，不改变状态）。 */
    @Update("UPDATE seckill_reconcile_log "
            + "SET user_id = COALESCE(user_id, #{userId}), "
            + "    voucher_id = COALESCE(voucher_id, #{voucherId}) "
            + "WHERE order_id = #{orderId}")
    int fillMissingIdentity(@Param("orderId") Long orderId,
                            @Param("userId") Long userId,
                            @Param("voucherId") Long voucherId);

    /**
     * 在当前事务内读取最新已提交行并加行锁（门闩使用）。
     * <p>
     * 普通 SELECT 在 REPEATABLE READ 下可能读到旧快照；本方法使用锁定读，
     * 保证并发 INSERT/CAS 之后读到最新状态，并与另一方在同一行上串行化。
     */
    @Select("SELECT * FROM seckill_reconcile_log WHERE order_id = #{orderId} FOR UPDATE")
    SeckillReconcileLog selectByIdForUpdate(@Param("orderId") Long orderId);

    /** 通道二：到期的 PENDING。 */
    @Select("SELECT * FROM seckill_reconcile_log "
            + "WHERE state = 'PENDING' AND (next_retry_at IS NULL OR next_retry_at <= #{now}) "
            + "ORDER BY order_id LIMIT #{limit}")
    List<SeckillReconcileLog> selectPendingDue(@Param("now") LocalDateTime now,
                                               @Param("limit") int limit);

    /** 通道二：租约过期的 CANCELLING。 */
    @Select("SELECT * FROM seckill_reconcile_log "
            + "WHERE state = 'CANCELLING' AND (claim_time IS NULL OR claim_time < #{leaseBefore}) "
            + "ORDER BY order_id LIMIT #{limit}")
    List<SeckillReconcileLog> selectExpiredCancelling(@Param("leaseBefore") LocalDateTime leaseBefore,
                                                       @Param("limit") int limit);
}
