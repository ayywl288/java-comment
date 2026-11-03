package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.mapper.SeckillReconcileLogMapper;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

import static com.hmdp.utils.RedisConstants.SECKILL_RECONCILE_MAX_ATTEMPTS;

/**
 * 登记行状态机实现（seckill-repair-plan §3.3 / §4.1 / §6.3）。
 * <p>
 * 关键约束：
 * <ul>
 *   <li>终态（LANDED/CANCELLED/NOOP/MANUAL）不被任何自动写入覆盖；</li>
 *   <li>身份冲突：终态保留原样 + 冲突记账；非终态条件转 MANUAL(CONFLICT)；</li>
 *   <li>落库声明（LANDED）与订单在同一 DB 事务内，使用单行锁/条件更新
 *       与补偿认领串行化——恰一方获胜；</li>
 *   <li>所有推进都检查 affected rows，0 表示未获胜，必须重读分流。</li>
 * </ul>
 */
@Slf4j
@Service
public class SeckillReconcileServiceImpl extends ServiceImpl<SeckillReconcileLogMapper, SeckillReconcileLog>
        implements ISeckillReconcileService {

    @Override
    public EnsureResult ensurePending(Long orderId, Long userId, Long voucherId, String source) {
        return ensureRow(orderId, userId, voucherId, source, ReconcileStates.PENDING);
    }

    @Override
    public EnsureResult ensureRow(Long orderId, Long userId, Long voucherId,
                                  String source, String initialState) {
        SeckillReconcileLog row = baseMapper.selectById(orderId);
        boolean created = false;

        if (row == null) {
            SeckillReconcileLog fresh = new SeckillReconcileLog()
                    .setOrderId(orderId)
                    .setUserId(userId)
                    .setVoucherId(voucherId)
                    .setState(initialState)
                    .setSource(source)
                    .setAttemptCount(0)
                    .setConflictCount(0);
            try {
                baseMapper.insert(fresh);
                row = fresh;
                created = true;
            } catch (DuplicateKeyException e) {
                // 并发登记：锁定读最新已提交行，避免 REPEATABLE READ 旧快照
                row = baseMapper.selectByIdForUpdate(orderId);
            }
        }

        if (row == null) {
            throw new IllegalStateException("登记行并发消失，orderId=" + orderId);
        }

        // 先按原始身份判定冲突，避免 fillMissingIdentity 改写后才生成冲突摘要
        if (identityMismatch(row, userId, voucherId)) {
            recordIdentityConflict(row, userId, voucherId);
            return new EnsureResult(row, true, created);
        }
        row = fillMissingIdentity(row, userId, voucherId);
        return new EnsureResult(row, false, created);
    }

    @Override
    public void declareLanding(Long orderId, Long userId, Long voucherId) {
        // 先用普通读判断存在性：对不存在的 PK 直接 SELECT ... FOR UPDATE 会加间隙锁，
        // 与并发 INSERT 组合出不必要的死锁风险。真正的串行化由
        // “INSERT 唯一键” 或 “PENDING→LANDED 条件更新” 提供。
        SeckillReconcileLog row = baseMapper.selectById(orderId);

        if (row == null) {
            SeckillReconcileLog fresh = new SeckillReconcileLog()
                    .setOrderId(orderId)
                    .setUserId(userId)
                    .setVoucherId(voucherId)
                    .setState(ReconcileStates.LANDED)
                    .setSource(ReconcileStates.SOURCE_CONSUMER)
                    .setAttemptCount(0)
                    .setConflictCount(0);
            try {
                baseMapper.insert(fresh);
                return;
            } catch (DuplicateKeyException e) {
                row = baseMapper.selectByIdForUpdate(orderId);
            }
        }

        if (row == null) {
            throw new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                    "登记行并发消失，拒绝落库, orderId=" + orderId);
        }

        // 关键：本方法运行在订单事务内。身份冲突时只抛出携带证据的异常，不写 DB——
        // 任何写入都会随订单事务回滚而消失。先于 fillMissingIdentity 判定，保证
        // 冲突摘要记录的是原始登记身份。
        if (identityMismatch(row, userId, voucherId)) {
            String note = buildIdentityConflictNote(row, userId, voucherId);
            throw new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                    "登记行身份与消息不一致，拒绝落库, orderId=" + orderId, note, null);
        }

        row = fillMissingIdentity(row, userId, voucherId);

        if (ReconcileStates.LANDED.equals(row.getState())) {
            // 已声明落库：本事务继续（订单是否已存在由调用方主键/唯一约束判定）
            return;
        }

        if (ReconcileStates.PENDING.equals(row.getState())) {
            int updated = baseMapper.markLandedFromPending(orderId, ReconcileStates.SOURCE_CONSUMER);
            if (updated == 1) {
                return;
            }
            // 条件更新失败：并发认领/取消获胜，重读后按门闩拒绝
            row = baseMapper.selectByIdForUpdate(orderId);
        }

        if (row == null) {
            throw new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                    "登记行读取失败，拒绝落库, orderId=" + orderId);
        }

        String state = row.getState();
        if (ReconcileStates.LANDED.equals(state)) {
            return;
        }
        if (ReconcileStates.MANUAL.equals(state)) {
            log.warn("门闩拒绝落库：登记行 MANUAL, orderId={}", orderId);
            throw new SeckillOrderException(SeckillOrderException.Code.GATE_MANUAL,
                    "登记行 MANUAL，禁止自动落库, orderId=" + orderId);
        }
        if (ReconcileStates.CANCELLED.equals(state)
                || ReconcileStates.CANCELLING.equals(state)
                || ReconcileStates.NOOP.equals(state)) {
            log.warn("门闩拒绝落库：登记行 state={}, orderId={}", state, orderId);
            throw new SeckillOrderException(SeckillOrderException.Code.GATE_BLOCKED,
                    "登记行 state=" + state + "，已取消/正在取消，拒绝落库, orderId=" + orderId);
        }

        throw new SeckillOrderException(SeckillOrderException.Code.GATE_BLOCKED,
                "登记行未知状态 state=" + state + "，拒绝落库, orderId=" + orderId);
    }

    /**
     * 独立事务持久化冲突证据（Fix 1）。
     * <p>
     * 必须由订单事务回滚后的调用方（Consumer）通过 Spring 代理调用，REQUIRES_NEW
     * 才会生效；本类内自调用不会经过代理，禁止在 {@link #declareLanding} 内调用。
     * 只增记冲突；非终态行条件转 MANUAL，终态行保持原状。
     */
    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public boolean persistConflictAfterRollback(Long orderId, String note) {
        String effectiveNote = (note == null || note.isEmpty())
                ? "IDENTITY_CONFLICT（调用方未提供摘要）" : note;
        int bumped = baseMapper.bumpConflict(orderId, effectiveNote);
        if (bumped != 1) {
            log.error("冲突证据持久化失败：登记行不存在或并发消失, orderId={}", orderId);
            return false;
        }
        SeckillReconcileLog row = baseMapper.selectById(orderId);
        if (row != null && ReconcileStates.isOpen(row.getState())) {
            baseMapper.markManualFromOpen(orderId, ReconcileStates.SOURCE_CONFLICT, effectiveNote);
        }
        log.error("订单事务回滚后的身份冲突证据已独立持久化, orderId={}, note={}",
                orderId, effectiveNote);
        return true;
    }

    @Override
    public boolean claim(Long orderId, String source) {
        LocalDateTime now = LocalDateTime.now();
        int updated = baseMapper.claim(orderId, source, now, SECKILL_RECONCILE_MAX_ATTEMPTS);
        if (updated == 1) {
            return true;
        }

        SeckillReconcileLog row = baseMapper.selectById(orderId);
        if (row != null && ReconcileStates.PENDING.equals(row.getState())
                && row.getAttemptCount() != null
                && row.getAttemptCount() >= SECKILL_RECONCILE_MAX_ATTEMPTS) {
            int exhausted = baseMapper.markBudgetExhausted(orderId, SECKILL_RECONCILE_MAX_ATTEMPTS,
                    "补偿尝试预算耗尽（attemptCount=" + row.getAttemptCount() + "）");
            if (exhausted == 1) {
                log.error("补偿预算耗尽，登记行转 MANUAL, orderId={}, attemptCount={}",
                        orderId, row.getAttemptCount());
            }
        }
        return false;
    }

    @Override
    public boolean markLandedFromPending(Long orderId, String source) {
        return baseMapper.markLandedFromPending(orderId, source) == 1;
    }

    @Override
    public boolean markLandedFromOpen(Long orderId, String source) {
        return baseMapper.markLandedFromOpen(orderId, source) == 1;
    }

    @Override
    public boolean markCancelledFromOpen(Long orderId, String source) {
        return baseMapper.markCancelledFromOpen(orderId, source) == 1;
    }

    @Override
    public boolean markManualFromOpen(Long orderId, String source, String note) {
        return baseMapper.markManualFromOpen(orderId, source, note) == 1;
    }

    @Override
    public boolean releaseClaim(Long orderId, String note, LocalDateTime nextRetryAt) {
        return baseMapper.releaseClaim(orderId, note, nextRetryAt) == 1;
    }

    @Override
    public boolean recordConflict(Long orderId, String note) {
        return baseMapper.bumpConflict(orderId, note) == 1;
    }

    @Override
    public SeckillReconcileLog getRow(Long orderId) {
        return baseMapper.selectById(orderId);
    }

    @Override
    public List<SeckillReconcileLog> listPendingDue(int limit) {
        return baseMapper.selectPendingDue(LocalDateTime.now(), limit);
    }

    @Override
    public List<SeckillReconcileLog> listExpiredCancelling(int leaseSeconds, int limit) {
        return baseMapper.selectExpiredCancelling(
                LocalDateTime.now().minusSeconds(leaseSeconds), limit);
    }

    @Override
    public long countManual() {
        return baseMapper.selectCount(
                new QueryWrapper<SeckillReconcileLog>().eq("state", ReconcileStates.MANUAL));
    }

    // ==================== 私有工具 ====================

    /**
     * 只填补 NULL 身份字段，不改写既有值、不改变状态。
     * 已有值与输入不一致由 {@link #identityMismatch} 判定。
     */
    private SeckillReconcileLog fillMissingIdentity(SeckillReconcileLog row,
                                                    Long userId, Long voucherId) {
        boolean needUser = row.getUserId() == null && userId != null;
        boolean needVoucher = row.getVoucherId() == null && voucherId != null;
        if (!needUser && !needVoucher) {
            return row;
        }
        baseMapper.fillMissingIdentity(row.getOrderId(), userId, voucherId);
        if (needUser) {
            row.setUserId(userId);
        }
        if (needVoucher) {
            row.setVoucherId(voucherId);
        }
        return row;
    }

    private boolean identityMismatch(SeckillReconcileLog row, Long userId, Long voucherId) {
        boolean userMismatch = row.getUserId() != null && userId != null
                && !row.getUserId().equals(userId);
        boolean voucherMismatch = row.getVoucherId() != null && voucherId != null
                && !row.getVoucherId().equals(voucherId);
        return userMismatch || voucherMismatch;
    }

    private String buildIdentityConflictNote(SeckillReconcileLog row,
                                             Long userId, Long voucherId) {
        return "IDENTITY_CONFLICT existing(userId=" + row.getUserId()
                + ",voucherId=" + row.getVoucherId() + ") input(userId=" + userId
                + ",voucherId=" + voucherId + ")";
    }

    /**
     * 非订单事务路径（Listener/Job/Compensation 的 ensure-row）的身份冲突统一出口：
     * - 终态行保留原样，只增记冲突字段；
     * - 非终态行条件转 MANUAL(source=CONFLICT)；
     * - 任何写入失败向上抛出，调用方不得 ACK。
     */
    private void recordIdentityConflict(SeckillReconcileLog row, Long userId, Long voucherId) {
        String note = buildIdentityConflictNote(row, userId, voucherId);
        baseMapper.bumpConflict(row.getOrderId(), note);
        if (ReconcileStates.isOpen(row.getState())) {
            baseMapper.markManualFromOpen(row.getOrderId(), ReconcileStates.SOURCE_CONFLICT, note);
        }
        log.error("秒杀登记身份冲突，已记录并终止本单自动处理, orderId={}, existingState={}, {}",
                row.getOrderId(), row.getState(), note);
    }
}
