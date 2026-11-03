package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillCompensationService;
import com.hmdp.utils.ReconcileStates;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * 秒杀订单消费者（RocketMQ 事务消息消费端，seckill-repair-plan §5.1 全决策表）。
 * <p>
 * 核心不变量：
 * <ul>
 *   <li>只有 tx 状态<b>精确等于 SUCCESS 且身份与消息一致</b>才允许落库；</li>
 *   <li>落库与补偿取消通过登记行门闩串行化（LANDED vs CANCELLING）；</li>
 *   <li>CANCELLED 是取消事实：不落库、幂等清理索引、补持久 CANCELLED 登记行；</li>
 *   <li>ORDERED 只是缓存提示：以 DB 为准，矛盾即冲突处理；</li>
 *   <li>tx 缺失/未知：查登记行；无正面证据则登记 PENDING 后抛出重投；</li>
 *   <li>DUPLICATE/STOCK：本单预扣走统一补偿时序，补偿未终结不 ACK；</li>
 *   <li>MANUAL 只有在持久保存成功后才 ACK；保存失败必须重投。</li>
 * </ul>
 * 锁 {@code lock:order:{userId}} 仅是优化；正确性由 DB 单行条件更新保证。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "seckill-order-topic",
        consumerGroup = "seckill-order-consumer-group",
        selectorExpression = "*"
)
public class SeckillOrderConsumer implements RocketMQListener<MessageExt> {

    private static final String LOCK_KEY_PREFIX = "lock:order:";

    private final IVoucherOrderService voucherOrderService;
    private final RedissonClient redissonClient;
    private final StringRedisTemplate stringRedisTemplate;
    private final ISeckillReconcileService reconcileService;
    private final SeckillCompensationService compensationService;

    @Override
    public void onMessage(MessageExt messageExt) {
        String body = new String(messageExt.getBody(), StandardCharsets.UTF_8);
        SeckillMessageDTO dto;
        try {
            dto = JSONUtil.toBean(body, SeckillMessageDTO.class);
        } catch (Exception e) {
            log.error("消费者消息体解析失败，消息被丢弃, msgId={}, body={}", messageExt.getMsgId(), body, e);
            return; // 无任何可登记字段，ACK
        }

        Long voucherId = dto.getVoucherId();
        Long userId = dto.getUserId();
        Long orderId = dto.getOrderId();
        if (voucherId == null || userId == null || orderId == null) {
            log.error("消费者消息缺少必要字段，消息被丢弃, msgId={}, body={}", messageExt.getMsgId(), body);
            return;
        }

        log.info("收到秒杀订单消息：voucherId={}, userId={}, orderId={}, reconsumeTimes={}",
                voucherId, userId, orderId, messageExt.getReconsumeTimes());

        // 快速幂等：DB 已有本单 → ACK
        VoucherOrder existing = voucherOrderService.getById(orderId);
        if (existing != null) {
            log.info("订单已存在，跳过处理, orderId={}", orderId);
            return;
        }

        RLock lock = redissonClient.getLock(LOCK_KEY_PREFIX + userId);
        if (!lock.tryLock()) {
            log.warn("获取分布式锁失败，稍后重试, userId={}, orderId={}", userId, orderId);
            throw retry("获取分布式锁失败，userId=" + userId + ", orderId=" + orderId, null);
        }

        try {
            Map<Object, Object> tx = readTx(orderId);
            String status = field(tx, "status");
            String txUserId = field(tx, "userId");
            String txVoucherId = field(tx, "voucherId");
            boolean txEmpty = tx.isEmpty();

            if (!txEmpty && identityMismatch(txUserId, txVoucherId, userId, voucherId)) {
                // 不落库、不补偿、不改写 Redis；持久记录冲突后 ACK 交人工
                handleConflict(orderId, userId, voucherId,
                        "TX_IDENTITY_MISMATCH tx(userId=" + txUserId + ",voucherId=" + txVoucherId
                                + ") msg(userId=" + userId + ",voucherId=" + voucherId + ")");
                return;
            }

            if (txEmpty) {
                handleWithoutPositiveEvidence(orderId, userId, voucherId, status);
                return;
            }

            if ("CANCELLED".equals(status)) {
                handleCancelled(orderId, userId, voucherId);
                return;
            }
            if ("ORDERED".equals(status)) {
                handleOrderedHint(orderId, userId, voucherId);
                return;
            }
            if (!"SUCCESS".equals(status)) {
                handleWithoutPositiveEvidence(orderId, userId, voucherId, status);
                return;
            }

            // SUCCESS 且身份一致：待落库
            if (txUserId == null || txVoucherId == null) {
                handleConflict(orderId, userId, voucherId, "TX_IDENTITY_FIELDS_MISSING status=SUCCESS");
                return;
            }
            createOrder(orderId, userId, voucherId);

        } finally {
            try {
                if (lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            } catch (Exception releaseEx) {
                log.warn("释放分布式锁异常, userId={}, orderId={}", userId, orderId, releaseEx);
            }
        }
    }

    // ==================== §5.1 分支 ====================

    /**
     * SUCCESS 且身份一致：调用门闩化落库事务。
     * GATE_* / CONFLICT 已在 DB 持久化阻塞事实 → ACK；
     * DUPLICATE/STOCK → 本单预扣走统一补偿时序；SAVE_FAILED/DB 异常 → 重投。
     */
    private void createOrder(Long orderId, Long userId, Long voucherId) {
        VoucherOrder order = new VoucherOrder();
        order.setId(orderId);
        order.setUserId(userId);
        order.setVoucherId(voucherId);

        try {
            voucherOrderService.createVoucherOrder(order);
        } catch (SeckillOrderException e) {
            switch (e.getCode()) {
                case GATE_BLOCKED:
                case GATE_MANUAL:
                    log.warn("落库被门闩拒绝，消息 ACK, orderId={}, code={}, msg={}",
                            orderId, e.getCode(), e.getMessage());
                    return;
                case CONFLICT:
                    // 订单事务（含 declareLanding 内的任何写入）已回滚。
                    // 冲突证据必须在新事务中独立持久化，成功后才允许 ACK。
                    persistConflictAfterRollbackOrRetry(orderId, e);
                    return;
                case DUPLICATE:
                case STOCK:
                    log.warn("落库不可恢复失败，转本单预扣补偿, orderId={}, code={}",
                            orderId, e.getCode());
                    compensateThisOrder(orderId, userId, voucherId);
                    return;
                default:
                    // SAVE_FAILED 及其他未分类情况：订单未写，抛出重投
                    throw retry("落库失败需重投, orderId=" + orderId + ", code=" + e.getCode(), e);
            }
        }

        // 落库已提交：ORDERED 仅是缓存提示，失败无碍（DB 是权威）
        try {
            stringRedisTemplate.opsForHash()
                    .put(RedisConstants.SECKILL_TX_KEY + orderId, "status", "ORDERED");
        } catch (RuntimeException e) {
            log.warn("落库后写 ORDERED 提示失败（不影响正确性）, orderId={}", orderId, e);
        }
        log.info("订单创建成功, orderId={}", orderId);
    }

    /**
     * 订单事务已回滚后，独立持久化身份冲突证据。
     * 未确认持久化（false 或异常）→ 抛出重投，绝不 ACK。
     */
    private void persistConflictAfterRollbackOrRetry(Long orderId, SeckillOrderException conflict) {
        boolean persisted;
        try {
            persisted = reconcileService.persistConflictAfterRollback(
                    orderId, conflict.getConflictNote());
        } catch (RuntimeException e) {
            throw retry("冲突证据独立持久化异常，不 ACK, orderId=" + orderId, e);
        }
        if (!persisted) {
            throw retry("冲突证据未持久化，不 ACK, orderId=" + orderId, null);
        }
        log.error("订单事务因身份冲突回滚，冲突证据已独立持久化，消息 ACK, orderId={}, note={}",
                orderId, conflict.getConflictNote());
    }

    /**
     * CANCELLED：不落库；幂等 ZREM；补持久 CANCELLED 登记行。
     * 若登记行已 LANDED/MANUAL 等终态 → 保留终态并记录冲突，不改写。
     */
    private void handleCancelled(Long orderId, Long userId, Long voucherId) {
        ISeckillReconcileService.EnsureResult ensured;
        try {
            ensured = reconcileService.ensureRow(orderId, userId, voucherId,
                    ReconcileStates.SOURCE_CONSUMER_CANCELLED, ReconcileStates.CANCELLED);
        } catch (RuntimeException e) {
            throw retry("CANCELLED 补写持久登记失败, orderId=" + orderId, e);
        }

        if (ensured.isIdentityConflict()) {
            return; // 冲突已持久记录
        }

        SeckillReconcileLog row = ensured.getRow();
        String state = row.getState();
        if (ReconcileStates.CANCELLED.equals(state)) {
            bestEffortZrem(orderId);
            return;
        }
        if (ReconcileStates.PENDING.equals(state) || ReconcileStates.CANCELLING.equals(state)) {
            try {
                if (reconcileService.markCancelledFromOpen(orderId,
                        ReconcileStates.SOURCE_CONSUMER_CANCELLED)) {
                    bestEffortZrem(orderId);
                    return;
                }
                row = reconcileService.getRow(orderId);
                if (row != null && ReconcileStates.CANCELLED.equals(row.getState())) {
                    bestEffortZrem(orderId);
                    return;
                }
            } catch (RuntimeException e) {
                throw retry("CANCELLED 终态写入失败, orderId=" + orderId, e);
            }
        }

        // 终态与 tx=CANCELLED 矛盾（LANDED/MANUAL/NOOP）：保留终态 + 记录冲突
        handleConflict(orderId, userId, voucherId,
                "TX_CANCELLED_BUT_ROW_STATE=" + (row == null ? "MISSING" : row.getState()));
    }

    /**
     * ORDERED 提示：以 DB 为准。DB 有单 → 幂等 ACK（并尽力回填 LANDED）；
     * DB 无单 → 矛盾 → 冲突处理。
     */
    private void handleOrderedHint(Long orderId, Long userId, Long voucherId) {
        VoucherOrder existing;
        try {
            existing = voucherOrderService.getById(orderId);
        } catch (RuntimeException e) {
            throw retry("ORDERED 提示核 DB 失败, orderId=" + orderId, e);
        }

        if (existing == null) {
            handleConflict(orderId, userId, voucherId, "TX_ORDERED_BUT_DB_ORDER_MISSING");
            return;
        }

        // DB 事实成立：尽力回填 LANDED（失败不改变 ACK 结论，Job 会再次回填）
        SeckillReconcileLog row = null;
        try {
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, ReconcileStates.SOURCE_CONSUMER, ReconcileStates.LANDED);
            if (ensured.isIdentityConflict()) {
                return; // 冲突已持久记录
            }
            row = ensured.getRow();
            if (ReconcileStates.isOpen(row.getState())) {
                if (!reconcileService.markLandedFromOpen(orderId, ReconcileStates.SOURCE_CONSUMER)) {
                    row = reconcileService.getRow(orderId);
                }
            }
        } catch (RuntimeException e) {
            // 回填失败不阻止 ACK：DB 订单已是事实，Job 会再次回填登记
            log.warn("ORDERED 路径回填 LANDED 失败（DB 订单已存在，Job 会重试）, orderId={}", orderId, e);
        }

        if (row != null && ReconcileStates.isTerminal(row.getState())
                && !ReconcileStates.LANDED.equals(row.getState())) {
            try {
                reconcileService.recordConflict(orderId,
                        "ORDERED_DB_ORDER_EXISTS_BUT_ROW_STATE=" + row.getState());
            } catch (RuntimeException e) {
                throw retry("ORDERED 冲突记账失败，不 ACK, orderId=" + orderId, e);
            }
            log.error("ORDERED 提示与 DB 订单事实成立，但登记行为终态 {}，保留终态并记账, orderId={}",
                    row.getState(), orderId);
        }
        log.info("ORDERED 提示经 DB 证实，幂等 ACK, orderId={}", orderId);
    }

    /**
     * tx 缺失/状态未知：以登记行作为持久证据入口。
     * <ul>
     *   <li>CANCELLED → ACK（幂等清索引）</li>
     *   <li>LANDED → 以 DB 核实；无单 → 冲突，有单 → ACK</li>
     *   <li>MANUAL/NOOP → ACK（MANUAL 已持久）</li>
     *   <li>CANCELLING/PENDING/无行 → 登记 PENDING 后抛出重投（不 ACK）</li>
     * </ul>
     */
    private void handleWithoutPositiveEvidence(Long orderId, Long userId, Long voucherId,
                                               String status) {
        SeckillReconcileLog row;
        try {
            row = reconcileService.getRow(orderId);
        } catch (RuntimeException e) {
            throw retry("读取登记行失败, orderId=" + orderId, e);
        }

        if (row == null) {
            try {
                ISeckillReconcileService.EnsureResult ensured = reconcileService.ensurePending(
                        orderId, userId, voucherId, ReconcileStates.SOURCE_CONSUMER);
                if (ensured.isIdentityConflict()) {
                    return; // 冲突已持久记录
                }
            } catch (RuntimeException e) {
                throw retry("登记先行失败，不 ACK, orderId=" + orderId, e);
            }
            throw retry("tx 状态=" + status + " 且无正面证据，已登记 PENDING 等待重投, orderId=" + orderId, null);
        }

        // 每条分支独立校验归属，不一致不进入任何自动处置
        if ((row.getUserId() != null && !row.getUserId().equals(userId))
                || (row.getVoucherId() != null && !row.getVoucherId().equals(voucherId))) {
            handleConflict(orderId, userId, voucherId,
                    "ROW_IDENTITY_MISMATCH row(userId=" + row.getUserId()
                            + ",voucherId=" + row.getVoucherId() + ") msg(userId=" + userId
                            + ",voucherId=" + voucherId + ")");
            return;
        }

        switch (row.getState()) {
            case ReconcileStates.CANCELLED:
            case ReconcileStates.NOOP:
                bestEffortZrem(orderId);
                return;
            case ReconcileStates.MANUAL:
                return;
            case ReconcileStates.LANDED:
                VoucherOrder dbOrder;
                try {
                    dbOrder = voucherOrderService.getById(orderId);
                } catch (RuntimeException e) {
                    throw retry("LANDED 登记行核 DB 失败, orderId=" + orderId, e);
                }
                if (dbOrder != null) {
                    return;
                }
                handleConflict(orderId, userId, voucherId, "ROW_LANDED_BUT_DB_ORDER_MISSING");
                return;
            case ReconcileStates.CANCELLING:
                throw retry("补偿进行中（CANCELLING），不 ACK, orderId=" + orderId, null);
            case ReconcileStates.PENDING:
                try {
                    ISeckillReconcileService.EnsureResult ensured = reconcileService.ensurePending(
                            orderId, userId, voucherId, ReconcileStates.SOURCE_CONSUMER);
                    if (ensured.isIdentityConflict()) {
                        return;
                    }
                } catch (RuntimeException e) {
                    throw retry("PENDING 登记行身份核对失败, orderId=" + orderId, e);
                }
                throw retry("tx 状态=" + status + "，登记行 PENDING，等待重投, orderId=" + orderId, null);
            default:
                throw retry("登记行未知状态=" + row.getState() + ", orderId=" + orderId, null);
        }
    }

    /**
     * DUPLICATE/STOCK：本单预扣走统一补偿时序（S1–S6）。
     * 只有补偿/冲突事实已持久（CANCELLED/LANDED/MANUAL/NOOP/CONFLICT）才 ACK；
     * 无证据退避、认领竞争、DB 写入失败一律抛出重投。
     */
    private void compensateThisOrder(Long orderId, Long userId, Long voucherId) {
        SeckillCompensationService.Outcome outcome;
        try {
            outcome = compensationService.compensate(orderId, userId, voucherId,
                    ReconcileStates.SOURCE_CONSUMER);
        } catch (RuntimeException e) {
            throw retry("补偿调用异常，不 ACK, orderId=" + orderId, e);
        }

        if (outcome.isAckable()) {
            log.warn("本单预扣补偿已终结，消息 ACK, orderId={}, outcome={}", orderId, outcome);
            return;
        }
        throw retry("补偿未终结，不 ACK, orderId=" + orderId + ", outcome=" + outcome, null);
    }

    // ==================== 冲突 ====================

    /**
     * 冲突统一出口：不落库、不补偿、不删证据。
     * 非终态行条件转 MANUAL(CONFLICT)；终态行保留原样并只增记冲突字段。
     * 冲突记录写入失败 → 抛出重投（禁止在未持久时 ACK）。
     */
    private void handleConflict(Long orderId, Long userId, Long voucherId, String note) {
        try {
            // 不存在时直接以 MANUAL 插入，避免“先 PENDING 再转 MANUAL”之间被 Job 认领
            ISeckillReconcileService.EnsureResult ensured = reconcileService.ensureRow(
                    orderId, userId, voucherId, ReconcileStates.SOURCE_CONFLICT, ReconcileStates.MANUAL);
            if (ensured.isIdentityConflict()) {
                return; // 冲突已由 ensureRow 持久记录
            }
            SeckillReconcileLog row = ensured.getRow();
            if (ReconcileStates.isOpen(row.getState())) {
                if (!reconcileService.markManualFromOpen(orderId, ReconcileStates.SOURCE_CONFLICT, note)) {
                    SeckillReconcileLog latest = reconcileService.getRow(orderId);
                    if (latest != null && ReconcileStates.isOpen(latest.getState())) {
                        throw new IllegalStateException(
                                "冲突转 MANUAL 条件更新未获胜且仍为未终结态, state=" + latest.getState());
                    }
                    reconcileService.recordConflict(orderId, note);
                }
            } else {
                // 终态不可覆盖：保留原状态，只增记冲突证据
                reconcileService.recordConflict(orderId, note);
            }
            log.error("秒杀订单冲突，已隔离交人工, orderId={}, note={}", orderId, note);
        } catch (RuntimeException e) {
            throw retry("冲突记录持久化失败，不 ACK, orderId=" + orderId, e);
        }
    }

    // ==================== 工具 ====================

    /**
     * 在锁内读取完整 tx Hash（身份字段 + status）。
     * Redis 读异常必须抛出重投：证据缺失不得冒充状态可判定，也不得落入补偿分类。
     */
    private Map<Object, Object> readTx(Long orderId) {
        try {
            return stringRedisTemplate.opsForHash()
                    .entries(RedisConstants.SECKILL_TX_KEY + orderId);
        } catch (RuntimeException e) {
            log.error("读取订单事务状态失败，拒绝处理并抛出可重投异常, orderId={}", orderId, e);
            throw retry("读取订单事务状态失败, orderId=" + orderId, e);
        }
    }

    private static String field(Map<Object, Object> map, String name) {
        if (map == null) {
            return null;
        }
        Object value = map.get(name);
        return value == null ? null : value.toString();
    }

    private static boolean identityMismatch(String txUserId, String txVoucherId,
                                            Long userId, Long voucherId) {
        return (txUserId != null && !txUserId.equals(String.valueOf(userId)))
                || (txVoucherId != null && !txVoucherId.equals(String.valueOf(voucherId)));
    }

    private void bestEffortZrem(Long orderId) {
        try {
            stringRedisTemplate.opsForZSet()
                    .remove(RedisConstants.SECKILL_TX_ZSET_KEY, orderId.toString());
        } catch (RuntimeException e) {
            log.warn("清理 ZSET 索引失败（不影响终态，Job 会重试）, orderId={}", orderId, e);
        }
    }

    private static RuntimeException retry(String detail, Throwable cause) {
        return cause == null
                ? new RuntimeException("RETRY:" + detail)
                : new RuntimeException("RETRY:" + detail, cause);
    }
}
