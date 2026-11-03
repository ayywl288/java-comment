package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 秒杀持久对账登记行（seckill-repair-plan §3.1/§3.3）。
 * <p>
 * 与 Redis 证据不同，本表无 TTL、跨停机存活，是补偿任务、落库/取消门闩
 * 与人工工单的唯一持久权威。所有状态推进都使用条件更新（CAS），不使用无守卫 upsert。
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("seckill_reconcile_log")
public class SeckillReconcileLog implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 订单 ID，主键（与 tb_voucher_order.id 同值）。 */
    @TableId(value = "order_id", type = IdType.INPUT)
    private Long orderId;

    private Long userId;

    private Long voucherId;

    /** PENDING / CANCELLING / LANDED / CANCELLED / NOOP / MANUAL。 */
    private String state;

    /** 最近一次写入来源/原因（见 ReconcileStates.SOURCE_*）。 */
    private String source;

    /** 补偿认领时间（租约起点）。 */
    private LocalDateTime claimTime;

    /** 认领次数，达到预算后条件转 MANUAL。 */
    private Integer attemptCount;

    /** PENDING 的退避到期时间；为空表示立即到期。 */
    private LocalDateTime nextRetryAt;

    private String lastError;

    /** 冲突计数：终态身份冲突、迟到执行者等只增记，不覆盖状态。 */
    private Integer conflictCount;

    private String lastConflictNote;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
