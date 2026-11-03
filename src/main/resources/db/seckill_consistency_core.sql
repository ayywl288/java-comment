-- =====================================================================
-- 秒杀一致性核心批（seckill consistency core）DDL
-- =====================================================================
-- 本文件不会随应用启动自动执行，也不修改 hmdp.sql 的全量重建脚本。
-- 生产/测试业务库执行属于独立的运维授权操作，请逐段人工执行并留档。
-- 执行顺序：
--   1) 第 1 段：创建持久登记表 seckill_reconcile_log（幂等，可重复执行）
--   2) 第 2 段：核查 tb_voucher_order 存量同人同券重复（必须先确认结果为 0 行）
--   3) 第 3 段：仅在第 2 段确认无重复后，人工添加唯一约束
-- 存量重复未清理时不得执行第 3 段；唯一约束冲突是异单重复的最后防线，
-- 不能用“先跑起来再看”的方式跳过核查。
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1) 持久登记表（无 TTL，跨停机存活；补偿任务/门闩/人工工单的唯一持久权威）
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `seckill_reconcile_log` (
  `order_id` bigint(20) NOT NULL COMMENT '订单ID（与 tb_voucher_order.id 同值）',
  `user_id` bigint(20) NULL DEFAULT NULL COMMENT '下单用户ID；Hash 丢失时可能为空',
  `voucher_id` bigint(20) NULL DEFAULT NULL COMMENT '优惠券ID；Hash 丢失时可能为空',
  `state` varchar(16) NOT NULL COMMENT 'PENDING/CANCELLING/LANDED/CANCELLED/NOOP/MANUAL',
  `source` varchar(64) NULL DEFAULT NULL COMMENT '最近一次状态写入来源/原因',
  `claim_time` datetime NULL DEFAULT NULL COMMENT '补偿认领时间（租约起点）',
  `attempt_count` int(10) UNSIGNED NOT NULL DEFAULT 0 COMMENT '自动补偿认领次数',
  `next_retry_at` datetime NULL DEFAULT NULL COMMENT 'PENDING 退避到期时间；NULL=立即到期',
  `last_error` varchar(1024) NULL DEFAULT NULL COMMENT '最近一次失败/转人工原因',
  `conflict_count` int(10) UNSIGNED NOT NULL DEFAULT 0 COMMENT '冲突计数（只增不改状态）',
  `last_conflict_note` varchar(1024) NULL DEFAULT NULL COMMENT '最近一次冲突证据摘要',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`order_id`) USING BTREE,
  KEY `idx_state_retry` (`state`, `next_retry_at`) USING BTREE,
  KEY `idx_state_claim` (`state`, `claim_time`) USING BTREE
) ENGINE = InnoDB
  CHARACTER SET = utf8mb4
  COLLATE = utf8mb4_general_ci
  COMMENT = '秒杀持久对账登记行（补偿任务/门闩/人工工单）';

-- ---------------------------------------------------------------------
-- 2) 唯一约束前置核查：必须返回 0 行
-- ---------------------------------------------------------------------
-- 任何一行都代表存量同人同券重复订单。先人工核对/处置（退款、人工取消、
-- 数据修复方案需另行审批），不得直接加约束。
SELECT `user_id`, `voucher_id`, COUNT(*) AS `duplicate_count`
FROM `tb_voucher_order`
GROUP BY `user_id`, `voucher_id`
HAVING COUNT(*) > 1;

-- ---------------------------------------------------------------------
-- 3) 同人同券唯一约束（仅在上一段返回 0 行后人工执行）
-- ---------------------------------------------------------------------
-- 注意：
-- - 该约束是“不同 orderId、同人同券”的最终防线；Redis SISMEMBER 与 count 预检
--   只是快速失败。
-- - 添加前请确认数据库版本/在线 DDL 能力，并按运维规范选择执行窗口。
-- - 若本语句失败（Duplicate entry），说明仍有存量重复，回到第 2 段处理。
ALTER TABLE `tb_voucher_order`
  ADD UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`);

-- ---------------------------------------------------------------------
-- 4) 人工待办查询（表即工单）
-- ---------------------------------------------------------------------
-- SELECT * FROM seckill_reconcile_log WHERE state = 'MANUAL' ORDER BY update_time DESC;
-- SELECT * FROM seckill_reconcile_log WHERE conflict_count > 0 ORDER BY update_time DESC;
