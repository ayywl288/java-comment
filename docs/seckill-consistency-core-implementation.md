# 秒杀补偿一致性核心实现与验收记录

> 批次：`seckill-consistency-core`（实现批）。基线 `18e6b63`。
> 设计权威：`docs/seckill-repair-plan.md`。本批落地该计划 fix-01 的 ①–⑨，
> 并把已冻结的补偿 Lua v2 契约接入生产调用链。fix-02 / fix-03 未包含在本批。

## 1. 实现范围

| 计划项 | 实现 |
|--------|------|
| ① 登记表 DDL（含 conflict 字段） | `src/main/resources/db/seckill_consistency_core.sql` + `SeckillReconcileLog` / Mapper / Service |
| ② 同人同券唯一约束 DDL | 同文件第 2–3 段（含存量重复核查；需人工执行） |
| ③ 补偿 Lua 重写 | `seckill_compensate.lua`（生产唯一脚本；历史 v1 已删除；rc 0–5、零写入校验） |
| ④ Job 三通道 | `SeckillReconciliationJob`（ZSET / 登记表 / SCAN 孤儿；租约矩阵；预算；回填；不再无条件 ZREM） |
| ⑤ Consumer 全决策表 | `SeckillOrderConsumer`（SUCCESS 门禁、CANCELLED 持久凭证、ORDERED 以 DB 为准、缺失/未知登记先行、冲突隔离、MANUAL ACK 前提） |
| ⑥ 回查弃投前保全 | `SeckillOrderTransactionListener#checkLocalTransaction` |
| ⑦ 删除 Java 补偿 | `VoucherOrderServiceImpl#compensateRedisStock` 已删除 |
| ⑧ `createVoucherOrder` 加固 | 同事务门闩 LANDED、save 返回值、DuplicateKeyException 二分、异常分类 |
| ⑨ 清扫工具 | `SeckillLegacySweepTool`（只回填事实/导入 MANUAL，绝不自动补偿） |

## 2. 补偿工作流（S1–S6）

```
S1 ensure-row   INSERT PENDING（已存在则读）；身份冲突→MANUAL/冲突记账；DB 异常→本轮放弃
S2 claim        UPDATE ... SET state='CANCELLING' WHERE state='PENDING' AND attempt<预算
S3 Lua          seckill_compensate.lua；校验全部前置，非 0 码零写入
S4 finalize     条件写 CANCELLED / LANDED / MANUAL（affected=0 → 迟到执行者冲突记账）
S5 ZREM         rc=0 脚本内完成；终态/rc=1 幂等清理
S6 ACK          仅事实已持久（CANCELLED/LANDED/MANUAL/NOOP/CONFLICT）才 ACK
```

## 3. 状态与并发保护

- 登记行状态：`PENDING / CANCELLING / LANDED / CANCELLED / NOOP / MANUAL`；
  后四者为终态，自动路径不得覆盖。
- **门闩**：Consumer 在订单事务内 `INSERT LANDED` 或 `PENDING→LANDED` 条件更新；
  Job 在调 Lua 前 `PENDING→CANCELLING`。两者在同一主键行上由 InnoDB 条件更新/
  唯一键串行化，恰一方获胜。终态行保留原样，只增记 `conflict_count`。
- **认领租约**：`claim_time` 超过 5 分钟的 CANCELLING 由通道一/二按五态矩阵处置：
  `tx=CANCELLED→CANCELLED`；`SUCCESS→MANUAL`；缺失/未知→MANUAL(LEASE_LOST_EVIDENCE)；
  Redis 读失败→本轮跳过、不改状态。
- **调用歧义**：Lua 超时/异常/null → 重读 status；仅 CANCELLED 确认终态，其他一律
  MANUAL（禁止自动重放，避免二次 INCRBY）。
- **预算**：每次认领 `attempt_count+1`；达到 5 次条件转 MANUAL。
- **身份冲突**：终态行保留 + 冲突字段；非终态行条件转 MANUAL(CONFLICT)。

## 4. 需要手动执行的 DDL

`src/main/resources/db/seckill_consistency_core.sql`，逐段执行：

1. `CREATE TABLE seckill_reconcile_log`（幂等）；
2. 存量同人同券重复核查（必须 0 行）；
3. 确认无重复后执行 `ALTER TABLE tb_voucher_order ADD UNIQUE KEY uk_user_voucher`；
4. 人工待办查询（`state='MANUAL'` / `conflict_count>0`）。

应用启动不会自动执行该脚本，也不修改 `hmdp.sql` 的全量重建脚本。

## 5. 验证结果

环境：JDK 17（JDK 21 因项目锁定的 Lombok 1.18.20 无法编译，见 §7）；MySQL/Redis
业务实例未运行；`redis-server` 可执行文件不存在。

命令：

```bash
mvn -o test -Dtest='SeckillOrderConsumerTest,SeckillReconcileServiceImplTest,SeckillCompensationServiceTest,SeckillOrderTransactionListenerTest,SeckillReconciliationJobTest,SeckillLegacySweepToolTest,VoucherOrderServiceImplTest,SeckillCompensateLuaTest,CacheEvictionFallbackExecutionTest,CacheEvictionTransactionTest,CacheEvictionProducerTest,MultiLevelCacheServiceImplTest,MultiLevelCacheServiceImplLockTest'
```

结果：`Tests run: 158, Failures: 0, Errors: 0, Skipped: 1`，`BUILD SUCCESS`。

- 缓存回归 50/50（1+9+3+11+26）。
- `SeckillOrderConsumerTest` 32/32。
- `SeckillReconcileServiceImplTest` 20/20。
- `SeckillCompensationServiceTest` 22/22。
- `SeckillOrderTransactionListenerTest` 8/8。
- `SeckillReconciliationJobTest` 20/20。
- `SeckillLegacySweepToolTest` 3/3。
- `VoucherOrderServiceImplTest` 2/2（Mockito 顺序/前置条件验证）。
- `SeckillCompensateLuaTest` 1 skipped（整类 @BeforeAll assumption：无 redis-server）。

未执行：

- 真实 Redis 上的 16 个 Lua 冻结用例（无 `redis-server`）。
- 真实 MySQL 的 T7（门闩并发、事务连带、唯一约束并发、结构核对）；MySQL 未运行。
- **Fix 1 的真实事务边界验证**：`persistConflictAfterRollback` 的 `REQUIRES_NEW`
  是否在真实 InnoDB/Spring 代理下独立提交，未在隔离 MySQL 上实证；Mockito 测试只证明
  分支与调用顺序，不证明事务持久性。
- T3/T6/T8 等需要真实 Broker/Spring 上下文/隔离环境的集成验收。
- `HmDianPingApplicationTests`（`@SpringBootTest`，需要真实 MySQL/Redis，未运行）。

## 5.1 最终评审修复（本轮）

### Fix 1：冲突证据曾随订单事务回滚丢失

- **问题**：`declareLanding` 在订单事务内调用 `recordIdentityConflict` 后抛
  `CONFLICT`；订单事务回滚会连带撤销冲突写入，而 Consumer 原先直接 ACK。
- **修复**：`declareLanding` 身份冲突时**只抛异常**，异常携带 `conflictNote`；
  Consumer 在事务代理回滚后调用 `persistConflictAfterRollback`（独立 Bean 方法，
  `REQUIRES_NEW`），成功持久化后才 ACK。持久化返回 false 或抛异常 → 抛出重投。
  终态行保持原样；`GATE_BLOCKED/GATE_MANUAL/DUPLICATE/STOCK` 分支不变；
  `declareLanding` 不再写冲突，避免重复计数。
- **测试**：`declareLanding_identityMismatch_throwsWithNote_withoutWritingInsideOrderTransaction`、
  `persistConflictAfterRollback_*`（open/terminal/missing/异常）、Consumer 的
  `gateConflict_persistsEvidenceAfterRollback_thenAcks` /
  `gateConflict_evidenceNotPersisted_throwsRetry_noAck` /
  `gateConflict_persistenceThrows_throwsRetry_noAck`、`VoucherOrderServiceImplTest`。

### Fix 2：未检查 LANDED 条件更新的返回值

- **问题**：`SeckillCompensationService#compensate` 与 `SeckillReconciliationJob#processPending`
  忽略 `markLandedFromOpen` 的 false，随后仍删除 ZSET/报告 LANDED，可能掩盖并发进入
  CANCELLED/MANUAL 的事实。
- **修复**：新增 `confirmLandedFromDb`（两个组件各自实现，保持局部改动）：
  仅 CAS 成功或重读确认 LANDED 才返回 LANDED；终态非 LANDED → 持久记录冲突、
  **保留 ZSET**、返回 CONFLICT；未终结态/重读失败/冲突记账失败 → RETRY_LATER，
  同样不删索引。Job 的 `handleDbOrderExists` 同步采用该检查。
- **测试**：Compensation 的 `dbOrder_casFalse_reread*`、`dbOrder_rereadThrows`、
  `dbOrder_conflictWriteFails`；Job 的 `channelOne_dbOrderCasFalse_*`、
  `channelTwo_dbOrderCasFalse_*`。

## 6. 边界与已知限制

- **fix-02 未做**：`seckill.lua` 写前校验/活动窗口、入口查询窗口参数、监听器 rc3/4/5
  适配、无效 RocketMQ yaml 项的删除/显式 `maxReconsumeTimes` 均未实现。本批只在
  `application.yaml` 中标注这些配置无效，不改变运行行为。
- **fix-03 未做**：入口受理语义、订单结果查询接口、库存初始化 afterCommit 未实现；
  发送异常仍返回失败（仅删除“什么都没发生”的错误注释）。
- **通道二无 5 分钟窗口**：listener 创建的 PENDING 立即可被通道二认领；若消息仍在
  在途，门闩保证取消方获胜，但会牺牲一次本可正常落库的订单（用户可重试）。这是
  持久发现入口的预期取舍。
- **通道三内存收集**：SCAN 结果先收集到内存再逐条处理，受 tx TTL 86400s 的键量约束；
  低频巡检，规模增长后应改为流式分批。
- **Hash 缺失且无 createTime 的孤儿**：通道三不自动处置（无法证明已过窗），保留至 TTL。
- **唯一约束与库存上界**：DDL 与参数已交付，但业务库执行/存量清理属独立运维授权。
- **门闩正确性依赖 InnoDB 行锁**：单元测试只验证分支；真实并发行为仍需 T7 实证。
- **冲突证据独立事务未实证**：Fix 1 的 `REQUIRES_NEW` 依赖 Spring 代理生效（Consumer
  跨 Bean 调用）；真实提交/回滚边界未在 MySQL 上验证。若未来在同类内部自调用该方法，
  注解不会生效，必须保持跨 Bean 调用。
- **历史数据**：清扫工具不自动补偿；旧版部分补偿（INCRBY-only）无法与新预扣区分，
  只能人工核对。

## 7. 构建与清理备注

- 默认 `JAVA_HOME` 为 JDK 21 时编译失败（Lombok 1.18.20 不支持 JDK 21）。本次使用
  JDK 17 完成验证。若要支持 JDK 21，可将 `lombok.version` 提升到 1.18.30（需单独审批）。
- 已删除：历史 v1 `seckill_compensate.lua` 内容（由生产版覆盖）、
  `seckill_compensate_v2.lua` 文件（合并为规范文件名）、`VoucherOrderServiceImpl#compensateRedisStock`、
  `aspectjweaver` 依赖与无实际切面的 `@EnableAspectJAutoProxy`、冗余的
  `spring-boot-starter-data-redis` 声明。
- 已删除构建/运行产物：`gc.log*`、`logs/`、`rocketmq/stderr.log`、
  `rocketmq/stdout.log`（均在 `.gitignore` 覆盖范围或纯日志）。
- 未删除（需用户确认）：未跟踪的 `rocketmq/rocketmq-*` 示例模块、`docs/garbage/`、
  `review-ready.json`。这些不属于构建产物，且可能是用户保留的工作资料。
- 完整清理清单与验证见 `docs/repository-cleanup-report.md`。
