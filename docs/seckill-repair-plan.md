# 秒杀链路修复设计与测试计划（seckill-plan-01-r4·独立完整版）

> 批次：`seckill-plan-01-r4`（计划批，零代码变更）。基线 `507170d`。
> 本版为独立可执行的完整方案，整合此前各轮已接受的修正（补偿前持久登记、同单数据库条件更新协调、同人同券唯一约束、歧义隔离、终态不覆盖、历史不确定记录隔离、查询逐分支归属校验），删除修订历史式重复，保留最终方案与真实边界。
> 原则：实习项目，简单、可靠、可解释。只保留可验证的性质；边界三分法见 §11。
> DDL 脚本与隔离测试准备为实现批交付物；实际业务库执行是另行授权的运维操作，不混入本计划审批。

---

## 1. 范围与证据效力

### 1.1 核查范围

入口 `VoucherOrderController/VoucherOrderServiceImpl.seckillVoucher` → 事务消息 `SeckillOrderTransactionListener`（`seckill.lua` 预扣）→ `SeckillOrderConsumer`（落库 `createVoucherOrder` + `compensateRedisStock`）→ `SeckillReconciliationJob`（`seckill_compensate.lua` 补偿）→ 仓库 DDL `hmdp.sql`；配置 `application.yaml`/`RocketMQConfig`；依赖 `rocketmq-spring-boot-starter 2.2.3`。

### 1.2 证据效力声明

| 事实 | 取证方式 | 效力边界 |
|------|----------|----------|
| `application.yaml:35` `max-check-times` 无绑定字段；`:38-43` consumer 三项（含 `max-reconsume-times: 3`）整体无效 | javap 反编译本机仓库 `rocketmq-spring-boot-2.2.3.jar`：`RocketMQProperties$Producer` 无 `maxCheckTimes`；不存在 `RocketMQProperties$Consumer` 类 | 确证（配置无效）。实际回查上限（Broker `transactionCheckMax`）、消费重试实际次数/退避**均未验证**；本方案设计不依赖任何重试/回查上界 |
| 发送超时不能证明 Lua 未执行 | `sendMessageInTransaction` 结构：半消息持久化 → `executeLocalTransaction`；`send-message-timeout: 3000` 是整链超时 | 确证（结构推理）。调用结果永远不能替代状态证据 |
| Redis Lua：执行期间不被其他客户端插入 | Redis 单线程执行模型 | 仅并发原子性成立；**失败行为不构成"全有或全无"断言**（§7.3） |
| 仓库 DDL 无 `UNIQUE(user_id,voucher_id)` | `hmdp.sql:1265-1278` 仅主键 | 确证（仓库）。实际库结构未验证，加约束前须核查存量 |

---

## 2. 问题证据表

| # | 问题 | 位置 | 后果 |
|---|------|------|------|
| 1 | Consumer 防碰撞仅拦 `CANCELLED`；status 缺失/读异常放行落库 | SeckillOrderConsumer.java:99-112 | 已补偿订单复活落库 |
| 2 | Job 先删 >15min 索引不看 DB；Hash 缺失即删索引不查 DB | SeckillReconciliationJob.java:90-95, 119-125 | 任务静默消失、泄漏失去发现渠道 |
| 3 | 取消凭证仅 600s；凭证过期后迟到消息复活 | seckill_compensate.lua:27 | 复活落库 |
| 4 | 补偿 Lua 无状态前置；Job 忽略返回值；双实例重复补偿 | seckill_compensate.lua:19-30；Job:181-186 | Redis 库存净增 |
| 5 | Java 补偿五命令非原子、吞异常、消息仍 ACK | VoucherOrderServiceImpl.java:139-152, 117-119；Consumer:122-124 | 部分失败被掩盖后仍 ACK |
| 6 | 入口与 Lua 均无活动时间校验 | VoucherOrderServiceImpl.java:51-93；seckill.lua:24-32 | 窗口外可秒杀 |
| 7 | 库存 key 缺失/类型错→Lua 中途报错→UNKNOW→ok(orderId) 假成功；写前无类型/整数校验（`tonumber>0` 不充分："3.5"过检后 INCRBY 报错） | seckill.lua:25,35；Listener:138-144；VoucherOrderServiceImpl:90-92 | 假成功、部分写入无发现渠道 |
| 8 | 库存初始化在 DB 事务内不随回滚 | VoucherServiceImpl.java:152-155 | 幻影券库存 key 残留 |
| 9 | COMMIT/UNKNOW 均返回 ok(orderId)；SUCCESS 仅=预扣成功；无结果查询 | VoucherOrderServiceImpl.java:82-92；Controller:27-31 | 前端误当成功凭证 |
| 10 | 发送超时注释断言"什么都没发生"不成立 | VoucherOrderServiceImpl.java:72-79 | 用户被告知失败但订单照常落库 |
| 11 | 仓库 DDL 无同人同券唯一约束；注释"主键唯一=终极防线"只防同 orderId 重放 | hmdp.sql:1277；Consumer:34 | Redis 防重数据丢失时 DB 无兜底 |
| 12 | 消费重试耗尽进 DLQ 后无处理者 | 全仓 | 未落库订单仅靠对账；DLQ 保留策略未验证 |

---

## 3. 数据模型与状态机

### 3.1 三处存储

| 存储 | 内容 | 角色 |
|------|------|------|
| `seckill:tx:{orderId}` Hash（Redis） | `voucherId, userId, status, createTime` | 预扣事实的快速证据（回查/Consumer O(1) 判定）；TTL 900s→**86400s**（优化，非正确性依赖） |
| `seckill:tx:zset`（Redis，score=创建秒） | member=orderId | 待对账任务索引；无 TTL，仅被证实后的清理删除 |
| `seckill_reconcile_log`（**DB 表，fix-01 交付 DDL 脚本**） | `order_id PK, user_id, voucher_id, state, source, claim_time, attempt_count, next_retry_at, last_error, conflict_count, last_conflict_note, create_time, update_time` | 持久任务登记 + 落库/取消门闩 + 冲突记录。无 TTL、跨停机、可 SQL 查询 |

### 3.2 tx Hash 提示状态（存储值沿用，零迁移）

| 存储值 | 语义（严格） | 写入者 |
|--------|--------------|--------|
| `SUCCESS` | 仅 Redis 预扣成功，DB 未确认 | `seckill.lua` 原子写入 |
| `ORDERED` | **缓存提示**：登记行 LANDED 的镜像。DB 无订单时此值无效→冲突处理 | Consumer 落库提交后尽力写（失败无碍） |
| `CANCELLED` | **仅取消事实**：Redis 已回滚。不携带"已落库"含义 | `seckill_compensate.lua` 唯一写入点（前置校验后原子写入） |

### 3.3 登记行状态机（唯一权威表；所有推进用条件更新，不用无守卫 upsert）

| state | 含义 | 写入者 | 允许的自动转换 | 终态 |
|-------|------|--------|----------------|------|
| `PENDING` | 未决任务，无主 | Job 补偿意图先行 / Consumer 无正面证据到达 / 回查弃投前保全 | →`LANDED`（Consumer 事务内声明）；→`CANCELLING`（补偿认领）；→`MANUAL`（条件更新 `WHERE state='PENDING'`：预算耗尽/冲突） | 否 |
| `CANCELLING` | 补偿执行中（`claim_time` 为租约） | 认领者 | →`CANCELLED`（rc∈{0,1} 或终态读证实）；→`PENDING`（rc=3 释放认领，退避重试）；→`MANUAL`（条件更新 `WHERE state='CANCELLING'`：歧义/rc=4/rc=5/租约过期且 tx∈{SUCCESS,缺失,未知}） | 否 |
| `LANDED` | 落库事实（与订单同事务写入，原子） | Consumer 事务 | 无 | 是 |
| `CANCELLED` | 取消事实（Lua rc∈{0,1} 后写入） | 认领者 | 无 | 是 |
| `NOOP` | 人工证实无需动作 | 仅人工 | 无 | 是 |
| `MANUAL` | 人工队列（疑似部分写入/证据缺失/冲突/预算耗尽） | 自动路径或人工 | **无自动解封**；仅人工→`CANCELLED`/`NOOP` | 是 |

**守卫规则：**
- 终态（`LANDED/CANCELLED/NOOP/MANUAL`）不可被任何自动写入覆盖，包括迟到执行者的终态补写（§4.2）。
- **终态身份冲突**：新输入（消息/ensure-row 参数）与既有终态行 `user_id/voucher_id` 不一致 → **保留终态行原样**（已证实事实不被异常输入改写，包括不改成 MANUAL）；写 `conflict_count/last_conflict_note`（含原输入摘要）+ 告警；本单处理终止。
- **非终态身份冲突**：与 PENDING/CANCELLING 行冲突 → 条件更新转 `MANUAL(source=CONFLICT)`。
- MANUAL 无自动解封：通道二不扫 MANUAL；补偿入口见 MANUAL → 跳过动作。

### 3.4 冲突处理（矛盾证据的统一出口）

观测到与 §3.2/§3.3 转换表矛盾的组合（tx=ORDERED 但 DB 无单；tx=CANCELLED 但 DB 有单；登记行 LANDED 但 DB 无单；补偿 rc=2 但 Double Check 无单等）→ 不落库、不补偿、不删证据、不宣称完成；非终态行条件转 `MANUAL(source=CONFLICT)`，终态行保留+冲突字段+告警。禁止用任何单一状态值"解释"矛盾。

---

## 4. 补偿时序规范与崩溃归属

### 4.1 标准时序（Job 通道与 Consumer 的 STOCK:/DUPLICATE:/异单重复路径共用）

```
S1 登记先行   ensure-row：INSERT（已存在则读）；无 PENDING 行则建 PENDING（含 user/voucher）。
             登记失败（DB 异常）→ 本轮放弃：不调 Lua、不动 ZSET、（Consumer）不 ACK，抛出/留待下轮。
             ZSET 条目保留是"未登记任务"的存续载体。
S2 认领       条件更新 PENDING→CANCELLING（WHERE state='PENDING'；affected=1 才继续；affected=0→按现值分流：LANDED→跳过+ZREM；CANCELLED→跳过+ZREM；MANUAL→跳过；CANCELLING→让位）
S3 Redis 补偿 调 seckill_compensate.lua（写前校验+返回码 §6/§7）
S4 终态落地   条件写入：UPDATE ... SET state='CANCELLED' WHERE order_id=? AND state IN ('PENDING','CANCELLING')，按 rc 分派（§6.1）
S5 索引清理   ZREM（幂等；rc=0 时脚本内已做）
S6 ACK/终结   Consumer 语境最后 ACK；Job 语境任务终结
```

**每一步崩溃后的发现者：**

| 崩溃点 | 遗留 | 发现者与结局 |
|--------|------|--------------|
| S1 前 | ZSET 条目 | 下一轮通道一重来 |
| S1 后、S2 前 | PENDING 行 + ZSET 条目 | 通道一/二：PENDING→重新认领，幂等 |
| S2 后、S3 前 | CANCELLING 行（租约） | 通道二租约检查（§5.3 矩阵） |
| S3 调用歧义（超时/异常） | status=CANCELLED 或 SUCCESS | 立即重读 status：CANCELLED→S4 终态；SUCCESS→**MANUAL（疑似部分写入，禁止重放）**；读失败→MANUAL（注记歧义） |
| S3 后、S4 前（进程崩溃） | 同上 | 通道二租约过期检查：CANCELLED→终态；SUCCESS→MANUAL |
| S4 后、S5 前 | 终态行 + ZSET 残留 | 通道一/Consumer 幂等 ZREM |
| S5 后、S6 前 | 全部落定 | 无残留；消息重投走幂等路径 |

指定场景"Lua 成功且 ZREM、写登记前崩溃、CANCELLED 凭证过期"：在该时序下**不存在**——S2 认领先于 S3，登记行在 Lua 之前已持久化为 CANCELLING；崩溃后登记行仍在（DB 无 TTL），通道二按 §5.3 矩阵处置。取消事实的持久载体是登记行，凭证 TTL 与正确性脱钩。

### 4.2 迟到执行者（租约过期≠远端操作已停止）

原执行者在租约过期、任务进 MANUAL 后恢复并完成 Lua：其 S4 条件终态写入 affected=0（行已非可写态）→ **不重试、不改写行**，写 `conflict_count/last_conflict_note`（记录"LUA_RC=x 已执行但行已非可写态"）+ 告警。Redis 侧事实（补偿已发生）真实存在，登记侧只增记冲突；人工以最新状态证据裁决（读到 tx=CANCELLED 终态即可关闭为 CANCELLED）。

### 4.3 MANUAL 的 ACK 前提

Consumer 语境"行=MANUAL → ACK"的前提是 MANUAL 转换**已持久保存**。保存失败（DB 异常）→ **不 ACK**，抛出重投——重投消息是保存失败期间的任务载体；后续投递重试保存，成功后才 ACK。

### 4.4 登记覆盖清单（如实划分）

| 类别 | 保障 |
|------|------|
| 一切成功落库的订单 | LANDED 行与订单同事务，原子 |
| 一切进入补偿流程的任务 | S1 登记先行；登记失败不允许继续 |
| 一切"无正面证据到达 Consumer"的消息 | Consumer 建行后再决定重投 |
| 回查弃投前的保全 | 回查先建行，写失败返回 UNKNOW 不弃投 |
| 一切冲突/疑似部分写入/预算耗尽 | MANUAL 行 |
| **仅有 Redis 证据的窗口** | **Lua 成功后→Consumer 事务开始前**（正常路径在途段）：证据=tx Hash + ZSET + Broker 消息。该窗口**没有登记行**——兜底是通道一发现后补登记（S1）或消息重投。三者皆失→§11"本轮不覆盖"。**本方案不声称"所有消息已持久接管"** |

---

## 5. 统一决策表

### 5.1 Consumer（收到可见消息；持 `lock:order:{userId}`，锁仅为优化，正确性见 §6.4）

| 观测（锁内顺序） | 决策 | ACK |
|------------------|------|-----|
| 消息体解析失败 | ERROR 日志（无可登记字段） | 是 |
| `getById(orderId)` 命中 | 幂等跳过 | 是 |
| 锁获取失败 | 抛出重投 | 否 |
| `HGETALL tx`：status=SUCCESS 且 Hash 的 userId/voucherId 与消息一致 | `createVoucherOrder`（含门闩声明，§6.4）：成功→提交后尽力 HSET ORDERED；门闩见 CANCELLED/CANCELLING→回滚订单（GATE_BLOCKED）；门闩见 MANUAL→回滚订单（GATE_MANUAL） | 成功与 GATE_* 均 ACK |
| tx：CANCELLED | 跳过落盘；幂等 ZREM；登记行无则补写 CANCELLED 行（幂等，补持久凭证） | 是 |
| tx：ORDERED（提示） | **以 DB 为准**：getById 命中→幂等；未命中→矛盾→冲突处理（§3.4） | 仅 DB 证实后 |
| tx：缺失/未知值 | 查登记行：CANCELLED→ACK；LANDED→按 DB 核实后 ACK/冲突；其他或无行→ensure-row PENDING→抛出重投 | 仅前两者 |
| tx 身份字段与消息不一致 | **不落库**；冲突处理 | 是（挂起交人工） |
| Redis 读异常 | 抛出重投（废除现 catch-放行，:108-112） | 否 |
| `createVoucherOrder`：DUPLICATE（count 查得同人同券已存在） | 补偿本单预扣：走 §4.1 时序；登记失败→抛出不补偿 | 行终态 CANCELLED 后 ACK；PENDING 重试期不 ACK；行=MANUAL 且已持久→ACK 交人工 |
| `createVoucherOrder`：STOCK（乐观锁失败） | 同上（**替换 `compensateRedisStock`**，删除 :139-152） | 同上；**补偿未完成不 ACK** |
| `createVoucherOrder`：save 返回 false / DB 异常 | 抛出重投（订单未写、预扣保留，重投后正常完成） | 否 |
| `createVoucherOrder`：DuplicateKeyException | **二分类**（§6.4）：getById 命中=同单重放→ACK；未命中且 count>0=异单重复→本单预扣走补偿时序（S1–S6） | 同单重放 ACK；异单重复按补偿时序 |
| 补偿调用歧义（§4.1 S3） | SUCCESS→MANUAL（持久后）→ACK 交人工；保存失败→不 ACK | 视保存结果 |
| 补偿入口见行=MANUAL | 跳过动作；**仅当 MANUAL 已持久**才 ACK（§4.3） | 视保存结果 |

### 5.2 事务回查 `checkLocalTransaction`

| 观测 | 决策 | 依据 |
|------|------|------|
| status=SUCCESS | COMMIT | 预扣正面证据 |
| status=ORDERED（提示） | COMMIT | 投递后 Consumer 以 DB 核实兜底 |
| status=CANCELLED | ROLLBACK | 取消事实 |
| Hash 缺失/未知 | **先 ensure-row PENDING（保全 orderId/userId/voucherId），成功后 ROLLBACK**；登记写入失败→**返回 UNKNOW**（不弃投，下轮回查重试保全） | 弃投=投递策略；**放弃唯一消息载体前必须完成证据保全**。不宣称"缺失=可恢复的确定失败"——保全后的任务仍可能终结于 MANUAL |
| Redis 异常 | UNKNOW | 不可判定 |

回查耗尽（次数/间隔未验证，§1.2）：Broker 丢弃半消息，投递通道终点；责任转移到对账通道（已保全的登记行 + ZSET + 巡检）。耗尽不是恢复方案。

### 5.3 对账 Job（每 10 分钟，窗口 >5min；三通道）

**通道一：ZSET 扫描**（`ZRANGEBYSCORE 0..now-300`；批量预查登记表与 DB）：

| 观测 | 处置 |
|------|------|
| 行=LANDED 或 DB 有单 | 尽力 HSET ORDERED 提示；ZREM；（行缺失则回填 LANDED） |
| 行=CANCELLED | ZREM |
| 行=PENDING | 持锁→锁内 Double Check DB→有单→条件转 LANDED+ZREM；无单→S2 认领→§4.1 时序 |
| 行=CANCELLING | 租约检查（见下矩阵） |
| 行=MANUAL | 跳过 |
| 行不存在/Hash 缺失+DB 有单 | 回填 LANDED + ZREM |
| **Hash 缺失 + DB 无单** | **禁止 ZREM**；ensure-row MANUAL(source=JOB_HASH_LOST)（仅有 orderId）；条目保留在 ZSET，后续遇 MANUAL 跳过。不自动补偿（参数不可得且不可证伪部分补偿） |
| Hash 状态值未知 | 同上 |
| Redis 异常 | 本轮跳过 + 计数告警 |

**通道二：登记表扫描**（`state='PENDING' AND next_retry_at<=now`，及 CANCELLING 租约检查）：独立于 Redis 的持久发现入口——Job 停机任意时长后恢复直接续作。PENDING→同通道一无单分支（锁、认领、Lua）；attempt_count 超预算→条件转 MANUAL；CANCELLING→租约矩阵。

**通道三：前缀 SCAN 巡检**（`SCAN MATCH seckill:tx:* COUNT 500`，低频）：发现"Hash 在而索引缺"的孤儿（旧版部分写入遗留）；按通道一同规则处置；fix-02 写前校验上线后应趋零，留作回归哨兵。

**CANCELLING 租约过期矩阵（通道一/二共用）：**

| 租约过期时读取 tx | 处置 | 依据 |
|-------------------|------|------|
| `CANCELLED` | 条件更新行→CANCELLED，ZREM | 终态证实补偿完整（§6.3 P1） |
| `SUCCESS` | 条件更新→MANUAL | 认领者崩溃点不可分类：可能未发送（安全）也可能部分写入（危险），不可验证→隔离 |
| **缺失（Hash 过期）** | 条件更新→**MANUAL(source=LEASE_LOST_EVIDENCE)** | 取消 Hash 已过期且登记仅 CANCELLING：**只能保留未决证据，不能断言补偿完成**（完整/未发生/部分发生三者不可证） |
| 未知值 | 同上→MANUAL | 同上 |
| **Redis 读失败** | **本轮跳过，不改状态** | 自身读失败不是任务的新事实；行保持 CANCELLING，下轮重试；Redis 长期不可用则行滞留 CANCELLING=未决证据持续保留（正确行为） |

---

## 6. 补偿契约与并发协调

### 6.1 返回码与 Java 分支（两入口唯一实现；Job 与 Consumer 同批切换，删除 `compensateRedisStock`）

| rc | 事实 | Java 分支 |
|----|------|-----------|
| 0 | **本次补偿**（调用前 status=SUCCESS 且指纹完整；已执行 INCRBY/SREM/HSET CANCELLED/ZREM） | 条件终态 CANCELLED（§4.1 S4）；Consumer→ACK；Job→终结 |
| 1 | **已取消**（调用前已 CANCELLED：先前完整补偿，可能为响应丢失的成功） | 条件终态 CANCELLED；幂等 ZREM；**绝不重复 INCRBY** |
| 2 | **已落库**（调用前 status=ORDERED） | 核 DB：有单→LANDED+ZREM；无单→矛盾→冲突处理 |
| 3 | **无证据**（Hash 缺失/状态未知） | 释放认领回 PENDING，退避重试；不 ACK 不终结；不得盲补偿 |
| 4 | **参数/类型/身份异常** | 条件转 MANUAL + 告警 |
| 5 | **扣减指纹不完整**（status=SUCCESS 但 SISMEMBER=0） | 条件转 MANUAL + 告警（疑似部分补偿或数据丢失） |

识别：以 orderId 为主键，调用方必须传 orderId，禁止按 userId+voucherId 模糊补偿。锁边界：先取 `lock:order:{userId}`（Consumer 已持则复用）→ 锁内 DB Double Check → 调 Lua；Lua 前置校验为锁失效时的第二道闸。

### 6.2 重放命题（三条，不合并；超时后为何重调安全/不安全的完整答案）

- **P1（成立）完整成功+响应丢失**：脚本完整执行过→status=CANCELLED（终态）→重放被前置拦截→rc=1 零写入。终态幂等重放安全。*前提：终态只能由读取证实，不能由"上次应该成功了"推断。*
- **P2（成立）调用未达 Redis**（连接拒绝/未发送）：无任何效果→重放=首次执行→rc=0。安全。
- **P3（不成立→隔离）疑似部分写入**：运行时错误/Redis 故障可能保留部分写入；"INCRBY 已执行而 status 仍 SUCCESS"的组合**不可验证**（库存无基线）。此类一律 MANUAL，**禁止自动重放**（重放会二次 INCRBY）。检测=调用歧义（§4.1 S3）与 rc=5 指纹；二者只是**疑似信号**，不构成排除（能力边界见 §7.3）。

### 6.3 落库/取消串行化：登记表门闩（同单协调）

**无门闩故障时序**：Consumer 读 tx=SUCCESS→长暂停→锁租约到期→Job 认领补偿（stock+1, tx=CANCELLED）→Consumer 恢复提交 DB→**DB 有单+Redis 已补偿**。Lua 无法阻止最后一步。

**门闩**：登记行 PK=orderId；`LANDED`（落库声明）由 Consumer **在 createVoucherOrder 同一 DB 事务内**写入；`CANCELLING`（取消认领）由 Job 调 Lua 前条件更新写入。InnoDB 单行锁使两者**恰好一方获胜**：

| 门闩观测 | Consumer 侧 | Job 侧 |
|----------|-------------|--------|
| 行=CANCELLED/CANCELLING | 门闩拒绝→回滚订单（GATE_BLOCKED）→ACK | 已获胜→执行 Lua |
| 行=LANDED（已提交） | 本方写入→继续插单 | 认领 affected=0→读行确认→跳过补偿，仅 ZREM |
| 行=LANDED（未提交，Consumer 事务进行中） | — | 认领在行锁上等待→Consumer 提交后得到冲突→读行=LANDED→跳过 |
| 行=PENDING | 条件转 LANDED 后继续 | 条件认领 CANCELLING 后继续 |

逐拍重演：T4 落库以门闩写 LANDED 为前提；T3 已置 CANCELLING→Consumer 恢复后门闩拒绝。反向则 T3 认领 affected=0→跳过。**两种交错都不产生"DB 有单+Redis 已补偿"**。正确性由 InnoDB 单行条件更新原子性保证（标准行为），以 T7 在真实 MySQL 实证；**H2 不作为该行为依据**。锁失效不再是正确性前提。

### 6.4 同单协调与同人同券防重分开

| 竞争 | 串行化点 | 正确性依据 |
|------|----------|-----------|
| 同一 orderId：落库 vs 取消 | 登记行条件更新（门闩） | InnoDB 单行原子性（T7 实证） |
| 不同 orderId，同人同券 | **`tb_voucher_order` 唯一约束 `UNIQUE(user_id,voucher_id)`**（DDL 脚本随 fix-01 交付；加约束前核查存量重复，执行另行授权）+ Lua SISMEMBER（第一道，users 数据完整时决定性）+ count 预检（快速失败） | 数据损坏（users 丢失/迟到消息）时约束决定性拦截 |
| 用户锁 `lock:order:{userId}` | **对两者都只是优化**：降低无效竞争与重投噪音 | — |

**唯一约束冲突二分类与本单预扣**：`DuplicateKeyException` → getById(orderId) 命中=同单重放（幂等 ACK）；未命中且 count(user_id,voucher_id)>0=异单重复：本单订单不得落库，**本单预扣必须回滚**→走补偿时序（S1–S6）→终态后 ACK。users Set 成员是 userId（非按 orderId）：异单重复的补偿 SREM 会移除共享标记——首单已落库后标记缺失不构成超卖风险（约束兜底防第三次下单）；此为保留 Set 的已知残余，如实记录。

---

## 7. Lua 写前校验

### 7.1 预扣脚本 `seckill.lua`（fix-02；任何写操作前完成，校验段只读，失败零写入）

| 校验 | 失败码 |
|------|--------|
| stock 键存在且 TYPE=string | 4 |
| stock 值为整数字符串（`^%-?%d+$`，拒绝 "3.5"/"1e2"/超 int）且 >0 | 4 / 1 |
| users 键类型 ∈ {none,set}；tx ∈ {none,hash}；zset ∈ {none,zset} | 4 |
| tx 已存在→身份核对：字段与 ARGV 全同→rc=5（同 orderId 已预扣→Java 返回 UNKNOW，交回查按既有 status 裁决）；不一致→rc=4 | 5 / 4 |
| txTtl 为正整数；nowTimestamp 为正整数 | 4 |
| 活动窗口：ARGV 传入 begin/end（秒），now∈[begin,end]（参数提供方=入口查询 `tb_seckill_voucher`，**与 Lua 校验同批**） | 3 |

返回码：0=成功；1=库存不足；2=重复下单；3=窗口外；4=类型/参数/身份异常（→Java ROLLBACK+明确文案，不再走 UNKNOW 假成功）；5=同主已预扣（→UNKNOW）。

### 7.2 补偿脚本 `seckill_compensate.lua`（fix-01；重写替换 :19-30）

写前校验（全部只读，失败零写入）：orderId/userId/voucherId 非空数字格式；stock=string+整数字符串+**上界检查（stock<MAX 使 INCRBY +1 不溢出）**；users=set；tx=hash 且 status=SUCCESS；**指纹 SISMEMBER(users,userId)=1**（不满足→rc=5）；zset=zset；**cancelTtl 参数为正整数且在配置上界内**。写序列：INCRBY→SREM→HSET status=CANCELLED（+EXPIRE cancelTtl）→ZREM。**类型正确不推出数值安全**：整数格式、范围、TTL 参数三项缺一不可，运行时数据错误在校验段拦截。

### 7.3 原子性与不确定性（诚实清单）

| 性质 | 结论 | 边界 |
|------|------|------|
| 并发原子性 | 成立 | 单线程执行模型；其他客户端不可见中间态。**不据此推断失败行为** |
| 运行时错误回滚此前写入 | **不回滚** | 官方语义；写前校验把触发面压缩到基础设施级（OOM/故障），**不等于零** |
| 崩溃/持久化恢复 | **不承诺全有或全无** | 取决于 AOF/RDB 配置（未验证）。按"可能部分写入"处理：歧义/rc=5/租约过期且 SUCCESS→隔离 MANUAL |
| 指纹前置能力边界 | 见下表 | 纵深防御之一，**不是部分写入的排除证明** |

| 场景 | 指纹（SUCCESS 且 SISMEMBER=1）能否识别 |
|------|----------------------------------------|
| 完整补偿后（CANCELLED） | 能（终态拦截 rc=1） |
| 旧版 Java 补偿部分失败：`increment(+1)` 已执行、`SREM` 未执行 | **不能**：表现恰为 SUCCESS+SISMEMBER=1+库存已 +1，与新协议"全新未补偿"不可区分 |
| 旧版部分补偿 {INCRBY+SREM} 均做、HSET 未做 | 能（SISMEMBER=0→rc=5） |

结论：真正防线是协议级——新协议一切补偿必经登记认领（S1/S2），歧义即隔离；**无新协议认领凭证的历史未完成记录一律隔离**（§9），不做自动库存修正。

---

## 8. 受理、查询与初始化

### 8.1 入口受理语义（fix-03）

| 调用结果 | 响应 |
|----------|------|
| Lua rc=1/2/3/4（确定性拒绝） | `fail` + 具体文案（含"活动未开始/已结束""库存未初始化"） |
| ROLLBACK_MESSAGE | `fail`（库存不足或不能重复下单） |
| COMMIT | `{受理中, orderId}`（文案明确"以查询结果为准"） |
| UNKNOW | `{受理中, orderId}` |
| **发送异常（:72-79）** | `{确认中, orderId}`；**删除"什么都没发生"的错误注释** |

### 8.2 发送异常但可能已执行的收敛

orderId 经响应返回，客户端可凭单号查询；归属的可验证载体=tx Hash / 订单行 / 响应本身，不额外落库。收敛路径：半消息 COMMIT→Consumer 落库；ROLLBACK/丢弃→Lua 已执行则由 ZSET/登记通道处置（补偿或 MANUAL），未执行则无任务。查询端各态见 §8.3；"处理中"为未决语义，**不承诺自动终结时限**。用户重试的安全性由预扣防重（SISMEMBER）结构性保证：旧预扣未清则重试被拒，无双重扣减。

### 8.3 查询闭环 `GET /voucher-order/seckill/result/{orderId}`（fix-03 新增）

每分支独立校验归属（订单行 userId / tx.userId / 登记行 userId）；归属不符与不存在返回**同一响应**；每次查询重新校验，**响应（含曾返回的 orderId）不构成服务端可验证的归属凭证**。

**裁决顺序：冲突检测 → DB 订单 → 登记 MANUAL → 登记其他状态 → tx 提示 → 无证据。**

| 事实组合（均已通过归属校验） | 答复 |
|------------------------------|------|
| DB 有订单 + 登记 CANCELLED 或 tx=CANCELLED | **冲突**："状态异常，待核实"（不答复成功；进冲突处理） |
| 登记 LANDED 但 DB 无订单 | **冲突**：同上 |
| DB 有订单（无上述矛盾） | 已下单 |
| 无 DB 订单 + 登记 MANUAL（无论 tx=SUCCESS/CANCELLED/缺失） | **待人工处理**（不被 Redis 提示分支提前答"处理中"） |
| 无 DB 订单 + 登记 PENDING/CANCELLING | 处理中（未决） |
| 无 DB 订单、无登记 + tx=SUCCESS | 处理中（未决） |
| 无 DB 订单、无登记 + tx=CANCELLED | 已取消 |
| 无 DB 订单、无登记 + tx=ORDERED | 冲突（提示无 DB 事实支撑） |
| 全部无证据 | 不存在或无权访问 |

### 8.4 人工待办（MANUAL）四要素

- **存什么**：登记行 MANUAL（order_id, user_id, voucher_id 可得则存, source, attempt_count, last_error, conflict 字段）。
- **在哪发现**：Job 每轮统计输出；SQL 直查 `SELECT * FROM seckill_reconcile_log WHERE state='MANUAL'`——表即工单。
- **谁处理**：人工。材料：DB 订单、登记行、Broker 控制台消息体（含三 ID；半消息已弃投则不可得，source 如实标注）、应用日志。
- **如何终结**：人工核实后——(a) 证实已落库/从未执行（如日志明确 Lua 拒绝且无写入）→ 置 NOOP，清理索引；(b) 需补偿且 **tx 在、status=SUCCESS、无歧义/认领冲突记录** → 执行统一契约脚本（rc 语义照常）→ 置 CANCELLED；(c) Hash 缺失、或有歧义/部分写入/迟到执行冲突嫌疑 → **无法证明→行保留 MANUAL**。本方案**不提供盲加库存操作、不提供伪造 SUCCESS 操作**；取得 userId/voucherId 不足以证明应加库存。

### 8.5 库存初始化（fix-03；唯一自动路径=受控首次发布，其余一律人工）

**反例演算（为什么不做自动恢复）**：
1. 预扣成功（stock-1、SADD、tx Hash、ZSET 全写）→ 消息未消费 → 无 DB 订单、无登记行——正常在途。
2. 库存键此后丢失 → "键缺失+零订单+零登记"全部满足。
3. 若存在以"查不到订单/登记/Redis 记录"为前提的自动补写工具，此场景会以 DB 库存重建，**抹平真实存在的预扣**→用户随后落库→超发。
4. 发布凭证方案同样不成立：SET NX 成功→进程崩溃→INIT_DONE 未写入→凭证永久停在 INIT_PENDING——"INIT_PENDING"只证明"无完成记录"，不证明"从未成功"。**任何以记录缺失或 PENDING 状态为证据的自动补写都被此窗口推翻。**

**r4 边界：**
- **自动初始化仅一处**：`addSeckillVoucher`（VoucherServiceImpl:139-161）中 Redis 写库存（:152-155）移出事务，改为 `TransactionSynchronization.afterCommit` 执行**单次** `SET SECKILL_STOCK_KEY {DB当前stock} NX`——仅覆盖新建活动首次发布（此时键必然不存在：预扣必须先有键，键缺失期间所有预扣被 rc=4 拒绝，故 DB 当前库存即正确值）。与既有展示缓存失效事件（:157-161）互不干扰、各自 try/catch。**不做自动重试**（避免任何"结果不确定后补写"路径；NX 幂等性不足以覆盖键丢失场景的判定）。
- afterCommit 失败：ERROR 日志含 voucherId 与恢复指引；用户侧表现为预扣 rc=4"库存未初始化"（可定位、不产生脏状态）。键缺失期间无预扣可能，状态安全。
- **初始化结果不确定、库存键后来缺失、历史活动：一律不提供自动补写工具**。人工核对流程（文档化，非工具）：停写→审计（SCAN `seckill:tx:*` 按 voucherId 过滤、订单、登记行——辅助项，Hash 有 86400s 保留期边界，非证明）→人工决定写入值→手工执行→记录。风险自担，归 §11"本轮不覆盖"。
- 活动上线前人工核验键存在（GET）作为发布检查项。

---

## 9. 部署切换与历史数据

1. **停旧再启新，禁止混跑**：旧版组件（旧 Job 无条件删索引、旧 Java 补偿无前置、旧 Consumer 缺失放行）任一在线都会破坏新协议不变量（SUCCESS⇒预扣完整未补偿、终态不可覆盖）。
2. **清扫工具（fix-01 交付物；执行属部署运维操作，不操作真实数据）**：扫描 ZSET 与 `SCAN seckill:tx:*`，逐条对 DB 与登记表核对——
   - DB 有单→回填 LANDED + ZREM（事实，安全）；
   - **历史未完成记录（tx=SUCCESS 且 DB 无单）：无法证明源自新协议且未发生歧义（无认领历史、无歧义标记可查）→一律导入 MANUAL，不做自动库存修正**。即使表面满足指纹（SUCCESS+SISMEMBER=1，§7.3 反例）也不得判为可自动补偿。仅新协议内已认领（CANCELLING 有认领者）的条目可走自动补偿；
   - 矛盾样本→MANUAL。工具输出审计报告。
3. **旧数据不满足新协议前提的清单**：旧版部分补偿（SUCCESS 但库存已 +1）、双实例重复 INCRBY 遗留、users/tx 数据丢失。只能人工核对收敛，新协议不自动"修复"。
4. **新协议验证使用干净隔离活动**（新 voucher、专用 Redis/DB 实例），不在历史数据上首次验证。

---

## 10. 实现批次与中间版本演算

### 10.1 批次总表

| 批次 | 内容 | 文件范围 | 前置 |
|------|------|----------|------|
| **fix-01（一致性核心批，不可拆）** | ①登记表 DDL 脚本（含 conflict 字段）；②**唯一约束 DDL 脚本**（加约束前核查存量重复）；③补偿 Lua 重写（写前校验+rc0-5+cancelTtl 参数化+上界校验）；④Job 三通道重写（时序 §4.1、租约矩阵、预算、回填、禁止无条件删索引）；⑤Consumer 全决策表（门闩、冲突二分类、MANUAL ACK 前提、歧义隔离、save(false)/主键/DUPLICATE/STOCK 处置、unlock 仅 isHeldByCurrentThread）；⑥回查弃投前保全；⑦删除 `compensateRedisStock`；⑧`createVoucherOrder` 加固（save 返回值检查、门闩声明、异常分类）；⑨清扫工具（§9 收紧规则） | `seckill_compensate.lua`、`SeckillReconciliationJob.java`、`SeckillOrderConsumer.java`、`SeckillOrderTransactionListener.java`、`VoucherOrderServiceImpl.java`、`RedisConstants.java`（TX_TTL=86400 等）、新登记 entity/mapper/service、新 DDL sql（登记表+唯一约束）、清扫工具类 | 无（DDL 脚本交付；业务库执行另行授权） |
| **fix-02** | ⑩预扣 Lua 写前校验+活动窗口+新返回码；⑪入口查询 `tb_seckill_voucher` 传窗口参数（**参数提供方与 Lua 校验同批**）；⑫监听器/Consumer 适配 rc3/4/5；⑬配置纠偏：删除无效 yaml 项（:35,38-43）并注释真实生效机制、`@RocketMQMessageListener` 显式 `maxReconsumeTimes`（建议 3，值待定） | `seckill.lua`、`VoucherOrderServiceImpl.java`、`SeckillOrderTransactionListener.java`、`application.yaml`、`RedisConstants.java` | fix-01 |
| **fix-03** | ⑭入口受理语义与发送异常响应；⑮查询接口+组合裁决（§8.3）；⑯初始化 afterCommit 单次 SET NX + 人工核对流程文档 | `VoucherOrderServiceImpl.java`、`VoucherOrderController.java`、`VoucherServiceImpl.java`、管理文档 | fix-01（⑭⑮的文案依赖 fix-02 返回码） |

**fix-01 不可拆的理由**：门闩依赖登记表；登记先行依赖补偿 Lua 返回码；Consumer"缺失不放行"依赖回查保全与登记通道；两条补偿入口必须同批消除不一致——任一拆分都会产生半契约中间态。

> **补记（2026-09-10，seckill-fix-01 实际执行批范围勘误）**：经审批决策，批次编号 `seckill-fix-01` 先行授予了一个更小的 **Consumer 局部失败关闭批**（文件范围仅 `SeckillOrderConsumer.java` + `SeckillOrderConsumerTest.java`，纯 Mockito 单测）。本节原定"一致性核心批（不可拆）"的 ①-⑨ 仍为设计目标，后续以新批次编号执行，届时 §5.1 Consumer 决策表**整体取代**本次实现。与 §5.1 的差异如实记录：
> - 本次仅落地"精确 SUCCESS 门禁"局部：SUCCESS 建单；CANCELLED 正常返回；null、空串、未知值、ORDERED 抛可重投异常（不建单、不补偿、不改写/删除 Redis 证据）；Redis 读失败包装保留 cause 向外传播（不进入 DUPLICATE/STOCK 分类）；unlock 仅在 `isHeldByCurrentThread` 为真时执行，释放失败不掩盖原处理结果。
> - **CANCELLED 分支不做 ZREM**（§5.1 计划为"幂等 ZREM + 补写登记行"）：本批不清理任何 Redis 证据，登记表尚未存在；证据清理与登记补写随后续完整批落地。
> - 未实现：门闩、冲突二分类、MANUAL ACK 持久前提、歧义隔离、回查保全（均依赖登记表，属后续完整批）。
> - 边界：锁失效后的落库/补偿竞争未解决；抛异常依赖 RocketMQ 重投，不保证持续重试或任务最终恢复（重试上限/DLQ 未验证，yaml 中相关配置为无效项）。测试 9 项通过 + 缓存 50 项回归通过（隔离副本 mvn -o）；隔离真实 Redis/MySQL 实证（T1/T2/T7）属后续批交付；完整链路验收前不得生产启用。

### 10.2 中间版本逐条演算

| 场景 | 演算 | 归属（§11） |
|------|------|-------------|
| Java 补偿加库存后失败 | 旧非原子路径已删除；唯一入口 Lua：要么全部执行（rc=0）要么校验拒绝零写入；无"加了库存没标记"中间态 | 自动收敛 |
| 补偿完整成功+响应丢失 | 登记行 CANCELLING→重放/租约检查读 status=CANCELLED→条件终态；不二次 INCRBY（P1） | 自动收敛 |
| 补偿疑似部分写入 | 歧义/rc=5→MANUAL；普通重试不解封；stock 不二次变更（P3） | 仅人工证据 |
| 锁失效全时序 | §6.3 门闩四行逐拍 | 自动收敛（T7 实证） |
| 旧消息迟到（补偿后凭证过期） | tx 缺失→登记 CANCELLED→ACK；登记也无→PENDING→重投→预算→MANUAL | 自动收敛或仅人工 |
| Lua 成功、登记前崩溃 | 新时序下不存在（S2 先于 S3） | — |
| 迟到执行者完成 Lua | 条件终态写入 affected=0→冲突字段+告警；行状态不覆盖；stock 恰 +1 | 冲突处理→人工裁决 |
| MANUAL 保存失败 | 不 ACK，重投携带任务直至保存成功 | 自动收敛（经重投） |
| 异单重复（users 丢失模拟） | 唯一约束拦截→二分类→本单预扣补偿→恰一单落库 | 自动收敛（T7 实证） |
| Job 停机任意时长 | 已登记任务由通道二接管；**在途窗口（§4.4）不在此保证内** | 部分自动、部分不覆盖 |
| 活动窗口外秒杀 | fix-02 前与现状一致（已知未修项，非回归） | fix-02 关闭 |
| 预扣部分写入且无任何证据 | 无键无 Hash 无索引，不可发现 | 本轮不覆盖 |
| 历史表面一致数据被清扫 | 无认领凭证→MANUAL，不自动补偿 | 仅人工证据 |
| 初始化反例（预扣在途+键丢失） | 无自动补写路径（§8.5）；人工核对 | 本轮不覆盖 |

### 10.3 兼容与验收

- 兼容：存量 tx（SUCCESS/600s CANCELLED）、存量 ZSET 条目、在途消息（含半消息）按 §5 规则处理；无数据迁移、无停写窗口（无 Redis 结构变更）。
- 验收门槛（每批）：缓存 50 项回归全绿（`mvn test -Dtest='CacheEvictionFallbackExecutionTest,CacheEvictionTransactionTest,CacheEvictionProducerTest,MultiLevelCacheServiceImplTest,MultiLevelCacheServiceImplLockTest'`）+ 本批新增用例全绿（§12）+ diff 不触碰缓存链路文件（`MultiLevelCache*`/`CacheEviction*` 等）。

---

## 11. 边界三分法（全文保证的统一口径）

| 类别 | 包含 | 明确不包含 |
|------|------|-----------|
| **自动收敛** | 已登记任务的补偿/落库串行化（门闩+认领）；完整成功终态幂等重放；异单重复的约束拦截与本单预扣回滚（T7 实证）；回查弃投前保全；受控新活动首次发布的单次 SET NX；索引清理；MANUAL 保存失败经重投收敛 | — |
| **仅保留人工证据** | 疑似部分写入（歧义/指纹 rc=5/租约过期且 SUCCESS/缺失/未知）；一切历史未完成记录（无新协议认领凭证）；Hash 丢失任务；身份冲突（终态行保留+冲突字段）；MANUAL 全部处置（含"无法证明→保留 MANUAL"） | 不自动修正历史库存；不盲加库存；不伪造 SUCCESS；MANUAL 不自动解封；终态不被覆盖 |
| **本轮不覆盖** | 预扣部分写入且三证据（Hash/ZSET/登记）皆无；三证据皆失的在途窗口；初始化结果不确定后的库存补写、键后来缺失、历史活动重建；Redis/DB 数据丢失事故；H2 无法代表的真实 MySQL 锁行为（以 T7 实证为准） | 不以"对账兜底"一言蔽之，逐项点名 |

---

## 12. 测试计划（未执行，交付计划；缓存 50 项回归为每批验收门槛）

**隔离要求**：真实 Lua 用例使用**专用临时 Redis 实例**（独立端口+独立数据目录+关闭持久化，由测试生命周期拉起销毁），禁止真实/来源不明实例的任何 DB 冒充隔离。门闩/唯一约束/事务行为用**真实 MySQL 实例**（T7）；H2/mock 只承载逻辑分支，不代表锁行为。无环境则整组如实标注"环境依赖未满足，未执行"。

### T1 预扣 Lua（专用 Redis；fix-02 后）

| 用例 | 前置/注入 | 断言 |
|------|-----------|------|
| T1-1 成功 | stock=10 | rc=0；stock=9；users 含 userId；tx 四字段齐+TTL=86400；ZSET 有索引 |
| T1-2 库存不足 / T1-3 重复 | stock=0 / users 已含 | rc=1 / rc=2；全键前像不变（零写入） |
| T1-4 窗口 | now 出界两端 | rc=3；零写入 |
| T1-5 类型/缺失矩阵 | stock 缺失、"3.5"、"1e2"、超 int；users/tx/zset 各错类型 | rc=4；逐键零写入（含过 tonumber 检但 INCRBY 必炸的 3.5 反例） |
| T1-6 身份/同主 | tx 已在：字段全同 / userId 异 | rc=5 / rc=4；零写入 |
| T1-7 TTL/时间参数 | txTtl=0、负数、非整数；now 非整数 | rc=4 |

### T2 补偿 Lua（专用 Redis；fix-01 后）

| 用例 | 前置 | 断言 |
|------|------|------|
| T2-1 首次补偿 | status=SUCCESS+指纹完整 | rc=0；stock+1；SREM；CANCELLED+TTL=cancelTtl；ZREM |
| T2-2 完整成功+响应丢失重放 | T2-1 后重放 | rc=1；stock 不变（P1） |
| T2-3 已落库 | status=ORDERED | rc=2；零写入 |
| T2-4 无证据 | tx 缺失/状态未知 | rc=3；零写入 |
| T2-5 参数/身份异常 | ARGV 不符 | rc=4；零写入 |
| T2-6 指纹不全 | SUCCESS 但 SISMEMBER=0 | rc=5；零写入 |
| T2-7 部分写入模拟 | 测试专用变体脚本（INCRBY 后注入错误）→调用方歧义路径 | status=SUCCESS→登记 MANUAL；后续轮次**不自动重放**（stock 恰 +1 而非 +2） |
| T2-8 双实例串行 | 锁序两次调用 | 恰一次 INCRBY（rc=0 一次、rc=1 一次） |
| T2-9 旧版部分补偿反例 | 预置 SUCCESS+SISMEMBER=1+库存已 +1（模拟旧 Java 补偿 increment 后中断） | 清扫工具判定 MANUAL，**不产生任何自动补偿调用**；不出现二次 INCRBY |
| T2-10 cancelTtl 参数 | 0/负数/非整数/超上界 | rc=4；零写入 |
| T2-11 数值上界 | stock=INT_MAX | INCRBY 前拒绝（rc=4）；零写入 |
| T2-12 补偿脚本类型校验 | stock=list、tx=string 等 | rc=4；零写入 |

### T3 回查（隔离 Redis + 真实脚本；fix-01 后）

| 用例 | 断言 |
|------|------|
| T3-1 四态 | SUCCESS→COMMIT；ORDERED→COMMIT；CANCELLED→ROLLBACK；缺失→先建 PENDING 行再 ROLLBACK，日志无"从未执行"表述 |
| T3-2 保全失败 | 登记 DB 写失败→UNKNOW（不弃投） |
| T3-3 Redis 异常/消息损坏 | UNKNOW / ROLLBACK |
| T3-4 预扣 rc=5（fix-02） | UNKNOW |

### T4 Consumer（H2/mock + 专用 Redis；§5.1 全表逐行）

| 用例 | 断言 |
|------|------|
| T4-1 正常落库 | 建单；LANDED 同事务；ORDERED 提示尽力写 |
| T4-2 门闩拒绝 | 行 CANCELLED/CANCELLING→回滚订单（GATE_BLOCKED）→ACK 零插单；行 MANUAL→GATE_MANUAL→ACK |
| T4-3 缺失不放行 | tx 缺失：登记 CANCELLED→ACK / 其他→PENDING+抛出；两分支均无 INSERT |
| T4-4 Redis 读异常 | 抛出（非 ACK 非放行） |
| T4-5 DUPLICATE/STOCK | 补偿时序：登记失败→不补偿不 ACK；rc∈{0,1}→终态后 ACK；rc=3→PENDING+抛出；行=MANUAL 已持久→ACK |
| T4-6 save=false / DB 异常 | 抛出重投 |
| T4-7 冲突二分类 | 同单重放（getById 命中）→ACK 零写入；异单重复（约束触发、getById 未命中）→本单预扣补偿→CANCELLED 后 ACK |
| T4-8 MANUAL 持久前提 | MANUAL 写入失败→不 ACK 抛出；重投后保存成功→ACK |
| T4-9 歧义隔离 | 补偿歧义+status=SUCCESS→MANUAL（持久后）→ACK；保存失败→不 ACK |
| T4-10 交错 | Job 先补偿→Consumer 后到（CANCELLED 拦截）；Consumer 持锁中 Job tryLock 失败跳过 |

### T5 登记状态机与 Job（H2 + 专用 Redis）

| 用例 | 断言 |
|------|------|
| T5-1 通道一全分支 | §5.3 表逐行；**Hash 缺失+DB 无单→索引保留+MANUAL** |
| T5-2 通道二接管 | PENDING 到期→认领→rc=0→CANCELLED；rc=3→PENDING 退避；预算耗尽→MANUAL |
| T5-3 通道三孤儿 | Hash 在+索引缺→SCAN 发现→按规则处置 |
| T5-4 租约五态矩阵 | CANCELLED→终态 / SUCCESS→MANUAL / 缺失→MANUAL(LEASE_LOST_EVIDENCE) / 未知→MANUAL / 读失败→跳过不改状态 |
| T5-5 迟到执行者 | 行 MANUAL 后 rc=0 返回→条件终态写入被拒、conflict_count+1、行状态不变、stock 恰 +1 |
| T5-6 终态身份冲突 | LANDED 行遭异参数写入→行保持 LANDED、冲突字段+告警，**不转 MANUAL** |
| T5-7 非终态身份冲突 | PENDING 遭异参数→条件转 MANUAL(CONFLICT) |
| T5-8 终态不可覆盖 | 迟到 PENDING upsert→原值不变 |
| T5-9 停机接管 | 登记行独立于 Redis 存活并驱动处置 |

### T6 入口/查询/初始化（MockMvc；fix-03 后）

| 用例 | 断言 |
|------|------|
| T6-1 窗口外 | 业务失败不产半消息 |
| T6-2 库存未初始化 | rc=4 映射文案（非 ok(orderId)） |
| T6-3 受理三响应 | COMMIT/UNKNOW/发送异常均含 orderId，文案不承诺终态 |
| T6-4 查询组合矩阵 | §8.3 表逐行：MANUAL+tx SUCCESS/CANCELLED→"待人工处理"；LANDED 无单→冲突答复；DB 单+登记 CANCELLED→冲突答复；tx=CANCELLED 无登记→已取消；全无→"不存在或无权访问" |
| T6-5 越权矩阵 | 他人订单/tx/登记行/不存在→同一响应；不泄露存在性 |
| T6-6 初始化 | afterCommit 单次 SET NX：成功写入；失败→无自动重试（断言无补写调用）；NX 不覆盖已存在键；事务回滚→无键；缓存失效互不影响 |
| T6-7 反例（设计级） | 预扣在途+键丢失场景：确认全链路无任何自动补写入口（代码审查项+上述 T6-6 断言） |

### T7 真实 MySQL（专用实例；H2 不代表）

| 用例 | 断言 |
|------|------|
| T7-1 门闩交错矩阵 | §6.3 四行逐拍并发：恰好一方获胜；无"DB 有单+Redis 已补偿" |
| T7-2 事务连带 | createVoucherOrder 回滚→LANDED 行一并回滚 |
| T7-3 唯一约束并发 | 两不同 orderId 同人同券并发插单（users 丢失模拟）→恰一单成功；另一单触发约束→二分类→预扣回滚 |
| T7-4 结构核对 | `SHOW CREATE TABLE tb_voucher_order/tb_seckill_voucher`（含新约束；存量重复数据核查） |

### T8 兼容与部署演练（隔离环境）

旧值 SUCCESS 三组件读取；旧 CANCELLED-600s 过期→登记通道；在途半消息回查保全；清扫工具：矛盾历史样本→MANUAL 导入、表面一致样本（§7.3 反例）→MANUAL、有单样本→LANDED 回填；停旧启新切换演练（禁止混跑断言）。

---

## 13. 待决与风险

| 事项 | 状态 |
|------|------|
| 登记表 DDL（含冲突字段）、唯一约束 DDL（含存量重复核查） | fix-01 交付脚本；业务库执行=独立运维授权 |
| `maxReconsumeTimes` 显式值 | 建议 3，待用户定；设计不依赖该值 |
| Broker 回查/重试实际值、Redis 持久化配置、日志留存期 | 待验证（§1.2）；设计不依赖 |
| 在途窗口（§4.4）、三证据皆失、初始化结果不确定后的补写、历史活动重建 | 本轮不覆盖（§11），如实记录，无自动方案 |
| 恢复类操作 | 全部人工（§8.4/§8.5）；"写者已阻止"等前置依赖运维操作确认，非技术强制 |
| 门闩对热点路径开销 | 每单一次 PK INSERT（事务内）；实习规模可接受，压测佐证后如需优化再议 |
| SCAN 巡检长期去留 | 保留为哨兵，规模增长再评估 |
