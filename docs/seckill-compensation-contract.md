# 秒杀补偿脚本契约（生产版）

**定位**：`src/main/resources/seckill_compensate.lua` 是唯一生产补偿脚本，由
`SeckillCompensationService` 统一调用；`SeckillOrderConsumer` 与
`SeckillReconciliationJob` 共用同一实现。历史 v1（无状态前置、恒返回 0、固定 TTL 600）
已删除；`seckill_compensate_v2.lua` 的名称也不再保留，计划 §7.2 的规范文件名即本文件。

## 1. 参数

| 位置 | 内容 | 类型/范围约束 |
|------|------|--------------|
| KEYS[1] | `seckill:stock:{voucherId}` | 必须存在且为 string 整数（缺失/错误类型/非整数/越界 → rc=4；禁止对缺失键 INCRBY） |
| KEYS[2] | `seckill:users:{voucherId}` | set 或不存在（不存在视作成员缺失 → rc=5）；错误类型 → rc=4 |
| KEYS[3] | `seckill:tx:{orderId}` | 必须存在且为 hash；不存在 → rc=3；错误类型 → rc=4 |
| KEYS[4] | `seckill:tx:zset` | zset 或不存在；错误类型 → rc=4（索引缺失不妨碍完整预扣的补偿） |
| ARGV[1] | voucherId | 非空纯数字字符串；须与 `tx.voucherId` 字符串相等 |
| ARGV[2] | userId | 同上，须与 `tx.userId` 相等；同时是 SREM 的成员 |
| ARGV[3] | orderId | 非空纯数字字符串；作为 ZSET member |
| ARGV[4] | cancelTtl | 正整数，1 ≤ ttl ≤ 2147483647（秒） |
| ARGV[5] | stockUpperBound | 正整数，1 ≤ bound ≤ 2147483647；要求 stock+1 ≤ bound |

**身份规则**：以 KEYS[3] 的 tx Hash 字段为身份权威，与 ARGV 逐一字符串比对；
严格按 orderId 单笔补偿，禁止按同人同券模糊补偿。

## 2. 返回码与调用方分支

| rc | 含义 | 写入 | Java 分支 |
|----|------|------|-----------|
| 0 | 本次完整补偿（INCRBY/SREM/HSET CANCELLED/EXPIRE/ZREM） | 全部完成 | 条件终态 CANCELLED；Consumer ACK / Job 终结 |
| 1 | 已 CANCELLED（先前补偿已完成，重放安全） | 零 | 条件终态 CANCELLED；幂等 ZREM；绝不二次 INCRBY |
| 2 | ORDERED 提示（本脚本不核实 DB） | 零 | 核 DB：有单 → LANDED + ZREM；无单 → 矛盾 → MANUAL |
| 3 | tx 缺失/status 缺失/空/未知 | 零 | 释放认领回 PENDING + 退避；不 ACK 不终结；不盲补偿 |
| 4 | 参数/键类型/身份/数值范围异常 | 零 | 条件转 MANUAL + 告警 |
| 5 | SUCCESS 但 users 不含该用户（指纹不完整） | 零 | 条件转 MANUAL + 告警 |

调用歧义（客户端超时/异常/null 返回）：调用方立即重读 tx 状态；读到 `CANCELLED`
才确认终态，其他情况（含重读失败）一律 MANUAL，**禁止自动重放**。

## 3. 校验顺序与零写入保证

参数 → tx 类型（none→rc3，非 hash→rc4）→ 身份（字段缺失/不符→rc4，先于状态裁决）
→ 状态裁决（rc1/rc2/rc3）→ SUCCESS 路径补全校验（stock 类型/整数字符串/范围/上界、
users 类型与成员、zset 类型）。任何非 0 返回路径在第一次写入前返回，零写入可断言；
rc=0 的全部写入位于最后一段，写入阶段命令经设计不可能失败。

## 4. 边界（不得宣称更强保证）

- **原子性**：脚本原子性 = 执行期间不被其他命令插入；不等于运行时错误自动回滚。
  本脚本以“写入阶段不可能失败”的校验设计规避该差异，但不承诺崩溃/持久化恢复的
  全有或全无。
- **响应歧义**：客户端超时 ≠ 脚本未执行；歧义隔离由 Java 调用方实现。
- **指纹能力边界**：SUCCESS+SISMEMBER=1 无法排除旧 Java 补偿 INCRBY-only 残留；
  rc=5 无法区分 SREM-only 残留与 users 键丢失。历史未完成记录一律由
  `SeckillLegacySweepTool` 导入 MANUAL，不自动补偿。
- **终态重放**：完整成功后 status=CANCELLED，重放返回 rc=1 零写入，不依赖 users
  成员或索引仍然存在。

## 5. 接入位置

- `SeckillCompensationService`：唯一脚本调用点；负责 S1 登记先行、S2 认领、
  S3 Lua、S4 条件终态、S5 索引清理、歧义隔离与 MANUAL 持久化。
- `SeckillOrderConsumer`：DUPLICATE/STOCK 本单预扣补偿。
- `SeckillReconciliationJob`：通道一/二/三的 PENDING 补偿。

## 6. 测试

`src/test/java/com/hmdp/mq/SeckillCompensateLuaTest.java`（16 个冻结用例）在**专用临时
Redis** 上验证脚本契约；未找到 `redis-server` 可执行文件时整类如实跳过，不用 mock
冒充真实 Lua 验证。Java 分支由 `SeckillCompensationServiceTest` 以脚本替身覆盖。
