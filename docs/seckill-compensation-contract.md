# 秒杀补偿 Lua v2 契约（seckill-fix-02）

**定位**：`seckill_compensate_v2.lua` 为独立契约版，**未接入生产调用链**。原 `seckill_compensate.lua` 及全部生产调用者（`VoucherOrderServiceImpl#compensateRedisStock`、`SeckillReconciliationJob`）保持不动，继续使用 v1——旧调用者不得改用本脚本，否则会误用新返回码语义（v1 无条件执行写入并恒返回 0，v2 的非 0 码与零写入保证在旧链路上不存在）。接入与旧补偿替换属后续批次。

## 1. 参数

| 位置 | 内容 | 类型/范围约束 |
|------|------|--------------|
| KEYS[1] | `seckill:stock:{voucherId}` | 必须存在且为 string 整数（缺失/错误类型/非整数/越界 → rc=4；**禁止对缺失键 INCRBY——会从 0 凭空造出 1 个库存**） |
| KEYS[2] | `seckill:users:{voucherId}` | set 或不存在（不存在视作成员缺失 → rc=5）；错误类型 → rc=4 |
| KEYS[3] | `seckill:tx:{orderId}` | 必须存在且为 hash；不存在 → rc=3；错误类型 → rc=4 |
| KEYS[4] | `seckill:tx:zset` | zset 或不存在；错误类型 → rc=4（**索引缺失不妨碍完整预扣的补偿**） |
| ARGV[1] | voucherId | 非空纯数字字符串；须与 `tx.voucherId` **字符串相等** |
| ARGV[2] | userId | 同上，须与 `tx.userId` 相等；同时是 SREM 的成员 |
| ARGV[3] | orderId | 非空纯数字字符串；作为 ZSET member |
| ARGV[4] | cancelTtl | 正整数，1 ≤ ttl ≤ 2147483647（秒） |
| ARGV[5] | stockUpperBound | 正整数，1 ≤ bound ≤ 2147483647；要求 stock+1 ≤ bound |

**身份规则**：以 KEYS[3] 的 tx Hash 字段（`voucherId`/`userId`）为身份权威，与 ARGV 逐一字符串比对。补偿严格按 orderId（单笔）进行，**禁止按同人同券模糊补偿**。KEYS 必须由与 ARGV 相同的 voucherId/orderId 推导（键名推导是调用方职责，脚本不做键名解析）。脚本不使用 `tonumber` 比较身份，避免大整数精度问题。

## 2. 返回码

| rc | 含义 | 写入 |
|----|------|------|
| 0 | 本次执行完整补偿：INCRBY stock+1、SREM 用户、HSET status=CANCELLED、EXPIRE cancelTtl、ZREM 本单索引 | 全部完成 |
| 1 | 已 CANCELLED（先前补偿已完成；重放安全，不再加库存） | 零 |
| 2 | ORDERED 提示（可能已落库；**本脚本不核实 DB**，核实由调用方负责） | 零 |
| 3 | tx 缺失，或 status 字段缺失/空/未知值 | 零 |
| 4 | 参数/键类型/身份/数值范围异常 | 零 |
| 5 | SUCCESS 但 users 不含该用户（指纹不完整） | 零 |

## 3. 校验顺序与零写入保证

参数（ARGV 完整性、纯数字、TTL/上界范围）→ tx 类型（none→rc3，非 hash→rc4）→ 身份（字段缺失或不符→rc4，先于状态裁决）→ 状态裁决（rc1/2/3）→ SUCCESS 路径补全校验（stock 类型/整数/范围/上界、users 类型与成员、zset 类型）。**任何非 0 返回路径在第一次写入发生之前返回，零写入可断言**；rc=0 路径的全部写入位于最后一段，写入阶段命令经设计不可能失败（类型与范围均已前置校验）。

## 4. 边界（诚实声明）

- **原子性含义**：脚本原子性 = 执行期间不被其他命令插入（并发下"检查-写入"不被拆散）；**不等于运行时错误自动回滚**。本脚本以"写入阶段不可能失败"的校验设计规避该差异，但不对"部分写入后崩溃"提供回滚保证。
- **响应歧义**：客户端超时 ≠ 脚本未执行（脚本可能在服务端已完成）。歧义隔离与重试策略属后续接入批；**本脚本不实现自动重试**，调用方不得据 rc 之外的任何信号自行补偿。
- **指纹能力边界**：SUCCESS+SISMEMBER=1 **无法排除**"旧 Java 补偿只做 INCRBY 未做 SREM"的历史残留（与新鲜预扣态不可区分）；调用方接入前提是按计划（seckill-repair-plan §9）清扫历史未完成记录。SUCCESS+SISMEMBER=0（rc=5）无法区分"补偿只做 SREM 未做 INCRBY"与"users 键丢失"，一律零写入转人工，不猜测方向。
- **终态重放**：完整成功后 status=CANCELLED，后续任意重放返回 rc=1 零写入——重放不依赖 users 成员或索引仍然存在。

## 5. 本批未实现（不得宣称补偿链已修复）

持久接管/登记表、落库与取消的协调（门闩）、v1 旧补偿替换、重试耗尽处理、DB 核实（rc=2 仅提示）、调用方接入与歧义隔离。本批交付物仅限脚本契约与冻结测试；**未通过完整链路验收前不得生产启用本脚本**。

## 6. 测试

`src/test/java/com/hmdp/mq/SeckillCompensateLuaTest.java`（16 例，冻结矩阵见类注释）。隔离载体：测试自启专用临时 Redis（独立端口+独立数据目录+`--save "" --appendonly no`+仅绑 127.0.0.1+单库），由测试启动与关闭；FLUSHALL 仅作用于该专用实例。可执行文件定位：系统属性 `-Dseckill.redis.server=<路径>` 优先，其次 PATH；**未找到时用例如实跳过，不用 mock 冒充真实 Lua 验证**。
