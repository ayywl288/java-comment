---
--- 秒杀对账补偿 Lua 脚本（生产版；seckill consistency core 接入）
---
--- 本文件即 seckill-repair-plan §7.2 的 seckill_compensate.lua。历史 v1
---（无状态前置检查、恒返回 0、固定 TTL 600）已删除；本脚本是唯一生产补偿脚本，
--- 由 SeckillCompensationService 统一调用（Consumer 与对账 Job 共用）。
---
--- 关键契约：
--- 1. 写入前完成全部校验（参数/键类型/身份/整数字符串与范围/TTL/用户成员），
---    任何非 0 返回码保证零写入
--- 2. 仅精确身份可补偿：本订单 tx Hash 的 voucherId/userId 字段必须与 ARGV 完全一致，
---    禁止按同人同券模糊补偿
--- 3. EXPIRE TTL 参数化，校验正整数与上界
--- 4. CANCELLED/ORDERED/tx 缺失/未知状态：只报告、零写入
--- 5. 库存上界校验：stock+1 超过上界拒绝（防重复补偿导致库存虚增）
---
--- KEYS[1]: seckill:stock:{voucherId}  库存计数器（必须为 string 整数）
--- KEYS[2]: seckill:users:{voucherId}  防重用户集合（set，或不存在）
--- KEYS[3]: seckill:tx:{orderId}       事务流水 Hash（必须存在且为 hash）
--- KEYS[4]: seckill:tx:zset            时间索引 ZSET（允许不存在，不允许错误类型）
--- ARGV[1]: voucherId                  身份校验（须与 tx.voucherId 字符串相等）
--- ARGV[2]: userId                     身份校验（须与 tx.userId 字符串相等）+ SREM 成员
--- ARGV[3]: orderId                    ZSET member
--- ARGV[4]: cancelTtl                  CANCELLED 状态 TTL（秒，正整数 ≤ 2147483647）
--- ARGV[5]: stockUpperBound            补偿后库存上界（正整数 ≤ 2147483647，stock+1 须 ≤ 此值）
---
--- 返回码：
---   0 = 本次执行完整补偿（stock+1 / SREM / status=CANCELLED / EXPIRE / ZREM 全部完成）
---   1 = 已 CANCELLED（先前补偿已完成；重放安全，不再加库存），零写入
---   2 = ORDERED 提示（可能已落库；本脚本不核实 DB，核实由调用方负责），零写入
---   3 = tx 缺失，或 status 字段缺失/空/未知值，零写入
---   4 = 参数/键类型/身份/数值范围异常，零写入
---   5 = SUCCESS 但 users 不含该用户（指纹不完整），零写入
---
--- 边界（诚实声明，不得对外宣称更强保证）：
--- - 脚本原子性 = 执行期间不被其他命令插入，不等于"运行时错误自动回滚"。
---   校验通过后写入阶段的命令经设计不可能失败（类型与范围均已前置校验），
---   但调用方仍须自行处理响应歧义（客户端超时 ≠ 脚本未执行）：
---   SeckillCompensationService 在超时/异常后重读状态，非 CANCELLED 一律 MANUAL，
---   本脚本自身不实现自动重试。
--- - SUCCESS + SISMEMBER=1 无法排除"旧 Java 补偿只做 INCRBY 未做 SREM"的历史残留
---   （该状态与新鲜预扣态不可区分）；历史未完成记录由 SeckillLegacySweepTool
---   导入 MANUAL，绝不自动补偿。
--- - SUCCESS + SISMEMBER=0（rc=5）无法区分"补偿只做 SREM 未做 INCRBY"与"users 键丢失"，
---   一律零写入转人工，不猜测方向。
--- - 键名推导是调用方职责：KEYS 必须由与 ARGV 相同的 voucherId/orderId 推导；
---   脚本以 tx Hash 字段为身份权威，不做键名解析。

-- ============ 0. KEYS 完整性（零写入） ============
if KEYS[1] == nil or KEYS[2] == nil or KEYS[3] == nil or KEYS[4] == nil then
    return 4
end

local stockKey = KEYS[1]
local usersKey = KEYS[2]
local txKey = KEYS[3]
local zsetKey = KEYS[4]
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]
local cancelTtlArg = ARGV[4]
local stockUpperBoundArg = ARGV[5]

local function isDigits(s)
    return s ~= nil and s ~= '' and string.match(s, '^%d+$') ~= nil
end

-- ============ 1. 参数校验（零写入） ============
if not (isDigits(voucherId) and isDigits(userId) and isDigits(orderId)) then
    return 4
end

if cancelTtlArg == nil or string.match(cancelTtlArg, '^%d+$') == nil then
    return 4
end
local cancelTtl = tonumber(cancelTtlArg)
if cancelTtl < 1 or cancelTtl > 2147483647 then
    return 4
end

if stockUpperBoundArg == nil or string.match(stockUpperBoundArg, '^%d+$') == nil then
    return 4
end
local stockUpperBound = tonumber(stockUpperBoundArg)
if stockUpperBound < 1 or stockUpperBound > 2147483647 then
    return 4
end

-- ============ 2. tx 键类型校验（零写入） ============
local txType = redis.call('TYPE', txKey)['ok']
if txType == 'none' then
    return 3  -- tx 缺失
end
if txType ~= 'hash' then
    return 4  -- 键类型异常
end

-- ============ 3. 身份校验（零写入）：必须精确对应本订单的 tx Hash ============
local txVoucherId = redis.call('HGET', txKey, 'voucherId')
local txUserId = redis.call('HGET', txKey, 'userId')
if txVoucherId == false or txVoucherId ~= voucherId
        or txUserId == false or txUserId ~= userId then
    return 4  -- 身份字段缺失或不符（按单精确补偿，拒绝同人同券模糊匹配）
end

-- ============ 4. 状态裁决（零写入） ============
local status = redis.call('HGET', txKey, 'status')
if status == false or status == '' then
    return 3  -- status 字段缺失/空
end
if status == 'CANCELLED' then
    return 1  -- 先前补偿已完成；重放安全，不再加库存
end
if status == 'ORDERED' then
    return 2  -- 可能已落库的提示；DB 核实由调用方负责
end
if status ~= 'SUCCESS' then
    return 3  -- 未知状态
end

-- ============ 5. SUCCESS 路径：全部写入前校验（零写入） ============
-- 5.1 库存键必须存在且为 string 整数，范围内（缺失/错误类型/非整数/越界均拒绝；
--     禁止对缺失键 INCRBY —— 那会从 0 凭空造出 1 个库存）
local stockType = redis.call('TYPE', stockKey)['ok']
if stockType ~= 'string' then
    return 4
end
local stockValueStr = redis.call('GET', stockKey)
if string.match(stockValueStr, '^-?%d+$') == nil then
    return 4  -- 非整数字符串
end
local stockValue = tonumber(stockValueStr)
if stockValue < 0 or stockValue > 2147483646 then
    return 4  -- 负值=损坏；上界为 int 上限-1，保证 +1 不溢出
end
if stockValue + 1 > stockUpperBound then
    return 4  -- 超过补偿上界：疑似重复补偿，拒绝
end

-- 5.2 用户集合：set 或不存在（不存在视作成员缺失 → rc=5）；错误类型拒绝
local usersType = redis.call('TYPE', usersKey)['ok']
if usersType ~= 'set' and usersType ~= 'none' then
    return 4
end
if usersType == 'none' or redis.call('SISMEMBER', usersKey, userId) == 0 then
    return 5  -- SUCCESS 但用户成员缺失：指纹不完整，零写入转人工
end

-- 5.3 索引 ZSET：允许不存在或 zset；错误类型拒绝（索引缺失不妨碍完整预扣的补偿）
local zsetType = redis.call('TYPE', zsetKey)['ok']
if zsetType ~= 'zset' and zsetType ~= 'none' then
    return 4
end

-- ============ 6. 完整补偿（全部校验通过；写入阶段命令经设计不可能失败） ============
redis.call('INCRBY', stockKey, 1)                -- 恢复预扣的 1 个库存
redis.call('SREM', usersKey, userId)             -- 移除用户防重标记
redis.call('HSET', txKey, 'status', 'CANCELLED') -- 终态标记（消费端防碰撞/重放幂等）
redis.call('EXPIRE', txKey, cancelTtl)           -- 参数化保留窗口
redis.call('ZREM', zsetKey, orderId)             -- 移除本订单时间索引

return 0
