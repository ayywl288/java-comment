---
--- 秒杀库存预扣 Lua 脚本（事务流水 + ZSET 时间索引版）
---
--- KEYS[1]: seckill:users:{voucherId}  防重用户集合
--- KEYS[2]: seckill:stock:{voucherId}  库存计数器
--- KEYS[3]: seckill:tx:{orderId}       事务流水 Hash（checkLocalTransaction O(1) 查询）
--- KEYS[4]: seckill:tx:zset            时间索引 ZSET（对账任务 ZRANGEBYSCORE 查询）
--- ARGV[1]: userId
--- ARGV[2]: voucherId
--- ARGV[3]: txTtl                      事务流水 TTL（秒）
--- ARGV[4]: orderId                    ZSET member
--- ARGV[5]: nowTimestamp               当前秒级时间戳（ZSET score）

local usersKey = KEYS[1]
local stockKey = KEYS[2]
local txKey = KEYS[3]
local zsetKey = KEYS[4]
local userId = ARGV[1]
local voucherId = ARGV[2]
local txTtl = tonumber(ARGV[3])
local orderId = ARGV[4]
local nowTimestamp = tonumber(ARGV[5])

-- 校验库存
if (tonumber(redis.call('GET', stockKey)) <= 0) then
    return 1  -- 库存不足
end

-- 校验重复下单
if (redis.call('SISMEMBER', usersKey, userId) == 1) then
    return 2  -- 重复下单
end

-- 扣减库存
redis.call('INCRBY', stockKey, -1)

-- 标记用户已下单
redis.call('SADD', usersKey, userId)

-- 写入事务流水 Hash（回查 O(1) + 对账用 voucherId/userId）
redis.call('HSET', txKey,
    'voucherId', voucherId,
    'userId', userId,
    'status', 'SUCCESS',
    'createTime', ARGV[5])
redis.call('EXPIRE', txKey, txTtl)

-- 写入 ZSET 时间索引（对账任务 ZRANGEBYSCORE 高效拉取）
redis.call('ZADD', zsetKey, nowTimestamp, orderId)

return 0  -- 成功
