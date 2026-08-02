---
--- 秒杀对账补偿 Lua 脚本
--- 当对账任务发现 Redis 事务流水存在但 MySQL 无订单记录时调用
---
--- KEYS[1]: seckill:stock:{voucherId}  库存计数器
--- KEYS[2]: seckill:users:{voucherId}  防重用户集合
--- KEYS[3]: seckill:tx:{orderId}       事务流水 Hash
--- KEYS[4]: seckill:tx:zset            时间索引 ZSET
--- ARGV[1]: userId
--- ARGV[2]: orderId                    ZSET member（需移除）

local stockKey = KEYS[1]
local usersKey = KEYS[2]
local txKey = KEYS[3]
local zsetKey = KEYS[4]
local userId = ARGV[1]
local orderId = ARGV[2]

-- 恢复 Redis 库存（回滚 Lua 预扣的 1 个库存）
redis.call('INCRBY', stockKey, 1)

-- 移除用户防重标记（用户可以再次参与秒杀）
redis.call('SREM', usersKey, userId)

-- 将事务流水标记为 CANCELLED（消费端防碰撞校验）
redis.call('HSET', txKey, 'status', 'CANCELLED')
redis.call('EXPIRE', txKey, 600)  -- 保留 10 分钟供调试和消费端校验

-- 从 ZSET 时间索引中移除（对账已完成）
redis.call('ZREM', zsetKey, orderId)

return 0
