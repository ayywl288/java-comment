# 缓存修复验收记录（cache-fix-01 ~ 04）

> 整理于 2026-09-09（cache-closeout-05）。仅核对四个批次的已改文件、相关测试与提交记录，未重新探索全仓。
> 系列范围：多级缓存（Caffeine L1 → Redis L2 → MySQL L3）的读链路与**展示缓存**写后失效链路。
> 早期广播 ClassCastException 修复（871b8d0，见 docs/10）不属本系列，此处不重复。

## 一、四批修复分别解决什么问题

| 批次 | 提交 | 问题 | 修复 |
|---|---|---|---|
| cache-fix-01 | `9ff9468` | `queryFromRedis` 以 null 同时表达"命中空值哨兵"与"未命中"，哨兵命中后仍抢锁回源 DB | 引入 `RedisLookup<T>` 三态（HIT / NULL_SENTINEL / MISS）；哨兵命中回填 L1 后直接返回"不存在"，不抢锁、不查 DB；锁内 Double Check 命中哨兵停止回源并正确释放锁 |
| cache-fix-02/r1 | `4d65dbe` | 事务内直接删 Redis、发广播：DB 回滚后展示缓存已被误删/误广播；发送异常或非 SEND_OK 被误判成功 | AFTER_COMMIT 事件（`CacheEvictionEvent` 只携带 cacheType + redisKey）；Redis 删除失败停止广播；Producer 明确返回 boolean；零行更新不发通知；无事务环境 fallbackExecution 兜底 |
| cache-fix-03/r1 | `44bff5c` | 重建锁递归无界重试；中断后仍回源；缓存写失败触发二次查询；每轮抢锁复用本轮 Redis 查询前的旧剩余预算 | 有总等待预算的循环，每轮抢锁前在重检缓存与取得锁对象之后重算剩余预算；抢锁前与回源前协作式中断检查；锁/Redis 故障快速失败不无锁回源；DB 每请求一次；释放失败不掩盖结果或原始异常 |
| cache-fix-04 | `9adabb3` | 独立 `nullValueCache` Bean 从未读写（死配置）；注释过度声明（"8s 兜底保证一致"、">90% 命中"、"<1μs"） | 删除 Bean/注入/无效 invalidate，空哨兵与正常值共用业务缓存；注释纠偏为如实边界表述；补 evictLocalCache 行为测试 |

## 二、当前链路

### 读链路（单实体 / 集合对称）

1. **L1 Caffeine**（shopCache / voucherCache，8s TTL）：命中正常值直接返回；命中 `NULL_SENTINEL` 返回"不存在"。
2. **L2 Redis**（`cache:shop:{id}`、`cache:voucher:shop:{shopId}` 等）：三态判定——正常 JSON 反序列化并回填 L1；`"\0NULL\0"` 哨兵回填 L1 并返回"不存在"；未命中进入 L3。
   - 正常展示数据 TTL：默认 60s（`CACHE_SHOP_REDIS_TTL` / `CACHE_VOUCHER_REDIS_TTL`）加随机偏移（`redisTtlSeconds + random(redisTtlSeconds / 5)`），具体由调用参数决定
   - 空值哨兵 TTL：`CACHE_NULL_REDIS_TTL = 120s` 加 `RandomUtil.randomLong(10)` 秒
   - L1 过期不区分两者：正常值与空哨兵共用业务缓存（shopCache / voucherCache）的 8s `expireAfterWrite`
3. **L3 重建**：有总等待预算（默认 3s，仅限锁等待）的循环抢锁；持锁后 Double Check（重查 L2 三态）；仍 MISS 则查 DB（每请求一次）→ 回写 L2 + L1 或写空哨兵。

### 写后失效链路（仅展示缓存）

1. 业务事务内完成业务数据库操作，并发布展示缓存失效事件 `CacheEvictionEvent`（仅 cacheType + redisKey）；优惠券新增仍在**事务内**写 `seckill:stock:*`（预扣库存，不属于展示缓存失效链路）。
2. 事务**提交成功后**（AFTER_COMMIT）监听器执行：删除 Redis 展示缓存（L2），删除成功后发送 RocketMQ 广播；监听器不直接清理任何节点的 L1。
3. `CacheEvictionConsumer` 以 BROADCASTING 广播模式消费该 Topic：各节点（**包括发送节点自身**）收到消息后调用 `evictLocalCache` 清理各自的 Caffeine L1。
4. 失败语义：Redis 删除失败 → 停止广播；发送异常 / 非 SEND_OK → 记录日志；两者均不改变已提交的业务结果。

### 展示缓存与 `seckill:stock:*` 的区分

- `seckill:stock:{voucherId}` 是**秒杀预扣库存**（事务内写入，供秒杀 Lua 脚本原子扣减），不是展示缓存，不走上述失效链路；本系列未改动其写入位置与语义。
- 展示缓存指 `cache:shop:*` 与 `cache:voucher:*`（含店铺券列表 `cache:voucher:shop:*`），由 `CacheEvictionEvent` 失效。

## 三、测试与已验证行为

| 测试类 | 数量 | 已验证行为 |
|---|---|---|
| MultiLevelCacheServiceImplTest | 11 | 三态判定、L1/L2 哨兵回填、锁内 Double Check 停止回源、空集合合法命中、evictLocalCache 同时清除正常值与哨兵且失效后重新回源 |
| MultiLevelCacheServiceImplLockTest | 26 | 预算耗尽不回源、重检命中不二次抢锁、两处中断检查点不回源且锁正确释放、锁/Redis 故障快速失败、DB 单次调用、缓存写/解锁/所有权检查异常不掩盖结果 |
| CacheEvictionTransactionTest | 9 | 真实 Spring 事务生命周期（DataSourceTransactionManager + mock Connection）：提交后才失效、回滚不失效、外层回滚、commit/evict/send 时序断言 |
| CacheEvictionFallbackExecutionTest | 1 | 无事务调用环境 fallbackExecution 兜底 |
| CacheEvictionProducerTest | 3 | SEND_OK 返回 true / 三种非 OK 状态返回 false / 异常返回 false |

执行命令与结果（**cache-fix-04 时点已验证**）：

```
mvn test -Dtest='MultiLevelCacheServiceImplTest,MultiLevelCacheServiceImplLockTest,CacheEvictionTransactionTest,CacheEvictionFallbackExecutionTest,CacheEvictionProducerTest'
→ Tests run: 50, Failures: 0, Errors: 0, BUILD SUCCESS
```

**验证手段限制**：50 项测试全部使用 mock 中间件（StringRedisTemplate / RedissonClient / RocketMQ 均为 mock，Caffeine 与 ObjectMapper 用真实实例）；事务测试采用真实 Spring 事务管理器与 mock Connection，验证的是**事务生命周期时序**。这些结果**不能等同**真实 MySQL / Redis / RocketMQ 的故障注入、性能或容量验证。

## 四、明确边界（当前成立）

1. Caffeine 8s 仅是**单节点单条目**的本地过期上限，不是全系统一致性上界；广播丢失时旧值可能持续残留，当前无自动恢复保证。
2. 重建锁等待预算（默认 3s）仅限制锁竞争等待，**不是整个请求或 DB 调用的超时**。
3. 中断是协作式：仅在"每轮抢锁前"与"持锁回源 DB 前"两个检查点生效，DB 回调执行中无法被打断。
4. Redis 删除失败或广播失败只记录日志，**无主动补偿/重试**。
5. 并发旧读回填仍可能发生：失效后、重建完成前的读请求可能把旧值带回缓存。
6. 秒杀库存（`seckill:stock:*`）的普通 Redis 写入**不随 MySQL 事务回滚**，事务回滚后的悬挂 key 无恢复机制。

## 五、暂缓事项（仅记录，未实施，不设排期）

- Outbox / 事务性失效保证
- 全节点广播确认机制
- 旧读回填防护
- 悬挂秒杀库存 key 的恢复与对账
- 缓存预算 / TTL 等参数配置化
