# 仓库清理报告（seckill-consistency-core 批后）

> 前置条件：功能实现已通过可执行验证（见 §5）。清理不改变已验收的补偿语义。

## 1. 已删除（确认死代码/冗余产物）

| 项目 | 原因 | 证据 |
|------|------|------|
| `src/main/resources/seckill_compensate.lua` 的旧 v1 内容 | 无状态前置、恒返回 0、固定 TTL 600；生产已统一走 v2 契约 | 生产调用点仅 `SeckillCompensationService`；旧 v1 无 Java 引用 |
| `src/main/resources/seckill_compensate_v2.lua` 文件名 | 契约冻结期用于区分 v1；v1 删除后合并为计划 §7.2 的规范名 `seckill_compensate.lua` | `SeckillCompensationService`、`SeckillCompensateLuaTest` 已更新 |
| `VoucherOrderServiceImpl#compensateRedisStock` | 计划 fix-01 ⑦ 明确删除；Java 五命令非原子、吞异常、与 v2 契约冲突 | `grep compensateRedisStock src` 无结果 |
| `org.aspectj:aspectjweaver` 依赖 + `@EnableAspectJAutoProxy` | 无 `@Aspect`/Advice 类、无 `AopContext` 使用；`@Transactional` 由 Boot 事务自动配置代理 | `mvn dependency:analyze` 标记 unused；源码 grep 仅剩注解本身 |
| `spring-boot-starter-data-redis` 声明 | 其 `spring-data-redis` 与 `lettuce-core` 均被 exclusion，仅剩 `spring-boot-starter`（web starter 已提供） | `mvn dependency:tree`；移除后回归通过（最终 158 项） |
| `gc.log`、`gc.log.0`–`gc.log.3` | JVM GC 日志，构建/运行产物，已被 `.gitignore` 覆盖 | 根目录文件 |
| `logs/app.log` 与 `logs/` | 应用运行日志，已被 `.gitignore` 覆盖 | 目录 |
| `rocketmq/stderr.log`、`rocketmq/stdout.log` | 本地实验进程日志，非源码 | 文件 |

## 2. 更新

- `pom.xml`：移除上述两项依赖，保留 `spring-data-redis` / `lettuce-core` / `commons-pool2`
  （Lettuce 连接池需要）。
- `HmDianPingApplication`：移除无实际切面的 `@EnableAspectJAutoProxy`。
- `docs/seckill-compensation-contract.md`：改写为生产版契约（脚本已接入、v1 已删除、
  Java 分支与歧义隔离）。
- `docs/seckill-consistency-core-implementation.md`：新增实现/验收记录。
- `application.yaml`：标注 `max-check-times` 与 consumer 三项为 starter 2.2.3 的无效配置
  （仅注释，不改行为；显式 `maxReconsumeTimes` 属 fix-02 待决）。
- `SeckillOrderTransactionListener`：删除“最多回查 15 次”的未验证断言。
- 测试：移除无用 import；补偿单测改用脚本替身，避免 Mockito varargs 误匹配；
  新增清扫工具测试。

## 3. 保留（看似冗余但必要）

- `commons-pool2`：Lettuce 连接池运行时依赖，`dependency:analyze` 因反射无法识别。
- `mysql-connector-java`（runtime）：数据源驱动。
- `spring-boot-starter-web` / `mybatis-plus-boot-starter` / `hutool-all` / `redisson` /
  `rocketmq-spring-boot-starter` / `caffeine`：均有生产引用。
- `HmDianPingApplicationTests`：`@SpringBootTest` 集成/数据准备测试，需要真实
  MySQL/Redis；不是死代码，只是本环境未执行。
- `seckill.lua`：预扣脚本，仍为当前生产入口；其写前校验/活动窗口属 fix-02。
- `target/`：构建输出与测试报告（`.gitignore` 已覆盖）；保留以核对结果。

## 4. 需要用户确认的清理候选（未删除）

| 候选 | 情况 |
|------|------|
| `rocketmq/rocketmq-demo/`、`rocketmq-boot-consumer/`、`rocketmq-boot-producer/` | 未跟踪的独立示例模块，不在主 pom 构建中；可能是本地实验/学习资料，未擅自删除 |
| `docs/garbage/` | 未跟踪的历史资料（archived-code-reference、shop-benchmark 等），可能是刻意保留的参考 |
| `review-ready.json` | 上一批次的交接标记（未入 Git），是否更新/删除由用户决定 |
| <code>seckill_reconcile_log</code> 历史数据 | 库内表数据不属于仓库清理；MANUAL 工单需人工处置 |

## 5. 验证（清理后）

```bash
mvn -o test -Dtest='SeckillOrderConsumerTest,SeckillReconcileServiceImplTest,SeckillCompensationServiceTest,SeckillOrderTransactionListenerTest,SeckillReconciliationJobTest,SeckillLegacySweepToolTest,VoucherOrderServiceImplTest,SeckillCompensateLuaTest,CacheEvictionFallbackExecutionTest,CacheEvictionTransactionTest,CacheEvictionProducerTest,MultiLevelCacheServiceImplTest,MultiLevelCacheServiceImplLockTest'
```

结果：`Tests run: 158, Failures: 0, Errors: 0, Skipped: 1`，`BUILD SUCCESS`（JDK 17）。
跳过项：`SeckillCompensateLuaTest` 整类（本机无 `redis-server`，@BeforeAll assumption）。
未执行：真实 MySQL T7、Spring 上下文启动（`HmDianPingApplicationTests`，需 MySQL/Redis）。

## 6. 剩余技术债

- JDK 21 下项目锁定 Lombok 1.18.20 无法编译；本次用 JDK 17 验证。可考虑单独审批升级
  `lombok.version` 到 1.18.30。
- fix-02（预扣 Lua 写前校验/窗口参数、rc3/4/5 适配、显式 `maxReconsumeTimes`）未做。
- fix-03（入口受理语义、结果查询、库存初始化 afterCommit）未做。
- 通道三 SCAN 结果先收集到内存；规模增长后应流式分批。
- 删除 `aspectjweaver` 后未做 Spring 上下文启动验证（缺 MySQL/Redis）；当前源码无
  `@Aspect`/`AopContext`，风险低但应在有环境时补一次启动检查。
