# docs 目录索引

| 文件 | 状态 | 说明 |
|---|---|---|
| `1.stress_testing_report.md` | ⚠️ **数据已作废**（2026-09-05） | v1 压测报告（07-26）。代码版本不一致、口径混淆、环境未固化，仅作历史存档 |
| `2.resume-interview-prep.md` | ⚠️ 已被 9 取代 | v1 数据衍生的简历话术（v1 表格保留作历史对照） |
| `3.prompt_for_review.md` | 历史 | 重构前的评审提示词 |
| `4.prompt_for_review-refactor.md` | 历史 | 重构评审提示词 |
| `5.review-stage1.md` | 历史 | 评审记录 |
| `6.stress_test_plan_v2.md` | ✅ **当前有效** | 压测 v2 计划（已对齐定稿）：环境固化、A/C/B1/B2 场景、对账证据链、执行 checklist |
| `7.stress_testing_report_v2.md` | ✅ **已完成**（2026-09-06） | v2 压测正式报告：506 万请求 0 错误、37,506 真实订单零超卖对账全 PASS、GC 0 Full；简历数字以此为准 |
| `8.stress_report_explained.md` | ✅ 白话导读 | docs/7 的配套阅读：术语翻译（QPS/百分位/饱和拐点/落库速率…）+ 逐场景解读，看不懂 7 时先看这篇 |
| `9.resume-interview-prep-v2.md` | ✅ **面试用这份** | 简历 Bullet v2 定稿 + 9 道追问预案（按新数据重答）+ 讲故事时间线 |
| `10.bugfix-cache-eviction-broadcast.md` | ✅ 已修复 | 缓存失效广播静默失效：现象/根因链/两层修复/三段验证 |

## 压测工具（`jmeter/` 目录）

| 文件 | 用途 |
|---|---|
| `run_v2.bat` | **一键编排**：A→C→B2→B1 全流程（建券/压测/采样/对账） |
| `setup_tokens.py` | 注入测试用户 token（`--count 10000`，Redis 重启后必须重跑） |
| `reset_seckill.py` | 每轮新建秒杀券（走 `POST /voucher/seckill` 真实接口），产出 `seckill_ids.csv` + `round_state.json` |
| `count_orders.py` | 压测期间每 5s 采样落库订单数 → 消费端吞吐曲线 |
| `check_seckill.py` | 对账五项检查（订单数/一人一单/库存对齐/ZSET/对账日志），FAIL 时退出码 1 |
| `hmdp_seckill.jmx` | 秒杀场景（已加 JSR223 按 success 分组 Seckill-OK / Reject / Error） |
| `hmdp_shop.jmx` / `hmdp_null_attack.jmx` | 读场景 / 穿透场景（断言沿用 v1 修正版） |
| `generate_jmeter_files.py` | JMX 生成器（秒杀场景已同步 v2 断言；shop/null 两个 JMX 与生成器不完全同步，改 JMX 前注意）。v1 时代散装 bat 已清理 |
