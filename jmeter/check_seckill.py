#!/usr/bin/env python3
"""秒杀对账五项检查 — "零超卖"的证据链

用法:
    python check_seckill.py --jtl ../reports/v2_B1_r1.jtl

检查项（对应 docs/6.stress_test_plan_v2.md 2.3 节）:
  1. DB 订单数 == JMeter Seckill-OK 样本数（Lua 成功数）
  2. 一人一单：同 user 同 voucher 重复订单 = 0
  3. DB 已售 == Redis 已售 == 订单数（等库存追平后）
  4. seckill:tx:zset 清零（需对账窗口 ≥16 分钟，窗口内自动降级为 SOFT）
  5. 应用日志最近一次对账任务 补偿=0

任一 FAIL 则退出码 1，方便 run_v2.bat 判断。
"""

import argparse
import csv
import json
import os
import re
import sys
import time

import pymysql
import redis

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)
APP_LOG = os.path.join(PROJECT_DIR, "logs", "app.log")

DB = dict(host="127.0.0.1", port=3306, user="root", password="ayywl123..", database="hmdp")
REDIS = dict(host="127.0.0.1", port=6379, password="ayywl123..", decode_responses=True)

RECONCILE_WINDOW_SECONDS = 16 * 60  # 对账 10 分钟一轮 + 5 分钟滑动窗口 + 缓冲

results = []


def record(name, ok, detail, soft=False):
    status = "SOFT" if (soft and not ok) else ("PASS" if ok else "FAIL")
    results.append((name, status, detail))
    print(f"  [{status}] {name}: {detail}")


def count_jtl_label(jtl_path, label):
    """流式统计 JTL 中指定 label 的样本数"""
    n = 0
    with open(jtl_path, encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader)
        idx = header.index("label")
        for row in reader:
            if row[idx] == label:
                n += 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", default=os.path.join(SCRIPT_DIR, "round_state.json"))
    ap.add_argument("--jtl", default=None, help="本轮 JMeter JTL 结果文件（用于 Seckill-OK 计数比对）")
    args = ap.parse_args()

    with open(args.state, encoding="utf-8") as f:
        state = json.load(f)
    vouchers = state["vouchers"]
    age = int(time.time()) - state["epoch"]
    in_reconcile_window = age < RECONCILE_WINDOW_SECONDS
    print(f"本轮券: {[v['id'] for v in vouchers]}, 初始库存 {state['stockPerVoucher']}/张, 建于 {age//60} 分钟前")
    if args.jtl:
        print(f"JTL: {args.jtl}")

    db = pymysql.connect(**DB)
    r = redis.Redis(**REDIS)

    try:
        # ===== 检查 1 + 2 + 3：逐券核对 =====
        total_db_orders = 0
        for v in vouchers:
            vid = v["id"]
            with db.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=%s", (vid,))
                db_orders = cur.fetchone()[0]
                total_db_orders += db_orders

                cur.execute(
                    "SELECT COUNT(*) FROM (SELECT user_id FROM tb_voucher_order WHERE voucher_id=%s "
                    "GROUP BY user_id HAVING COUNT(*)>1) t", (vid,))
                dup_users = cur.fetchone()[0]
                record(f"[{vid}] 一人一单", dup_users == 0, f"重复下单用户数 = {dup_users}")

                cur.execute("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=%s", (vid,))
                db_stock = cur.fetchone()[0]
            redis_stock = r.get(f"seckill:stock:{vid}")
            db_sold = v["stock"] - db_stock
            redis_sold = v["stock"] - int(redis_stock) if redis_stock is not None else -1
            record(f"[{vid}] 库存对齐(DB==Redis==订单)",
                   db_sold == redis_sold == db_orders,
                   f"DB已售={db_sold}, Redis已售={redis_sold}, DB订单={db_orders}"
                   + ("" if db_sold == db_orders else "（若 Redis已售>DB订单：落库未追平，请稍等再跑）"))
            record(f"[{vid}] 零超卖(订单≤库存)", db_orders <= v["stock"],
                   f"订单 {db_orders} / 初始库存 {v['stock']}")

        # ===== 检查 1 前半：Seckill-OK 样本 == DB 订单数 =====
        if args.jtl:
            ok_count = count_jtl_label(args.jtl, "Seckill-OK")
            err_count = count_jtl_label(args.jtl, "Seckill-Error")
            record("Lua成功数==DB订单数", ok_count == total_db_orders,
                   f"Seckill-OK={ok_count}, DB订单={total_db_orders}"
                   + ("" if ok_count == total_db_orders else "（若 DB 偏小：落库未追平）"))
            record("无 HTTP/解析错误", err_count == 0, f"Seckill-Error={err_count}")

        # ===== 检查 4：ZSET 清零（受对账窗口约束） =====
        zset_n = r.zcard("seckill:tx:zset")
        record("事务流水 ZSET 清零", zset_n == 0, f"ZCARD seckill:tx:zset = {zset_n}"
               + ("（建券未满 16 分钟，对账窗口未到，此项降级为 SOFT）" if in_reconcile_window else ""),
               soft=in_reconcile_window)

        # ===== 检查 5：对账任务日志 补偿=0 =====
        if os.path.exists(APP_LOG):
            last = None
            with open(APP_LOG, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if "对账任务完成" in line:
                        last = line
            if last:
                m = re.search(r"正常=(\d+), 补偿=(\d+)", last)
                compensated = int(m.group(2)) if m else -1
                record("对账补偿=0", compensated == 0,
                       f"最近一次对账: 补偿={compensated}（{last[11:23].strip() if len(last) > 23 else ''}）")
            else:
                record("对账任务已运行", False, "app.log 中未找到对账完成日志（任务每 10 分钟跑一次）", soft=True)
        else:
            record("对账日志可读", False, f"未找到 {APP_LOG}", soft=True)
    finally:
        db.close()

    # ===== 汇总 =====
    fails = [x for x in results if x[1] == "FAIL"]
    softs = [x for x in results if x[1] == "SOFT"]
    print("\n========== 对账结论 ==========")
    print(f"PASS {len(results) - len(fails) - len(softs)} / FAIL {len(fails)} / SOFT {len(softs)}")
    if fails:
        print("✗ 存在 FAIL 项，禁止把本轮数据写入报告！")
        sys.exit(1)
    print("✓ 全部硬性检查通过" + ("（含 SOFT 项，窗口过后建议复跑确认）" if softs else ""))


if __name__ == "__main__":
    main()
