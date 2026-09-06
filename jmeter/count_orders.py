#!/usr/bin/env python3
"""压测期间按固定间隔采样各券的真实落库订单数（消费端吞吐曲线的数据源）

用法（配合 run_v2.bat，也可手动跑）:
    python count_orders.py --duration 300 --out ../reports/v2_B2_1000_counts.csv
"""

import argparse
import csv
import json
import os
import sys
import time

import pymysql

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

DB = dict(host="127.0.0.1", port=3306, user="root", password="ayywl123..", database="hmdp")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", default=os.path.join(SCRIPT_DIR, "round_state.json"))
    ap.add_argument("--interval", type=int, default=5)
    ap.add_argument("--duration", type=int, default=300, help="采样总时长（秒）")
    ap.add_argument("--out", default=None, help="输出 CSV 路径")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    with open(args.state, encoding="utf-8") as f:
        state = json.load(f)
    voucher_ids = [v["id"] for v in state["vouchers"]]
    ph = ",".join(["%s"] * len(voucher_ids))

    out = args.out or os.path.join(
        SCRIPT_DIR, "..", "reports", f"counts_{time.strftime('%Y%m%d_%H%M%S')}.csv")
    out = os.path.abspath(out)
    os.makedirs(os.path.dirname(out), exist_ok=True)

    conn = pymysql.connect(**DB)
    conn.autocommit(True)  # 必须：否则 REPEATABLE-READ 快照让后续采样永远读到旧值
    samples = 0
    try:
        with conn.cursor() as cur, open(out, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["epoch", "time", "totalOrders"] + [f"voucher_{vid}" for vid in voucher_ids])
            deadline = time.time() + args.duration
            while time.time() < deadline:
                cur.execute(
                    f"SELECT voucher_id, COUNT(*) FROM tb_voucher_order "
                    f"WHERE voucher_id IN ({ph}) GROUP BY voucher_id", voucher_ids)
                counts = dict(cur.fetchall())
                total = sum(counts.values())
                row = [int(time.time()), time.strftime("%H:%M:%S"), total] + [counts.get(v, 0) for v in voucher_ids]
                w.writerow(row)
                f.flush()
                if not args.quiet or samples % 12 == 0:
                    print(f"[{row[1]}] 已落库 {total} 单 {dict(zip(voucher_ids, row[3:]))}")
                samples += 1
                time.sleep(args.interval)
    finally:
        conn.close()
    print(f"采样完成：{samples} 个点 → {out}")


if __name__ == "__main__":
    main()
