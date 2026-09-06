#!/usr/bin/env python3
"""每轮压测前新建秒杀券（代替手工重置库存）

走应用真实接口 POST /voucher/seckill（免登录白名单），镜像 VoucherServiceImpl.addSeckillVoucher()
的完整生产路径：写 tb_voucher + tb_seckill_voucher + SET seckill:stock:{id}。

新券 = 天然干净的库存 / 防重集合 / 事务流水，杜绝旧版"手工重置无留痕"的问题。

用法:
    python reset_seckill.py --stock 10000 --count 2   # B2 放量
    python reset_seckill.py --stock 150  --count 2    # B1 限量（合计 300）

输出:
    seckill_ids.csv   — JMX 轮询读取的券 ID
    round_state.json  — 本轮状态（券 ID / 初始库存 / 创建时间），check_seckill.py、count_orders.py 读取
"""

import argparse
import json
import os
import sys
import time

import redis
import requests

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

APP_BASE = "http://localhost:8083"
REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_PASSWORD = "ayywl123.."
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stock", type=int, default=10000, help="每张券的初始库存")
    ap.add_argument("--count", type=int, default=2, help="本轮建几张券")
    ap.add_argument("--shop-id", type=int, default=1, help="关联商铺 ID")
    args = ap.parse_args()

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, password=REDIS_PASSWORD, decode_responses=True)
    r.ping()
    print("Redis 连接成功")

    begin = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() - 60))
    end = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() + 2 * 3600))

    vouchers = []
    for i in range(args.count):
        body = {
            "shopId": args.shop_id,
            "title": f"压测券 {time.strftime('%m-%d %H:%M:%S')} #{i + 1}",
            "subTitle": "stress-test voucher",
            "rules": "仅供压测使用",
            "payValue": 10000,
            "actualValue": 1000,
            "type": 1,
            "status": 1,
            "stock": args.stock,
            "beginTime": begin,
            "endTime": end,
        }
        resp = requests.post(f"{APP_BASE}/voucher/seckill", json=body, timeout=10)
        data = resp.json()
        if not resp.ok or not data.get("success"):
            print(f"✗ 建券失败: HTTP {resp.status_code}, body={data}")
            sys.exit(1)
        vid = data["data"]

        got = r.get(f"seckill:stock:{vid}")
        if got is None or int(got) != args.stock:
            print(f"✗ Redis 库存校验失败: seckill:stock:{vid} = {got}（期望 {args.stock}）")
            sys.exit(1)
        vouchers.append({"id": vid, "stock": args.stock})
        print(f"✓ 新券 voucherId={vid}, stock={args.stock}（Redis 预热已校验）")

    with open(os.path.join(SCRIPT_DIR, "seckill_ids.csv"), "w") as f:
        f.write("voucherId\n")
        for v in vouchers:
            f.write(f"{v['id']}\n")

    state = {
        "createdAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "epoch": int(time.time()),
        "stockPerVoucher": args.stock,
        "vouchers": vouchers,
    }
    with open(os.path.join(SCRIPT_DIR, "round_state.json"), "w") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

    print(f"✓ seckill_ids.csv / round_state.json 已更新（券: {[v['id'] for v in vouchers]}）")


if __name__ == "__main__":
    main()
