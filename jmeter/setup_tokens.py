#!/usr/bin/env python3
"""批量注入 JMeter 压测用的测试用户 Token 到 Redis，并生成 CSV 文件

用法:
    python setup_tokens.py --count 10000   # B2 放量场景（v2 默认）
    python setup_tokens.py --count 1000    # 旧版 1000 用户

注意: Redis 重启会丢 token，每次重启中间件后必须重跑本脚本。
"""

import argparse
import os
import sys

import redis

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ===== 配置 =====
REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_PASSWORD = "ayywl123.."
TOKEN_PREFIX = "jmeter-"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=10000, help="测试用户数（v2 默认 10000，B2 放量场景需要）")
    args = ap.parse_args()
    user_count = args.count

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, password=REDIS_PASSWORD, decode_responses=True)
    r.ping()
    print("Redis 连接成功")

    csv_path = os.path.join(SCRIPT_DIR, "jmeter_tokens.csv")
    pipe = r.pipeline()
    with open(csv_path, "w") as f:
        f.write("token,userId\n")
        for uid in range(1, user_count + 1):
            token = f"{TOKEN_PREFIX}{uid}"
            key = f"login:token:{token}"
            pipe.hset(key, mapping={
                "id": str(uid),
                "nickName": f"loadtest_{uid}",
                "icon": ""
            })
            pipe.expire(key, 36000 * 60)  # TTL 同 LOGIN_USER_TTL 量级，压测期间足够
            f.write(f"{token},{uid}\n")
            if uid % 2000 == 0:
                pipe.execute()
                print(f"  ... 已写入 {uid}/{user_count}")
    pipe.execute()

    print(f"已注入 {user_count} 个测试用户 Token 到 Redis")
    print(f"CSV 文件已生成: {csv_path} ({user_count + 1} 行)")

    # 验证首/中/尾 3 个
    for uid in [1, user_count // 2, user_count]:
        token = f"{TOKEN_PREFIX}{uid}"
        data = r.hgetall(f"login:token:{token}")
        print(f"  验证: uid={uid}, token={token}, redis={data}")


if __name__ == "__main__":
    main()
