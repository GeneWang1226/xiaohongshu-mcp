#!/usr/bin/env python3
"""低频只读浏览小红书首页信息流，记录标题摘要。

只调用 GET /api/v1/feeds/list，不做点赞、收藏、评论、发帖，也不逐条打开详情页。
由系统 cron 在工作时间触发：先随机等待 10-30 分钟（时间抖动），再在约 10 分钟内
每隔 2-4 分钟拉取一次首页并去重汇总，模拟缓慢浏览且保持低请求量。
"""

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "docker" / "data"
DEFAULT_LOG = DATA_DIR / "browse_feeds.log"
DEFAULT_STATE = DATA_DIR / "browse_feeds_state.json"


def parse_args():
    p = argparse.ArgumentParser(description="只读浏览小红书首页信息流并记录摘要")
    p.add_argument("--base-url", default="http://127.0.0.1:18060", help="MCP 服务地址")
    p.add_argument("--jitter-min", type=int, default=10, help="启动前最小随机延迟（分钟）")
    p.add_argument("--jitter-max", type=int, default=30, help="启动前最大随机延迟（分钟）")
    p.add_argument("--no-jitter", action="store_true", help="跳过启动前随机延迟，便于手动测试")
    p.add_argument("--duration-min", type=int, default=10, help="每次浏览持续时长（分钟）")
    p.add_argument("--interval-min", type=int, default=2, help="浏览期间相邻两次拉取的最小间隔（分钟）")
    p.add_argument("--interval-max", type=int, default=4, help="浏览期间相邻两次拉取的最大间隔（分钟）")
    p.add_argument("--min-interval", type=int, default=120,
                   help="两次运行的最小间隔（分钟），防止 cron 配置过密")
    p.add_argument("--max-items", type=int, default=10, help="每次运行最多记录的笔记条数")
    p.add_argument("--log-file", type=Path, default=DEFAULT_LOG, help="摘要日志文件")
    p.add_argument("--state-file", type=Path, default=DEFAULT_STATE, help="运行状态文件")
    return p.parse_args()


def load_state(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def save_state(path, state):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def fetch_feeds(base_url):
    url = base_url.rstrip("/") + "/api/v1/feeds/list"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if not body.get("success"):
        raise RuntimeError(f"接口返回失败: {body.get('message') or body}")
    feeds = (body.get("data") or {}).get("feeds")
    if not isinstance(feeds, list):
        raise RuntimeError("返回数据缺少 feeds 列表")
    return feeds


def summarize(feed):
    card = feed.get("noteCard") or {}
    user = card.get("user") or {}
    interact = card.get("interactInfo") or {}
    return {
        "id": feed.get("id"),
        "title": card.get("displayTitle") or "",
        "author": user.get("nickname") or user.get("nickName") or "",
        "liked_count": interact.get("likedCount") or "0",
        "url": f"https://www.xiaohongshu.com/explore/{feed.get('id')}"
               f"?xsec_token={feed.get('xsecToken', '')}",
    }


def main():
    args = parse_args()
    if args.jitter_min < 0 or args.jitter_max < args.jitter_min:
        print("错误: 启动抖动时间范围非法", file=sys.stderr)
        return 2
    if args.interval_min < 0 or args.interval_max < args.interval_min:
        print("错误: 浏览间隔时间范围非法", file=sys.stderr)
        return 2

    state = load_state(args.state_file)
    now = datetime.now()

    # 抖动放在实际请求之前，避免 cron 整点同时命中平台
    if not args.no_jitter:
        delay_sec = random.randint(args.jitter_min * 60, args.jitter_max * 60)
        print(f"[{now:%Y-%m-%d %H:%M:%S}] 随机延迟 {delay_sec // 60} 分钟后再开始", flush=True)
        time.sleep(delay_sec)

    last_ts = state.get("last_run_ts")
    if last_ts is not None and time.time() - last_ts < args.min_interval * 60:
        print(f"距上次运行不足 {args.min_interval} 分钟，本次跳过", flush=True)
        return 0

    started = time.time()
    deadline = started + args.duration_min * 60
    seen = {}          # id -> 摘要，按 id 去重
    rounds = 0
    errors = 0

    while True:
        rounds += 1
        try:
            feeds = fetch_feeds(args.base_url)
            for feed in feeds:
                fid = feed.get("id")
                if fid and fid not in seen:
                    seen[fid] = summarize(feed)
            print(f"[{datetime.now():%H:%M:%S}] 第 {rounds} 次拉取 {len(feeds)} 条，累计去重 {len(seen)} 条",
                  flush=True)
        except (urllib.error.URLError, OSError, ValueError, RuntimeError) as e:
            errors += 1
            print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] 第 {rounds} 次拉取失败: {e}", file=sys.stderr)

        remaining = deadline - time.time()
        if remaining <= 0 or args.duration_min <= 0:
            break
        gap = random.randint(args.interval_min * 60, args.interval_max * 60)
        sleep_sec = min(gap, int(remaining))
        if sleep_sec > 0:
            time.sleep(sleep_sec)

    items = list(seen.values())[:args.max_items]
    record = {
        "time": datetime.now().isoformat(timespec="seconds"),
        "duration_min": round((time.time() - started) / 60, 1),
        "rounds": rounds,
        "errors": errors,
        "unique": len(seen),
        "items": items,
    }
    args.log_file.parent.mkdir(parents=True, exist_ok=True)
    with args.log_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
    save_state(args.state_file, {
        "last_run_ts": time.time(),
        "last_run": record["time"],
        "last_rounds": rounds,
    })

    print(f"[{record['time']}] 完成：{record['duration_min']} 分钟 / {rounds} 次拉取 / 去重 {len(seen)} 条，"
          f"记录前 {len(items)} 条")
    for i, it in enumerate(items, 1):
        print(f"  {i}. {it['title']} — {it['author']} (点赞 {it['liked_count']})")
    return 0 if errors < rounds else 1


if __name__ == "__main__":
    sys.exit(main())
