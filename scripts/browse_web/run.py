#!/usr/bin/env python3
"""入口：uv run python run.py [--host 127.0.0.1] [--port 18061]"""

import argparse

import uvicorn

from app import asgi


def main():
    p = argparse.ArgumentParser(description="浏览与发帖任务管理（Web + MCP）")
    p.add_argument("--host", default="127.0.0.1", help="监听地址，默认仅本机")
    p.add_argument("--port", type=int, default=18061, help="监听端口")
    args = p.parse_args()
    uvicorn.run(asgi, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
