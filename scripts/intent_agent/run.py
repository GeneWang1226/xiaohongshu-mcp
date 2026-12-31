"""意图识别 Agent 启动入口：uv run python run.py [--host HOST] [--port PORT]"""

import argparse
import os

import uvicorn


def main():
    parser = argparse.ArgumentParser(description="独立多层 Embedding 意图识别服务")
    parser.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.getenv("PORT", "18062")))
    args = parser.parse_args()
    uvicorn.run("app:app", host=args.host, port=args.port, workers=1)


if __name__ == "__main__":
    main()
