"""独立意图识别 Agent 的 HTTP 入口。

刻意不注册为 MCP 服务、不提供任何工具调用：只做「文本 → 意图分级」。
配置（含密钥）由 Web 管理台通过 POST /config 下发，落盘到共享 data 目录。
"""

import os
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

import config as cfg_store
from embedder import create_embedder
from rerank import RerankClient
from router import IntentRouter

router = None
warm = {"built": 0, "running": False, "error": ""}
_reload_lock = threading.Lock()


def _build():
    global router
    cfg = cfg_store.load()
    with _reload_lock:
        router = IntentRouter(create_embedder(cfg), reranker=RerankClient(cfg))
        warm.update(built=0, error="")
    threading.Thread(target=_warmup, daemon=True).start()


def _warmup():
    warm["running"] = True
    try:
        warm.update(router.warmup())
        warm["error"] = ""
    except Exception as exc:
        warm["error"] = str(exc)[:300]
    finally:
        warm["running"] = False


@asynccontextmanager
async def lifespan(_app):
    _build()
    yield


app = FastAPI(title="Intent Agent", version="1.0", lifespan=lifespan)


class ClassifyRequest(BaseModel):
    text: str


class BatchRequest(BaseModel):
    texts: list[str]


@app.get("/health")
def health():
    info = router.info() if router else {"available": False}
    return {**info, "warmup": dict(warm),
            "threshold_scale": cfg_store.load().get("threshold_scale", 1.0),
            "margin_scale": cfg_store.load().get("margin_scale", 1.0)}


@app.get("/config")
def get_config():
    return cfg_store.public()


@app.post("/config")
def set_config(patch: dict):
    try:
        out = cfg_store.save(patch)
    except (ValueError, TypeError, OSError) as exc:
        return {"ok": False, "error": str(exc)[:300]}
    _build()  # 密钥/模型变更后重建后端与样例向量
    return {"ok": True, "config": out, "health": health()}


@app.get("/layers")
def layers():
    return router.info() if router else {"available": False}


@app.post("/classify")
def classify(req: ClassifyRequest):
    return router.classify(req.text)


@app.post("/classify/batch")
def classify_batch(req: BatchRequest):
    return [router.classify(t) for t in req.texts[:50]]


@app.post("/warmup")
def warmup():
    if not warm["running"] and (warm.get("built", 0) == 0 or warm.get("error")):
        warm["error"] = ""
        threading.Thread(target=_warmup, daemon=True).start()
    return {"warmup": dict(warm)}


@app.get("/calibrate")
def calibrate():
    """用内置样本快速标定当前 BGE 后端的分级效果（只读）。"""
    from calibrate import CASES
    rows = []
    for text, expected in CASES:
        out = router.classify(text)
        rows.append({"text": text, "expected": expected,
                     "got": out["priority"], "confidence": out["confidence"],
                     "margin": out["margin"], "route": out["route"],
                     "rerank_used": out.get("rerank_used", 0)})
    hit = sum(1 for r in rows if r["expected"] == r["got"])
    return {"backend": router.info()["backend"], "accuracy": hit / max(1, len(rows)),
           "hit": hit, "total": len(rows), "rows": rows}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=os.getenv("HOST", "0.0.0.0"),
                port=int(os.getenv("PORT", "18062")))
