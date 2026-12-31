"""可插拔 embedding 后端：默认只使用调用方提供的 OpenAI 兼容 HTTP 服务（如 BGE-M3）。

参考 museum_guide_agent/src/rag/embedder.py 与 xiaozhi intent_embedding.py：
- 所有向量统一 L2 归一化，后续点积即余弦；
- 支持批量编码，样例库只在首次请求时编码一次并常驻进程；
- 本地 fastembed 仅为显式开启的可选降级（INTENT_LOCAL_EMBEDDING=1），默认关闭；
- 没有任何关键词/正则兜底：后端不可用时由上层 abstain，绝不猜测意图。

环境变量：EMBEDDING_BASE_URL / EMBEDDING_MODEL / EMBEDDING_API_KEY /
EMBEDDING_DIMENSIONS / EMBEDDING_BATCH_SIZE / EMBEDDING_TIMEOUT。
"""

import json
import os
import urllib.request

import numpy as np

from config import load

DEFAULT_HTTP_MODEL = "BAAI/bge-m3"
DEFAULT_LOCAL_MODEL = "BAAI/bge-small-zh-v1.5"


def normalize(vectors):
    arr = np.asarray(vectors, dtype=np.float32)
    if arr.ndim == 1:
        arr = arr.reshape(1, -1)
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    return arr / np.maximum(norms, 1e-12)


class HttpEmbedder:
    """OpenAI 兼容 /v1/embeddings，同时兼容 KSZ BGE 服务的 embeddings 字段。"""

    def __init__(self, base_url, model=DEFAULT_HTTP_MODEL, api_key="dummy",
                 dimensions=0, batch_size=20, timeout=10.0):
        base = base_url.rstrip("/")
        if base.endswith("/embeddings"):
            self.endpoint = base
        elif base.endswith("/v1"):
            self.endpoint = base + "/embeddings"
        else:
            self.endpoint = base + "/v1/embeddings"
        self.model = model
        self.api_key = api_key
        self.dimensions = int(dimensions or 0)
        self.batch_size = max(1, int(batch_size))
        self.timeout = float(timeout)
        self.name = f"http:{model}"

    def encode(self, texts):
        out = []
        for start in range(0, len(texts), self.batch_size):
            batch = list(texts[start:start + self.batch_size])
            payload = {"model": self.model, "input": batch}
            if self.dimensions > 0:
                payload["dimensions"] = self.dimensions
            req = urllib.request.Request(
                self.endpoint, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json",
                         "Authorization": f"Bearer {self.api_key}"})
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            vectors = data.get("embeddings")
            if vectors is None and isinstance(data.get("data"), list):
                items = sorted(data["data"], key=lambda x: x.get("index", 0))
                vectors = [x.get("embedding") for x in items]
            if not isinstance(vectors, list) or len(vectors) != len(batch):
                raise ValueError("embedding 服务返回向量数量不符")
            out.extend(normalize(vectors).tolist())
        return out


class LocalEmbedder:
    """本地 fastembed ONNX 模型，纯 CPU、无外部服务依赖。"""

    def __init__(self, model=DEFAULT_LOCAL_MODEL, cache_dir=""):
        from fastembed import TextEmbedding
        kwargs = {"model_name": model}
        if cache_dir:
            kwargs["cache_dir"] = cache_dir
        self.model = model
        self._impl = TextEmbedding(**kwargs)
        self.name = f"local:{model}"

    def encode(self, texts):
        vectors = list(self._impl.embed(list(texts)))
        if len(vectors) != len(texts):
            raise ValueError("本地模型返回向量数量不符")
        return normalize(vectors).tolist()


def create_embedder(cfg=None):
    """按 Web 下发的配置构造后端；没有可用后端时返回 None（由上层 abstain）。"""
    cfg = cfg or load()
    base = str(cfg.get("embedding_base_url", "")).strip()
    key = str(cfg.get("embedding_api_key", "")).strip()
    if base and key:
        return HttpEmbedder(
            base,
            model=cfg.get("embedding_model", DEFAULT_HTTP_MODEL),
            api_key=key,
            dimensions=cfg.get("embedding_dimensions", 0),
            batch_size=cfg.get("embedding_batch_size", 20),
            timeout=cfg.get("embedding_timeout", 20))
    if os.getenv("INTENT_LOCAL_EMBEDDING", "0") == "1":
        try:
            return LocalEmbedder(
                model=os.getenv("INTENT_LOCAL_MODEL", DEFAULT_LOCAL_MODEL),
                cache_dir=os.getenv("INTENT_MODEL_CACHE", ""))
        except ImportError:
            return None
    return None


def cosine_matrix(query, matrix):
    """归一化后的点积即余弦，query 为 1 维，matrix 为二维。"""
    q = np.asarray(query, dtype=np.float32)
    m = np.asarray(matrix, dtype=np.float32)
    return (m @ q).tolist()


