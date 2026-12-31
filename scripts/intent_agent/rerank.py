"""SiliconFlow BGE-Reranker 客户端：只在向量双闸门临界时做意图仲裁。

不参与常规判定、不生成任何文本；只是把「query + 候选标签的代表样例」交给
rerank 打分，按 label 取最高 relevance_score，用于消解 embedding 的边界误判。
"""

import json
import urllib.request

from config import load


class RerankClient:
    def __init__(self, cfg=None):
        cfg = cfg or load()
        self.url = str(cfg.get("rerank_url", "")).strip()
        self.model = str(cfg.get("rerank_model", "BAAI/bge-reranker-v2-m3"))
        self.api_key = str(cfg.get("embedding_api_key", "")).strip()
        self.enabled = bool(cfg.get("rerank_enabled", True))
        self.timeout = min(float(cfg.get("embedding_timeout", 20)), 60)
        self.name = f"rerank:{self.model}"

    @property
    def configured(self):
        return bool(self.enabled and self.url and self.api_key)

    def rank_labels(self, query, labeled_texts):
        """labeled_texts: [(label, text)]；返回按最高分排序的 [(label, score)]。"""
        if not self.configured or not labeled_texts:
            return []
        payload = {"model": self.model, "query": query,
                   "documents": [t for _, t in labeled_texts],
                   "top_n": len(labeled_texts)}
        req = urllib.request.Request(
            self.url, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {self.api_key}"})
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        results = data.get("results") or []
        best = {}
        for item in results:
            idx = int(item.get("index", -1))
            if not 0 <= idx < len(labeled_texts):
                continue
            label = labeled_texts[idx][0]
            score = float(item.get("relevance_score", 0))
            best[label] = max(best.get(label, 0.0), score)
        return sorted(best.items(), key=lambda x: x[1], reverse=True)
