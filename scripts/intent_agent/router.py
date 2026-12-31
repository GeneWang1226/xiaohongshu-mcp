"""多层 Embedding 意图路由（仅意图识别，不生成话术、不授权、不触达平台）。

参考 xiaozhi-esp32-server/KSZ/server/ksz_guide/intent_embedding.py 与
museum_guide_agent/src/api/device_manual.py：
- 每层按 label 分组样例，一次性编码并常驻内存，同时保留「质心向量」与「逐条样例向量」；
- 判定用归一化向量点积（余弦），取质心与逐条样例的最大值；
- 双闸门：best_score >= threshold 且 best_score - second_score >= margin；
- 层间级联：上一层 confident 才按 action 进入下一层；不自信则 abstain，绝不关键词兜底；
- 输出置信度、margin 与逐层轨迹，便于审计与靠补样例调参。
"""

import json
import os
import threading
from pathlib import Path

import numpy as np

from embedder import cosine_matrix, normalize

SPEC_PATH = Path(__file__).with_name("examples.json")
VALID_PRIORITIES = {"high", "optional", "review", "none", "unknown"}


def load_spec(path=None):
    p = Path(path) if path else SPEC_PATH
    spec = json.loads(p.read_text(encoding="utf-8"))
    layers = spec.get("layers")
    if not isinstance(layers, list) or not 3 <= len(layers) <= 5:
        raise ValueError("意图层数须在 3–5 之间")
    names = [x["name"] for x in layers]
    if len(set(names)) != len(names):
        raise ValueError("层名不能重复")
    for layer in layers:
        labels = layer.get("labels") or {}
        if len(labels) < 2:
            raise ValueError(f"{layer['name']} 至少需要 2 组样例")
        for name, samples in labels.items():
            if not isinstance(samples, list) or len(samples) < 2:
                raise ValueError(f"{layer['name']}.{name} 至少需要 2 条样例")
        if set(layer.get("actions", {})) != set(labels):
            raise ValueError(f"{layer['name']} 的 actions 需覆盖全部 label")
    return spec


class EmbeddingLayer:
    """单层向量分类器：质心 + 逐条样例，双闸门判定。"""

    def __init__(self, spec, defaults, embedder):
        self.name = spec["name"]
        self.desc = spec.get("desc", "")
        # 不同 BGE 服务的余弦分布不同，用环境变量整体缩放便于接入后标定
        scale = float(os.getenv("INTENT_THRESHOLD_SCALE", "1") or 1)
        margin_scale = float(os.getenv("INTENT_MARGIN_SCALE", "1") or 1)
        self.threshold = float(spec.get("threshold", defaults["threshold"])) * scale
        self.margin = float(spec.get("margin", defaults["margin"])) * margin_scale
        self.labels = spec["labels"]
        self.actions = spec["actions"]
        self.on_abstain = spec.get("on_abstain", {"priority": "unknown", "stop": True})
        self.embedder = embedder
        self._centroids = {}
        self._examples = {}
        self._built = False

    def build(self):
        if self._built:
            return
        names, texts = [], []
        for label, samples in self.labels.items():
            names.extend([label] * len(samples))
            texts.extend(samples)
        vectors = normalize(self.embedder.encode(texts))
        offset = 0
        for label, samples in self.labels.items():
            block = vectors[offset:offset + len(samples)]
            offset += len(samples)
            self._centroids[label] = normalize(
                np.mean(block, axis=0).reshape(1, -1))[0].tolist()
            self._examples[label] = block.tolist()
        self._built = True

    def top_examples(self, query, per_label=3):
        """取每个 label 最接近的若干样例，供 rerank 做临界仲裁。"""
        self.build()
        out = []
        for label, texts in self.labels.items():
            vectors = self._examples[label]
            scored = sorted(zip(cosine_matrix(query, vectors), texts), reverse=True)
            out.extend((label, text) for _, text in scored[:per_label])
        return out

    def predict(self, query):
        self.build()
        scores = {}
        for label in self.labels:
            centroid = cosine_matrix(query, [self._centroids[label]])[0]
            example_max = max(cosine_matrix(query, self._examples[label]))
            scores[label] = max(centroid, example_max)
        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        best_label, best_score = ranked[0]
        second_score = ranked[1][1]
        margin = best_score - second_score
        confident = best_score >= self.threshold and margin >= self.margin
        return {
            "layer": self.name, "best_label": best_label,
            "best_score": round(float(best_score), 4),
            "second_score": round(float(second_score), 4),
            "margin": round(float(margin), 4),
            "threshold": self.threshold, "min_margin": self.margin,
            "confident": bool(confident),
            "scores": {k: round(float(v), 4) for k, v in scores.items()},
        }


class IntentRouter:
    def __init__(self, embedder, spec=None, reranker=None):
        self.embedder = embedder
        self.reranker = reranker
        self.spec = spec or load_spec()
        self.layers = {x["name"]: EmbeddingLayer(x, self.spec, embedder)
                       for x in self.spec["layers"]}
        self.entry = self.spec["layers"][0]["name"]
        self.lock = threading.Lock()

    @property
    def available(self):
        return self.embedder is not None

    def info(self):
        return {"available": self.available,
                "backend": self.embedder.name if self.embedder else "",
                "rerank": {"configured": bool(self.reranker and self.reranker.configured),
                           "model": self.reranker.model if self.reranker else ""},
                "version": self.spec.get("version"),
                "threshold": self.spec.get("threshold"),
                "margin": self.spec.get("margin"),
                "layers": [{"name": l["name"], "desc": l.get("desc", ""),
                            "labels": {k: len(v) for k, v in l["labels"].items()},
                            "threshold": self.layers[l["name"]].threshold,
                            "margin": self.layers[l["name"]].margin}
                           for l in self.spec["layers"]],
                "sample_count": sum(len(v) for l in self.spec["layers"]
                                    for v in l["labels"].values())}

    def warmup(self):
        if not self.available:
            return {"built": 0}
        for layer in self.layers.values():
            layer.build()
        return {"built": len(self.layers)}

    def classify(self, text):
        """返回意图分级结果；任何不可用/异常都返回 unknown，不做猜测。"""
        base = {"priority": "unknown", "confidence": 0.0, "margin": 0.0,
                "intent_detail": None, "layers": [], "route": [],
                "backend": self.embedder.name if self.embedder else "",
                "available": self.available, "rerank_used": 0}
        if not self.available or not isinstance(text, str) or not text.strip():
            base["error"] = "no_embedding_backend" if not self.available else "empty_text"
            return base
        try:
            query = normalize(self.embedder.encode([text.strip()]))[0].tolist()
            current, decision, detail = self.entry, None, None
            seen = set()
            while current and current not in seen and len(base["layers"]) < len(self.layers):
                seen.add(current)
                layer = self.layers[current]
                result = layer.predict(query)
                # 临界样本交给 rerank 仲裁一次，仍是纯向量/相关性，不做文本生成
                if (not result["confident"] and base["rerank_used"] == 0
                        and self.reranker and self.reranker.configured
                        and result["best_score"] >= layer.threshold * 0.85):
                    try:
                        ranked = self.reranker.rank_labels(
                            text.strip(), layer.top_examples(query))
                    except Exception as exc:
                        ranked = []
                        result["rerank_error"] = str(exc)[:200]
                    if ranked:
                        base["rerank_used"] = 1
                        top_label, top_score = ranked[0]
                        second = ranked[1][1] if len(ranked) > 1 else 0.0
                        if top_score >= 0.30 and top_score - second >= layer.margin:
                            result["embedding_best"] = [result["best_label"],
                                                        result["best_score"]]
                            result["arbitrated_by"] = "rerank"
                            result["best_label"] = top_label
                            result["best_score"] = round(float(top_score), 4)
                            result["second_score"] = round(float(second), 4)
                            result["margin"] = round(float(top_score - second), 4)
                            result["scores"] = {k: round(float(v), 4) for k, v in ranked}
                            result["confident"] = True
                base["layers"].append(result)
                if result["confident"]:
                    action = dict(layer.actions[result["best_label"]])
                    base["route"].append(f"{current}:{result['best_label']}")
                    if action.get("detail"):
                        detail = {"layer": current, "label": result["best_label"],
                                  "confidence": result["best_score"],
                                  "margin": result["margin"]}
                    if action.get("stop"):
                        decision = action
                        base["confidence"] = result["best_score"]
                        base["margin"] = result["margin"]
                        break
                    current = action.get("next")
                else:
                    base["route"].append(f"{current}:abstain")
                    abstain = dict(layer.on_abstain)
                    # 漏斗式级联：某层不自信时继续下一层，只有末端才真正 abstain
                    if abstain.get("next"):
                        current = abstain["next"]
                        continue
                    decision = abstain
                    base["confidence"] = result["best_score"]
                    base["margin"] = result["margin"]
                    break
            if decision is None:
                decision = {"priority": "unknown", "stop": True}
            priority = decision.get("priority", "unknown")
            if priority not in VALID_PRIORITIES:
                priority = "unknown"
            base["priority"] = priority
            base["intent_detail"] = detail
            return base
        except Exception as exc:
            base["error"] = str(exc)[:300]
            return base
