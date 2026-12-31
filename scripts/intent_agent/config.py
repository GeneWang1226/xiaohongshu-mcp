"""意图 Agent 运行时配置：由 Web 管理台写入共享 data 目录，本服务只读。

密钥只落在这个被 gitignore 的 JSON 文件里，不写进代码/镜像/compose，
对外接口只返回脱敏状态，不返回明文。
"""

import json
import os
from pathlib import Path

CONFIG_PATH = Path(os.getenv("INTENT_AGENT_CONFIG",
                             "/app/docker/data/intent_agent.json"))

DEFAULTS = {
    "embedding_base_url": "https://api.siliconflow.cn/v1/embeddings",
    "embedding_model": "BAAI/bge-m3",
    "embedding_api_key": "",
    "embedding_dimensions": 0,
    "embedding_batch_size": 20,
    "embedding_timeout": 20,
    "rerank_url": "https://api.siliconflow.cn/v1/rerank",
    "rerank_model": "BAAI/bge-reranker-v2-m3",
    "rerank_enabled": True,
    "threshold_scale": 1.0,
    "margin_scale": 1.0,
}

BOOL_KEYS = ("rerank_enabled",)
INT_KEYS = ("embedding_dimensions", "embedding_batch_size")
FLOAT_KEYS = ("embedding_timeout", "threshold_scale", "margin_scale")


def load():
    cfg = dict(DEFAULTS)
    try:
        data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            cfg.update({k: v for k, v in data.items() if k in DEFAULTS})
    except (OSError, ValueError):
        pass
    # 环境变量仅作部署期默认值，Web 配置优先
    for env, key in (("EMBEDDING_BASE_URL", "embedding_base_url"),
                     ("EMBEDDING_MODEL", "embedding_model"),
                     ("EMBEDDING_API_KEY", "embedding_api_key"),
                     ("RERANK_URL", "rerank_url"),
                     ("RERANK_MODEL", "rerank_model")):
        if os.getenv(env) and not cfg.get(key):
            cfg[key] = os.environ[env]
    return cfg


def save(patch):
    if not isinstance(patch, dict):
        raise ValueError("配置须为对象")
    cfg = load()
    for key in DEFAULTS:
        if key not in patch:
            continue
        value = patch[key]
        if key in BOOL_KEYS:
            if not isinstance(value, bool):
                raise ValueError(f"{key} 须为布尔值")
        elif key in INT_KEYS:
            value = int(value)
            if value < 0:
                raise ValueError(f"{key} 不能为负")
        elif key in FLOAT_KEYS:
            value = float(value)
            if value < 0:
                raise ValueError(f"{key} 不能为负")
        else:
            value = str(value).strip()
            if key.endswith("_url") and not value.startswith(("http://", "https://")):
                raise ValueError(f"{key} 须为 http/https 地址")
        cfg[key] = value
    cfg["embedding_batch_size"] = max(1, min(cfg["embedding_batch_size"], 100))
    cfg["embedding_timeout"] = max(1.0, min(cfg["embedding_timeout"], 120.0))
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n",
                           encoding="utf-8")
    try:
        CONFIG_PATH.chmod(0o600)
    except OSError:
        pass
    return public(cfg)


def public(cfg=None):
    cfg = cfg or load()
    out = {k: v for k, v in cfg.items() if k != "embedding_api_key"}
    key = str(cfg.get("embedding_api_key", ""))
    out["api_key_set"] = bool(key)
    out["api_key_hint"] = ("*" * 6 + key[-4:]) if len(key) > 4 else ""
    out["config_path"] = str(CONFIG_PATH)
    return out
