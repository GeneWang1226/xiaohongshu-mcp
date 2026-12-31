# 意图识别 Agent（Intent Agent）

> 独立服务，端口 `18062`。**只做意图识别**：把一条评论 / 私信文本映射为分级与逐层判定轨迹。
> 不生成话术、不授权、不调用小红书 MCP 工具、不向平台发出任何请求。

## 1. 定位与边界

| 项目 | 说明 |
|---|---|
| 服务形态 | 独立 FastAPI 服务（`scripts/intent_agent/`），由 Docker Compose 管理 |
| 是否 MCP | **否**。不注册到 `~/.codebuddy/mcp.json`，不在 18061 的 `/mcp` 里暴露工具 |
| 唯一职责 | 文本 → `priority`（意图分级）+ `route` / `layers` / `confidence` / `margin` / `intent_detail` |
| 唯一外部依赖 | 调用方提供的 OpenAI 兼容 `embeddings` 接口与 `rerank` 接口（当前为 SiliconFlow BGE-M3 / BGE-Reranker-v2-M3） |
| 明确不做 | 关键词匹配、正则规则、LLM 文本生成、自动回复、自动授权、改收件箱、写回复账本 |
| 失败闭合 | 后端不可用 / 异常 / 置信度不足一律返回 `unknown`，由消息中心的分类护栏拦住，**绝不退回关键词猜测** |

消费方有两个：

- `browse-web`（18061）消息中心的 `message_center.py`：批量把新收录评论交给 Agent 分级；
- 管理台「Agent 测试区」：人工输入文本做只读验证与标定。

```mermaid
flowchart LR
    UI[18061 管理台 / Agent 测试区] -->|/api/intent/*| API[intent_api.py 只读代理]
    MC[message_center.py 消息中心] -->|POST /classify/batch| AG[18062 intent-agent]
    API -->|转发 classify / calibrate / health| AG
    AG -->|HTTPS embeddings| EMB[BAAI/bge-m3]
    AG -.临界仲裁.->|HTTPS rerank| RR[BAAI/bge-reranker-v2-m3]
    AG -.不调用.-> XHS[18060 xiaohongshu-mcp]
    style XHS stroke-dasharray: 4 4,opacity:.5
```

## 2. 四层向量漏斗

样例库 `examples.json` 定义 4 层（`router.load_spec()` 要求 3–5 层），共 163 条中文样例：

| 顺序 | 层 | 职责 | label（样例数） | 阈值 | margin |
|---|---|---|---|---|---|
| 1 | `safety` | 风险敏感 / 正常评论二分类，命中风险直接终止转人工 | `risk`(18) / `normal`(28) | 0.70 | 0.02 |
| 2 | `business` | 业务咨询 / 非商业互动二分类 | `business`(25) / `casual`(27) | 0.60 | 0.025 |
| 3 | `interaction` | 高质量互动 / 泛泛互动二分类 | `quality`(18) / `shallow`(21) | 0.58 | 0.02 |
| 4 | `business_type` | 业务咨询细分，只输出意图标签，不改优先级 | `price_purchase`(8) / `cooperation`(6) / `booking_custom`(6) / `after_sales`(6) | 0.60 | 0.02 |

默认闸门为 `threshold: 0.58` / `margin: 0.02`，各层可覆盖。

### 单层如何判定

1. **构建（一次，常驻）**：把该层所有 label 的样例一次性批量编码，L2 归一化后按 label 存「质心向量」＋「逐条样例向量」。`POST /warmup` 可显式触发，`/health.warmup.built` 显示已预热层数。
2. **打分**：查询文本同样归一化，逐 label 取 `max(cos(q, centroid), max(cos(q, 样例)))`；归一化后的点积即余弦。
3. **双闸门**：`best_score >= threshold` 且 `best_score - second_score >= margin` 才算 `confident`。
4. **级联**：
   - `confident` → 取 `actions[best_label]`：`stop: true` 输出 `priority` 结束；有 `next` 则进入下一层；`detail: true` 额外输出 `intent_detail`（业务细分标签）。
   - 不自信 → 按 `on_abstain.next` **继续下一层**（漏斗式 abstain），只有末端仍未达闸门才判 `unknown`。
   - 例："哈哈哈" 的轨迹是 `safety:abstain → business:casual → interaction:shallow`，第一层不自信并没有直接放弃。

### rerank 临界仲裁

只在同时满足以下条件时触发，且**一次分类最多一次**：某层未达闸门、`best_score >= layer.threshold * 0.85`、rerank 已配置且启用。

取该层每个 label 最接近的 3 条样例作为 `documents` 交给 rerank，按 label 取最高 `relevance_score`；只有 `top >= 0.30` 且领先第二名 `>= layer.margin` 才改判，并在该层结果里标 `arbitrated_by: rerank` 与 `embedding_best`。rerank 异常只记录 `rerank_error`，不影响 embedding 主判定。

### 输出分级

| `priority` | 含义 | 消息中心处理 |
|---|---|---|
| `high` | 业务咨询 | 必进回复候选池（附 `intent_detail` 细分标签） |
| `optional` | 高质量互动 | 按独立小配额 `interaction_candidate_cap` 挑选 |
| `review` | 风险敏感 | 不进候选，转人工复核，写 `ignored` 账本 |
| `none` | 噪声 / 泛泛互动 | 不进候选，显式记 `ignored` |
| `unknown` | 未判定 | **分类护栏拦住自动发送**，需人工改标或重新分级 |

## 3. 样例库与标定

`scripts/intent_agent/examples.json` 顶层字段：

```json
{
  "version": 1,
  "note": "说明",
  "threshold": 0.58,
  "margin": 0.02,
  "layers": [
    {
      "name": "safety",
      "desc": "层职责说明",
      "threshold": 0.7,
      "margin": 0.02,
      "labels": {"risk": ["..."], "normal": ["..."]},
      "actions": {"risk": {"priority": "review", "stop": true},
                  "normal": {"next": "business"}},
      "on_abstain": {"next": "business"}
    }
  ]
}
```

校验约束：3–5 层、层名唯一、每层 ≥2 个 label、每个 label ≥2 条样例、`actions` 必须覆盖全部 label；层内样例不应跨 label 重复。

**调参顺序（参考项目经验）**：先补代表性样例与易混淆对照样例 → 跑校准 → 仍不够再动阈值。参考项目明确删掉过关键词路由，本 Agent 也没有任何关键词 / 正则兜底。

- 校准集：`scripts/intent_agent/calibrate.py` 的 19 条标注样本（6 `high` / 3 `review` / 5 `none` / 5 `optional`），当前 BGE-M3 后端 **19/19**。
- Web 入口：管理台「Agent 测试区 → 跑校准样本」，或 `POST /api/intent/calibrate`。
- 阈值整体缩放：Web 配置 `threshold_scale`，或部署期 `INTENT_THRESHOLD_SCALE` / `INTENT_MARGIN_SCALE`。换 embedding 模型后余弦分布会变，先标定再上生产分级。

## 4. 配置与密钥

**密钥由 Web 接管，不写进代码 / 镜像 / compose / 仓库。**

链路：管理台「消息与评论 → 意图 Agent」填 API 密钥 → `POST /api/intent/config`（18061）→ `POST /config`（18062）→ 落盘 `docker/data/intent_agent.json`（权限 `0600`，已被 gitignore）→ 重建 embedder / reranker 并异步预热样例向量。`GET /config` 只返回 `api_key_set` 与 `api_key_hint`（`******` + 后 4 位），不返回明文。

| 键 | 默认值 | 说明 |
|---|---|---|
| `embedding_base_url` | `https://api.siliconflow.cn/v1/embeddings` | 也接受 `/v1` 或 host 前缀，会自动补 `/v1/embeddings` |
| `embedding_model` | `BAAI/bge-m3` | embeddings 模型名 |
| `embedding_api_key` | 空 | **唯一敏感项**，Web 表单留空表示不修改（接口直接传空串会清空）；embeddings 与 rerank 共用 |
| `embedding_dimensions` | `0` | 0 表示不传 dimensions |
| `embedding_batch_size` | `20` | 样例库批量编码大小（1–100） |
| `embedding_timeout` | `20` | HTTP 超时秒数（1–120，rerank 上限 60） |
| `rerank_url` | `https://api.siliconflow.cn/v1/rerank` | rerank 接口 |
| `rerank_model` | `BAAI/bge-reranker-v2-m3` | rerank 模型名 |
| `rerank_enabled` | `true` | 关闭后完全不走临界仲裁 |
| `threshold_scale` | `1.0` | 各层阈值整体缩放 |
| `margin_scale` | `1.0` | 各层 margin 整体缩放 |

环境变量（部署期默认值，Web 配置优先）：`INTENT_AGENT_CONFIG`（配置文件路径）、`PORT`、`EMBEDDING_BASE_URL` / `EMBEDDING_MODEL` / `EMBEDDING_API_KEY`、`RERANK_URL` / `RERANK_MODEL`；管理台侧 `INTENT_AGENT_URL`（容器内为 `http://intent-agent:18062`）。`INTENT_LOCAL_EMBEDDING=1` 可显式启用本地 fastembed 降级（`BAAI/bge-small-zh-v1.5`），默认关闭，用于无外部服务时调试。

## 5. HTTP 接口

### 18062 原生接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | `available` / `backend` / `rerank` / `layers` / `sample_count` / `warmup` / 缩放系数 |
| GET | `/config` | 脱敏后的配置视图 |
| POST | `/config` | 增量更新配置（patch），成功后热重载后端 |
| GET | `/layers` | 同 `router.info()`，层定义与样例数 |
| POST | `/classify` | `{"text": "..."}` → 单条完整结果 |
| POST | `/classify/batch` | `{"texts": [...]}` → 结果数组，最多 50 条 |
| POST | `/warmup` | 触发样例向量预热（异步） |
| GET | `/calibrate` | 内置 19 条标注集校准，`accuracy` / `rows` |
| GET | `/docs` | FastAPI 自动文档 |

### 18061 代理接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/intent/overview` | Agent 健康 + 脱敏配置 + 消息中心策略与分级统计 |
| POST | `/api/intent/config` | 转发配置 patch |
| POST | `/api/intent/reclassify` | 强制重算收件箱分级（会写收件箱，非测试区接口） |
| POST | `/api/intent/mark` | 人工改标（会写收件箱） |
| POST | `/api/intent/calibrate` | 转发校准 |
| POST | `/api/intent/classify` | **测试区**：单条，含 2000 字上限校验 |
| POST | `/api/intent/classify/batch` | **测试区**：数组或换行文本，1–50 条，结果附带原文 `text` |
| POST | `/api/intent/warmup` | **测试区**：触发预热 |

代理层异常返回 `502` + `detail: 意图 Agent 不可达: ...`；校验失败返回 `400`。

```bash
# 单条测试（走管理台代理）
curl -s -X POST http://localhost:18061/api/intent/classify \
  -H 'Content-Type: application/json' \
  --data '{"text":"这个卖多少钱呀，有价目表吗"}'

# 批量测试
curl -s -X POST http://localhost:18061/api/intent/classify/batch \
  -H 'Content-Type: application/json' \
  --data '{"texts":["哈哈哈","你们这是虚假宣传吧，我要投诉"]}'

# 直接访问 Agent 健康
curl -s http://localhost:18062/health
```

`/classify` 响应关键字段：

| 字段 | 说明 |
|---|---|
| `priority` | 五档分级之一 |
| `confidence` / `margin` | 最终判定层的 `best_score` 与领先幅度 |
| `route` | 如 `["safety:normal","business:business","business_type:price_purchase"]` |
| `layers[]` | 每层 `best_label` / `best_score` / `second_score` / `margin` / `threshold` / `min_margin` / `confident` / `scores`，可选 `arbitrated_by` / `rerank_error` |
| `intent_detail` | 业务细分（层 / label / confidence / margin），无细分为 `null` |
| `rerank_used` | 0 / 1，本次分类是否触发过仲裁 |
| `backend` / `available` / `error` | 后端标识、可用状态、异常原因 |

## 6. Web 测试区

管理台 18061 顶部第 4 个分区「Agent 测试区」，4 张卡片，全部只读：

1. **向量后端**：后端名、4 层配置（label 样例数 / 阈值 / margin / 职责）、样例总数、预热层数、密钥脱敏状态；「重新预热样例向量」触发 `/warmup`。
2. **单条测试**：输入文本或点 6 个快捷样例 → 展示分级、置信度、margin、路由轨迹、rerank 是否触发、意图细分、后端；下方逐层卡片显示每个 label 的余弦得分条与双闸门参数；可展开原始 JSON。
3. **批量测试**：每行一条，最多 50 条；「填入示例集」给 10 条覆盖各档的文本，结果表格对照文本 / 分级 / 置信度 / margin / 轨迹 / rerank / 细分。
4. **校准样本**：跑内置标注集，显示命中率、后端与逐行期望/实得，偏差行标红。

测试区只调 embeddings / rerank：**不读收件箱、不写回复账本、不改配置、不触达平台**。校准与预热同样只读（预热仅重建内存向量）。

## 7. 与消息中心的衔接

- `agent_classify_batch()` 一次最多送 50 条到 `/classify/batch`；返回数量不符或异常时整批标 `unknown`，不关键词兜底。
- 落库字段：`reply_priority`、`intent_confidence`、`intent_route`、`intent_detail`、`classify_reason`、`classified_at`；人工改标写 `category_override`，之后不再被自动重算覆盖。
- 回复策略：`business_first`（默认，业务优先 + 少量互动）/ `business_only` / `manual`（只分类不改执行）；互动独立小配额 `interaction_candidate_cap`。
- `BLOCKED_PRIORITIES = ("none", "review", "unknown")` 拦住自动发送；忽略项写 `ignored` 事件进 append-only 账本便于复盘；`dry_run`、逐条授权、每日上限、最小间隔、`uncertain` 不自动重发等护栏不变。
- 分类结果只决定「要不要进候选池」，**话术仍由人工预置、逐条授权**。

## 8. 部署与开发

```bash
# 容器（compose.yaml 定义 intent-agent 18062、browse-web 18061）
cd docker && docker compose up -d --build intent-agent browse-web
docker logs -f intent-agent

# 本机开发
cd scripts/intent_agent
uv sync
INTENT_AGENT_CONFIG=/tmp/intent_agent.json PORT=18062 .venv/bin/python run.py
curl -s -X POST http://127.0.0.1:18062/config \
  -H 'Content-Type: application/json' --data '{"embedding_api_key":"<你的密钥>"}'
```

依赖：`fastapi` / `uvicorn` / `numpy`（`fastembed` 仅本地降级用）。镜像基于 `ghcr.io/astral-sh/uv:python3.13-bookworm-slim`，`uv sync --frozen --no-dev`。`intent-agent` 与 `browse-web` 共享 `./data:/app/docker/data`，所以 Web 下发的配置对 Agent 可见。

回归测试：

```bash
cd scripts/intent_agent && .venv/bin/python -m unittest test_router          # 9 个纯向量路由单测
cd scripts/browse_web  && .venv/bin/python -m unittest discover -s . -p "test_*.py"  # 39 个（含 9 个代理层）
cd scripts/intent_agent && INTENT_LOCAL_EMBEDDING=1 uv run python calibrate.py        # 可选：真实模型校准
```

## 9. 排障

| 现象 | 原因 | 处理 |
|---|---|---|
| `/health.available=false`，`backend` 为空 | 密钥未下发或 embedding URL 未配置 | 在「消息与评论 → 意图 Agent」填密钥并保存 |
| `warmup.built=0` 且 `warmup.error` 有值 | embeddings 接口不可达 / 模型名错误 / 超时 | 检查接口 URL、模型、网络、`embedding_timeout`，再点「重新预热」 |
| 大量 `unknown` | 阈值缩放过高、样例覆盖不足、换了模型 | 跑校准样本 → 补易混淆对照样例 → 再调 `threshold_scale` |
| 问价被判 `review` | 风险层与问价样例向量接近 | 补「正常问价」与「投诉维权」对照样例，靠 rerank 仲裁消解 |
| 层结果有 `rerank_error` | rerank 接口失败 | 不影响 embedding 主判定；检查 rerank URL / 模型 / 密钥，或临时关 `rerank_enabled` |
| 管理台测试区返回 502 | 18062 容器未启动或 `INTENT_AGENT_URL` 解析失败 | `docker ps` / `docker compose up -d intent-agent` |
| 收件箱一直「未分类」 | Agent 未就绪或轮询未开 | 先确认 `/health`，再「重新分级收件箱」；不会自动补发回复 |

## 10. 参考来源

| 来源 | 借鉴点 |
|---|---|
| `museum_guide_agent/src/api/device_manual.py:189-200` | 98 正例 + 45 对照反例、余弦点积、`0.6` 阈值 + `0.03` margin、`lru_cache` 一次编码 |
| `museum_guide_agent/AGENTS.md:53-59` | 「三层 Embedding 意图识别」的跨仓架构规约 |
| `xiaozhi-esp32-server/KSZ/server/ksz_guide/intent_embedding.py:464-696` | 按 label 算质心 + 保留逐条样例、`max(cosine)` 排序、`0.72` / `0.04` 双闸门、输出 `route` / `confidence` / `margin` |
| 参考项目 CHANGELOG | 删掉关键词路由、靠补样例而非调正则来调参 |

本服务的差异：4 层漏斗式 abstain（不自信继续下一层）、临界 rerank 仲裁、意图细分层、密钥 Web 接管与配置热重载、失败闭合的只读代理测试区。
