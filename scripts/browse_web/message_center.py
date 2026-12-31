"""消息与评论管理：低频只读轮询、意图分级、逐条授权回复，以真实请求账本防重复回复。

设计约束（与发帖调度一致）：
- 轮询与自动回复默认全部关闭（poll_enabled=False / enabled=False / dry_run=True），
  服务启动或重启后不会自行向小红书发出任何请求，必须显式打开开关。
- 轮询优先用 get_unread_count（只读、不清未读）；只有开启 fetch_notifications
  且「评论和@」有未读时才调 list_notifications（会清未读），模拟低频查看消息。
- 不追求全部回复：分级由独立的多层 Embedding 意图 Agent（18062，纯向量、无关键词）
  给出，只有「业务优先 + 少量互动」候选池里的条目才进入起草流程，忽略也会写入账本。
  Agent 仅做意图识别，本模块只消费结果，不生成话术、不自动授权。
- 回复是写入动作：话术由人工预置，默认未授权；只有 enabled=True 且 dry_run=False
  且逐条授权、满足每日上限与最小间隔后才会真实提交；噪声与风险条目另有分类护栏，
  需人工改标后才可能发出。
- 任何真实回复请求先写 intent 到 append-only + fsync 账本，收到结果写 result；
  崩溃留下无 result 的 intent，或请求结果未知时标 uncertain，绝不自动重发，
  需人工 resolve_uncertain_reply 确认。
"""

import fcntl
import hashlib
import json
import os
import random
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from scheduler import DATA_DIR, load_json, save_json

DEFAULT_MESSAGE_CONFIG = {
    "poll_enabled": False,
    "enabled": False,
    "dry_run": True,
    "poll_interval_hours": 3,
    "poll_jitter_min": 10,
    "poll_jitter_max": 30,
    "active_start": "09:00",
    "active_end": "21:00",
    "fetch_notifications": True,
    "notification_limit": 20,
    "max_replies_per_day": 3,
    "min_reply_gap_hours": 2,
    "reply_policy": "business_first",
    "interaction_candidate_cap": 1,
}

REPLY_POLICIES = {
    "business_first": "业务优先 + 少量互动",
    "business_only": "只排业务咨询",
    "manual": "只做分类，不改执行",
}

PRIORITY_TEXT = {
    "high": "业务咨询",
    "optional": "高质量互动",
    "review": "风险·需复核",
    "none": "噪声·不回",
    "unknown": "未分类",
}

REPLY_STATUS_TEXT = {
    "pending": "待授权/待发送",
    "done": "已回复",
    "uncertain": "结果未知·需确认",
    "cancelled": "已取消",
}

TIME_RE = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d")
# 不进候选池的分级；人工改标（category_override）后可解除
BLOCKED_PRIORITIES = ("none", "review", "unknown")


def intent_agent_url():
    return os.getenv("INTENT_AGENT_URL", "http://127.0.0.1:18062").rstrip("/")


_HEALTH_CACHE = {"ts": 0.0, "data": {}}


def agent_health():
    """读取独立意图 Agent 的健康与层级信息；不可用时不抛异常，10 秒内复用缓存。"""
    now = time.monotonic()
    if now - _HEALTH_CACHE["ts"] < 10 and _HEALTH_CACHE["data"]:
        return _HEALTH_CACHE["data"]
    try:
        with urllib.request.urlopen(intent_agent_url() + "/health", timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        data = data if isinstance(data, dict) else {"available": False}
    except Exception as exc:
        data = {"available": False, "error": str(exc)[:200]}
    _HEALTH_CACHE.update(ts=now, data=data)
    return data


def agent_classify_batch(texts):
    """一次性把多条文本交给独立 Agent 做纯向量意图识别。

    后端不可用或置信度不足时 Agent 返回 unknown；这里绝不退回关键词匹配。
    """
    if not texts:
        return []
    try:
        body = json.dumps({"texts": list(texts[:50])}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(intent_agent_url() + "/classify/batch",
                                     data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, list) or len(data) != len(texts):
            raise RuntimeError("意图 Agent 返回结果数量不符")
        return data
    except Exception as exc:
        return [{"priority": "unknown", "error": str(exc)[:200]} for _ in texts]


def default_paths():
    return {
        "config": DATA_DIR / "message_config.json",
        "state": DATA_DIR / "message_state.json",
        "inbox": DATA_DIR / "message_inbox.json",
        "replies": DATA_DIR / "message_replies.json",
        "ledger": DATA_DIR / "reply_ledger.jsonl",
        "lock": DATA_DIR / "message.lock",
    }


def read_jsonl_all(path):
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    out = []
    for line in lines:
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


def parse_hhmm(value):
    hh, mm = map(int, value.split(":"))
    return hh, mm


def parse_jsonrpc(raw):
    """兼容纯 JSON 与 SSE（data: {...}）两种 Streamable HTTP 响应。"""
    text = raw.strip()
    if text.startswith("event:") or text.startswith("data:"):
        for line in text.splitlines():
            if line.startswith("data:"):
                try:
                    return json.loads(line[5:].strip())
                except ValueError:
                    continue
        raise RuntimeError("无法解析 SSE 响应")
    return json.loads(text)


class _LockFd:
    def __init__(self, fd):
        self.fd = fd

    def __enter__(self):
        return self.fd

    def __exit__(self, *_args):
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)


class MessageCenter:
    """只读轮询 + 授权回复，可与发帖调度共用同一 browse_scheduler 避免浏览器并发。"""

    def __init__(self, paths=None, caller=None, browse_scheduler=None):
        self.paths = paths or default_paths()
        self.browse_scheduler = browse_scheduler
        self.caller = caller or self._mcp_call
        self.lock = threading.RLock()
        self.config = {**DEFAULT_MESSAGE_CONFIG, **load_json(self.paths["config"], {})}
        self.state = load_json(self.paths["state"], {})
        self.inbox = load_json(self.paths["inbox"], [])
        self.replies = load_json(self.paths["replies"], [])
        if not isinstance(self.inbox, list):
            self.inbox = []
        if not isinstance(self.replies, list):
            self.replies = []
        self.stop_flag = threading.Event()
        self.thread = None
        self.recover()

    # ---------- 持久化 ----------

    def _file_lock(self):
        path = self.paths["lock"]
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return _LockFd(fd)

    def _append_event(self, event):
        event = {"ts": datetime.now().isoformat(timespec="seconds"), **event}
        path = self.paths["ledger"]
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._file_lock():
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(event, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
        return event

    def _save_replies(self):
        save_json(self.paths["replies"], self.replies)

    def _save_inbox(self):
        save_json(self.paths["inbox"], self.inbox)

    def _save_state(self):
        save_json(self.paths["state"], self.state)

    # ---------- 上游 MCP 调用 ----------

    def _mcp_call(self, tool, arguments):
        base = os.getenv("XHS_BASE_URL", "http://127.0.0.1:18060").rstrip("/")
        body = json.dumps({"jsonrpc": "2.0", "id": str(uuid.uuid4())[:8],
                           "method": "tools/call",
                           "params": {"name": tool, "arguments": arguments}},
                          ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            base + "/mcp", data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "Accept": "application/json, text/event-stream"})
        with urllib.request.urlopen(req, timeout=120) as resp:
            raw = resp.read().decode("utf-8")
        data = parse_jsonrpc(raw)
        if "error" in data:
            raise RuntimeError(str(data["error"])[:500])
        result = data.get("result", {})
        content = result.get("content") or []
        text = content[0].get("text", "") if content and isinstance(content[0], dict) else ""
        if result.get("isError"):
            raise RuntimeError(text[:500] or "上游工具返回错误")
        try:
            return json.loads(text)
        except (ValueError, TypeError):
            return {"text": text}

    def _try_call(self, tool, arguments):
        try:
            return True, self.caller(tool, arguments), ""
        except Exception as exc:  # 网络异常时请求可能已到达，交由调用方按 unknown 处理
            return False, None, str(exc)[:500]

    # ---------- 配置 ----------

    def normalized_config(self):
        return {k: self.config.get(k, v) for k, v in DEFAULT_MESSAGE_CONFIG.items()}

    def update_config(self, patch):
        cfg = self.normalized_config()
        for key in DEFAULT_MESSAGE_CONFIG:
            if key in patch:
                cfg[key] = patch[key]
        for key in ("poll_enabled", "enabled", "dry_run", "fetch_notifications"):
            if not isinstance(cfg[key], bool):
                raise ValueError(f"{key} 必须是布尔值")
        for key in ("active_start", "active_end"):
            if not isinstance(cfg[key], str) or not TIME_RE.fullmatch(cfg[key].strip()):
                raise ValueError(f"{key} 格式须为 HH:MM")
            cfg[key] = cfg[key].strip()
        if parse_hhmm(cfg["active_end"]) <= parse_hhmm(cfg["active_start"]):
            raise ValueError("active_end 必须晚于 active_start")
        for key in ("poll_interval_hours", "poll_jitter_min", "poll_jitter_max",
                    "notification_limit", "max_replies_per_day", "min_reply_gap_hours",
                    "interaction_candidate_cap"):
            try:
                cfg[key] = int(cfg[key])
            except (TypeError, ValueError):
                raise ValueError(f"{key} 必须是整数")
        for key in ("poll_interval_hours", "poll_jitter_min", "poll_jitter_max",
                    "notification_limit", "max_replies_per_day"):
            if cfg[key] < 1:
                raise ValueError(f"{key} 必须大于 0")
        if cfg["min_reply_gap_hours"] < 0 or cfg["poll_jitter_max"] < cfg["poll_jitter_min"]:
            raise ValueError("最小回复间隔或抖动范围非法")
        if not 0 <= cfg["interaction_candidate_cap"] <= 20:
            raise ValueError("互动候选配额须在 0–20 之间")
        if cfg["reply_policy"] not in REPLY_POLICIES:
            raise ValueError("reply_policy 须为 business_first / business_only / manual")
        with self.lock:
            self.config = cfg
            save_json(self.paths["config"], cfg)
            self._append_event({"event": "config", "config": cfg})
        return self.normalized_config()

    # ---------- 账本回放与恢复 ----------

    def _replay_ledger(self):
        intents, results, resolutions = {}, {}, {}
        for ev in read_jsonl_all(self.paths["ledger"]):
            kind = ev.get("event")
            if kind == "intent" and ev.get("mode") == "real":
                intents[ev.get("execution_id")] = ev
            elif kind == "result":
                results[ev.get("execution_id")] = ev
            elif kind == "resolution":
                resolutions[ev.get("reply_id")] = ev
        state = {}
        for r in self.replies:
            rid = r.get("id")
            own_intents = [i for i in intents.values() if i.get("reply_id") == rid]
            own_results = {eid: x for eid, x in results.items()
                           if x.get("reply_id") == rid}
            success = any(x.get("status") == "success" for x in own_results.values())
            unknown = any(x.get("status") == "unknown" for x in own_results.values())
            inflight = any(i.get("execution_id") not in own_results for i in own_intents)
            res = resolutions.get(rid, {}).get("resolution")
            if success or res == "done":
                state[rid] = {"status": "done", "result": next(
                    (x for x in own_results.values() if x.get("status") == "success"), None)}
            elif res == "cancelled":
                state[rid] = {"status": "cancelled"}
            elif res == "retry":
                state[rid] = {"status": "pending"}
            elif unknown or inflight:
                state[rid] = {"status": "uncertain"}
            else:
                state[rid] = {"status": "pending"}
        return state

    def recover(self):
        with self.lock:
            ledger_state = self._replay_ledger()
            for r in self.replies:
                st = ledger_state.get(r.get("id"))
                if st:
                    r["status"] = st["status"]
                    if st.get("result"):
                        r["result_summary"] = st["result"].get("response_summary", "")
            self._save_replies()
            self._append_event({"event": "recover", "replies": len(self.replies)})
        self.classify_inbox()

    # ---------- 意图分级与候选池 ----------

    def category_counts(self):
        counts = {k: 0 for k in PRIORITY_TEXT}
        for m in self.inbox:
            key = m.get("reply_priority") or "unknown"
            counts[key] = counts.get(key, 0) + 1
        return counts

    def _ignored_ids(self):
        return {ev.get("message_id") for ev in read_jsonl_all(self.paths["ledger"])
                if ev.get("event") == "ignored"}

    def _log_ignored_locked(self):
        """把「不回」也作为显式决策写进账本，便于复盘且不会重复记录。"""
        cfg = self.normalized_config()
        known, added = self._ignored_ids(), 0
        for m in self.inbox:
            priority = m.get("reply_priority")
            if priority not in ("none", "review") or m.get("id") in known:
                continue
            self._append_event({"event": "ignored", "message_id": m.get("id"),
                                "comment_id": m.get("comment_id", ""),
                                "reply_priority": priority,
                                "reason": m.get("classify_reason", ""),
                                "policy": cfg["reply_policy"]})
            known.add(m.get("id"))
            added += 1
        return added

    @staticmethod
    def _apply_classification(item, result):
        """把向量路由结果写回收件箱条目（只读标记，不产生任何平台请求）。"""
        route = "/".join(result.get("route") or [])
        detail = (result.get("intent_detail") or {}).get("label", "")
        item["reply_priority"] = result.get("priority", "unknown")
        item["classify_reason"] = (f"向量路由:{route}" if route
                                   else f"未判定:{result.get('error', '置信度不足')}")
        item["intent_confidence"] = result.get("confidence", 0)
        item["intent_margin"] = result.get("margin", 0)
        item["intent_detail"] = detail
        item["intent_route"] = route
        item["intent_backend"] = result.get("backend", "")
        item["classified_at"] = datetime.now().isoformat(timespec="seconds")

    def classify_inbox(self, force=False):
        """批量调用独立意图 Agent 重算分级；人工改标过的条目永不覆盖。

        Agent 不可用或某层置信度不足会返回 unknown，不猜测、不退回关键词。
        """
        with self.lock:
            targets = [m for m in self.inbox
                       if not m.get("category_override")
                       and (force or not m.get("reply_priority")
                            or m.get("reply_priority") == "unknown")]
            changed = 0
            for start in range(0, len(targets), 50):
                batch = targets[start:start + 50]
                texts = [m.get("comment_text") or m.get("title", "") for m in batch]
                for item, result in zip(batch, agent_classify_batch(texts)):
                    if isinstance(result, dict):
                        self._apply_classification(item, result)
                        changed += 1
            if changed:
                self._save_inbox()
            logged = self._log_ignored_locked()
            return {"classified": changed, "ignored_logged": logged,
                    "counts": self.category_counts()}

    def mark_category(self, message_id, priority):
        """人工纠正漏判/误判：只有显式改标才能让噪声或风险条目进入回复流程。"""
        if priority not in PRIORITY_TEXT or priority == "unknown":
            raise ValueError("priority 须为 high / optional / review / none")
        with self.lock:
            for m in self.inbox:
                if m.get("id") == message_id:
                    m["reply_priority"] = priority
                    m["classify_reason"] = "人工改标"
                    m["category_override"] = True
                    m["classified_at"] = datetime.now().isoformat(timespec="seconds")
                    cid = m.get("comment_id") or m.get("id")
                    for r in self.replies:
                        if r.get("comment_id") == cid and r.get("status") == "pending":
                            r["reply_priority"] = priority
                            r["manual_override"] = True
                            r.pop("policy_skip_logged", None)
                    self._save_inbox()
                    self._save_replies()
                    self._append_event({"event": "category_override",
                                        "message_id": message_id,
                                        "comment_id": m.get("comment_id", ""),
                                        "reply_priority": priority})
                    return m
        raise ValueError(f"收件箱条目不存在: {message_id}")

    def reply_candidates(self, limit=20):
        """按策略给出值得回复的候选：业务咨询优先，高质量互动受独立小配额。

        只做只读筛选，不生成话术、不创建草稿、不授权、不触达上游。
        """
        cfg = self.normalized_config()
        policy = cfg["reply_policy"]
        with self.lock:
            if policy == "manual":
                return []
            handled = {r.get("comment_id") for r in self.replies
                       if r.get("status") != "cancelled"}
            biz, optional = [], []
            for m in self.inbox:
                cid = m.get("comment_id") or m.get("id")
                if not cid or cid in handled:
                    continue
                priority = m.get("reply_priority") or "unknown"
                if priority == "high":
                    biz.append(m)
                elif priority == "optional" and policy == "business_first":
                    optional.append(m)
            cap = cfg["interaction_candidate_cap"]
            picked = biz + list(reversed(optional))[:cap]
            return [{"id": m.get("id"), "comment_id": m.get("comment_id") or m.get("id"),
                     "comment_text": m.get("comment_text") or m.get("title", ""),
                     "nickname": m.get("nickname", ""),
                     "feed_title": m.get("feed_title", ""),
                     "seen_at": m.get("seen_at", ""),
                     "reply_priority": m["reply_priority"],
                     "priority_text": PRIORITY_TEXT.get(m["reply_priority"], "未分类"),
                     "candidate_reason": ("业务咨询·优先回复" if m["reply_priority"] == "high"
                                          else f"高质量互动·每日候选配额 {cap}"),
                     "intent_confidence": m.get("intent_confidence", 0),
                     "intent_detail": m.get("intent_detail", ""),
                     "classify_reason": m.get("classify_reason", "")}
                    for m in picked[:max(1, min(limit, 100))]]

    # ---------- 轮询 ----------

    def _next_poll_at(self):
        cfg = self.normalized_config()
        delay = (timedelta(hours=cfg["poll_interval_hours"])
                 + timedelta(minutes=random.randint(cfg["poll_jitter_min"],
                                                    cfg["poll_jitter_max"])))
        return datetime.now() + delay

    def _in_active_hours(self, now=None):
        cfg = self.normalized_config()
        now = now or datetime.now()
        start, end = parse_hhmm(cfg["active_start"]), parse_hhmm(cfg["active_end"])
        cur = (now.hour, now.minute)
        return start <= cur <= end

    def poll_once(self, fetch_override=None):
        """低频只读轮询一次：先读未读数，必要时拉通知详情（会清未读）。"""
        cfg = self.normalized_config()
        with self.lock:
            ok, data, err = self._try_call("get_unread_count", {})
            if not ok or not isinstance(data, dict):
                self._append_event({"event": "poll", "ok": False, "error": err})
                raise RuntimeError(f"读取未读数失败: {err}")
            unread = {k: int(data.get(k, 0) or 0)
                      for k in ("mentions", "likes", "connections", "unread")}
            fetched, new_items, filtered = False, 0, 0
            want_fetch = cfg["fetch_notifications"] if fetch_override is None else fetch_override
            if want_fetch and unread.get("mentions", 0) > 0:
                ok2, data2, err2 = self._try_call(
                    "list_notifications",
                    {"tab": "mentions", "limit": cfg["notification_limit"]})
                if ok2 and isinstance(data2, dict):
                    fetched = True
                    filtered = int(data2.get("filtered", 0) or 0)
                    items = data2.get("items") or []
                    known = {(x.get("id") or x.get("comment_id")) for x in self.inbox}
                    fresh = []
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        key = item.get("id") or item.get("comment_id")
                        if not key or key in known:
                            continue
                        known.add(key)
                        record = {
                            "id": str(key),
                            "comment_id": item.get("comment_id", ""),
                            "type": item.get("type", ""),
                            "title": item.get("title", ""),
                            "comment_text": item.get("comment_text", ""),
                            "nickname": (item.get("from") or {}).get("nickname", ""),
                            "user_id": (item.get("from") or {}).get("user_id", ""),
                            "feed_id": item.get("feed_id", ""),
                            "feed_title": item.get("feed_title", ""),
                            "time": item.get("time", 0),
                            "seen_at": datetime.now().isoformat(timespec="seconds"),
                        }
                        self.inbox.append(record)
                        fresh.append(record)
                        new_items += 1
                    if fresh:
                        texts = [m.get("comment_text") or m.get("title", "")
                                 for m in fresh]
                        for record, result in zip(fresh, agent_classify_batch(texts)):
                            if isinstance(result, dict):
                                self._apply_classification(record, result)
                        self._log_ignored_locked()
                    self._save_inbox()
                else:
                    self._append_event({"event": "poll", "ok": True, "unread": unread,
                                        "fetch_error": err2})
            self.state = {
                "unread": unread,
                "last_poll_at": datetime.now().isoformat(timespec="seconds"),
                "next_poll_at": self._next_poll_at().isoformat(timespec="seconds"),
                "last_result": {"fetched": fetched, "new_items": new_items,
                                "filtered": filtered, "inbox_size": len(self.inbox)},
            }
            self._save_state()
            self._append_event({"event": "poll", "ok": True, "unread": unread,
                                "fetched": fetched, "new_items": new_items})
            return self.state["last_result"] | {"unread": unread}

    # ---------- 回复草稿与授权 ----------

    def add_reply(self, comment_id, content, message_id=""):
        comment_id, content = str(comment_id).strip(), str(content).strip()
        if not comment_id:
            raise ValueError("comment_id 不能为空")
        if not content or len(content) > 1000:
            raise ValueError("回复内容需在 1–1000 字之间")
        with self.lock:
            if any(r.get("comment_id") == comment_id and r["status"] in ("pending", "uncertain")
                   for r in self.replies):
                raise ValueError("该评论已有待处理回复")
            inbox_item = next((m for m in self.inbox
                               if (m.get("comment_id") or m.get("id")) == comment_id
                               or m.get("id") == message_id), None)
            priority = (inbox_item or {}).get("reply_priority", "unclassified")
            reply = {
                "id": uuid.uuid4().hex[:12],
                "comment_id": comment_id,
                "message_id": message_id,
                "content": content,
                "reply_priority": priority,
                "manual_override": bool((inbox_item or {}).get("category_override")),
                "created_at": datetime.now().isoformat(timespec="seconds"),
                "authorized": False,
                "status": "pending",
                "planned_at": "",
            }
            self.replies.append(reply)
            self._append_event({"event": "created", "reply_id": reply["id"],
                                "comment_id": comment_id,
                                "payload_hash": hashlib.sha256(content.encode()).hexdigest()[:16]})
            self._save_replies()
            return reply

    def authorize_reply(self, reply_id, authorized=True):
        with self.lock:
            r = self._find(reply_id)
            if r["status"] != "pending":
                raise ValueError("仅待处理回复可授权")
            r["authorized"] = bool(authorized)
            r["planned_at"] = (datetime.now() + timedelta(minutes=random.randint(5, 45))
                               ).isoformat(timespec="seconds") if authorized else ""
            self._append_event({"event": "authorize", "reply_id": reply_id,
                                "authorized": bool(authorized)})
            self._save_replies()
            return r

    def cancel_reply(self, reply_id):
        with self.lock:
            r = self._find(reply_id)
            if r["status"] in ("done", "uncertain"):
                raise ValueError("已发出或结果未知的回复不能取消，请使用确认工具")
            r["status"] = "cancelled"
            r["planned_at"] = ""
            self._append_event({"event": "resolution", "reply_id": reply_id,
                                "resolution": "cancelled"})
            self._save_replies()
            return r

    def resolve_uncertain_reply(self, reply_id, resolution):
        if resolution not in ("done", "retry", "cancelled"):
            raise ValueError("resolution 须为 done / retry / cancelled")
        with self.lock:
            r = self._find(reply_id)
            if r["status"] != "uncertain":
                raise ValueError("仅结果未知的回复可确认")
            r["status"] = {"done": "done", "retry": "pending",
                           "cancelled": "cancelled"}[resolution]
            if resolution == "retry":
                r["planned_at"] = (datetime.now() + timedelta(minutes=random.randint(10, 60))
                                   ).isoformat(timespec="seconds")
            else:
                r["planned_at"] = ""
            self._append_event({"event": "resolution", "reply_id": reply_id,
                                "resolution": resolution})
            self._save_replies()
            return r

    def dry_run_reply(self, reply_id):
        """演练：只展示将发出的 payload，不触达上游。"""
        with self.lock:
            r = self._find(reply_id)
            return {"reply_id": reply_id, "tool": "reply_notification",
                    "arguments": {"comment_id": r["comment_id"], "content": r["content"]},
                    "would_send": bool(r["authorized"] and self.config["enabled"]
                                       and not self.config["dry_run"])}

    def _find(self, reply_id):
        for r in self.replies:
            if r["id"] == reply_id:
                return r
        raise ValueError(f"回复不存在: {reply_id}")

    # ---------- 真实回复执行 ----------

    def _recent_real_replies(self):
        today = datetime.now().date().isoformat()
        successes = [ev for ev in read_jsonl_all(self.paths["ledger"])
                     if ev.get("event") == "result" and ev.get("status") == "success"]
        today_count = sum(1 for ev in successes if str(ev.get("ts", ""))[:10] == today)
        last = None
        for ev in successes:
            try:
                ts = datetime.fromisoformat(ev["ts"])
            except (ValueError, KeyError):
                continue
            if last is None or ts > last:
                last = ts
        return today_count, last

    def _execute_due_locked(self):
        cfg = self.normalized_config()
        if not cfg["enabled"] or cfg["dry_run"]:
            return
        # 避免与只读浏览子进程同时驱动两个浏览器实例
        bs = self.browse_scheduler
        if bs is not None and bs.proc is not None and bs.proc.poll() is None:
            return
        if not self._in_active_hours():
            return
        today_count, last = self._recent_real_replies()
        if today_count >= cfg["max_replies_per_day"]:
            return
        if last and datetime.now() - last < timedelta(hours=cfg["min_reply_gap_hours"]):
            return
        now = datetime.now()
        for r in self.replies:
            if (r["status"] != "pending" or not r["authorized"]
                    or not r.get("planned_at")):
                continue
            if now < datetime.fromisoformat(r["planned_at"]):
                continue
            # 分类护栏：噪声 / 风险 / 未判定不自动发出，需先在收件箱人工改标
            if (r.get("reply_priority") in BLOCKED_PRIORITIES
                    and not r.get("manual_override")):
                if not r.get("policy_skip_logged"):
                    r["policy_skip_logged"] = True
                    self._append_event({"event": "skipped_by_policy",
                                        "reply_id": r["id"],
                                        "reply_priority": r["reply_priority"]})
                    self._save_replies()
                continue
            eid = uuid.uuid4().hex[:12]
            self._append_event({"event": "intent", "reply_id": r["id"],
                                "execution_id": eid, "mode": "real",
                                "tool": "reply_notification",
                                "comment_id": r["comment_id"],
                                "payload_hash": hashlib.sha256(
                                    r["content"].encode()).hexdigest()[:16]})
            ok, data, err = self._try_call("reply_notification",
                                           {"comment_id": r["comment_id"],
                                            "content": r["content"]})
            if ok:
                summary = json.dumps(data, ensure_ascii=False)[:500]
                self._append_event({"event": "result", "reply_id": r["id"],
                                    "execution_id": eid, "status": "success",
                                    "response_summary": summary})
                r["status"] = "done"
                r["planned_at"] = ""
                r["result_summary"] = summary
            else:
                # 网络异常 / 上游报错都可能已到达平台，按未知处理，绝不自动重发
                self._append_event({"event": "result", "reply_id": r["id"],
                                    "execution_id": eid, "status": "unknown", "error": err})
                r["status"] = "uncertain"
                r["planned_at"] = ""
            self._save_replies()
            break  # 一次 tick 只发一条，保持低频

    # ---------- 线程与快照 ----------

    def tick(self):
        while not self.stop_flag.wait(30):
            try:
                cfg = self.normalized_config()
                if cfg["poll_enabled"] and self._in_active_hours():
                    nxt = self.state.get("next_poll_at", "")
                    due = True
                    if nxt:
                        try:
                            due = datetime.now() >= datetime.fromisoformat(nxt)
                        except ValueError:
                            due = True
                    if due:
                        self.poll_once()
                with self.lock:
                    self._execute_due_locked()
            except Exception as exc:
                self._append_event({"event": "tick_error", "error": str(exc)[:500]})

    def start(self):
        with self.lock:
            # 重启后不立即发请求，给一个短随机延迟，避免重启风暴
            if not self.state.get("next_poll_at"):
                self.state["next_poll_at"] = (
                    datetime.now() + timedelta(minutes=random.randint(2, 10))
                ).isoformat(timespec="seconds")
                self._save_state()
        self.thread = threading.Thread(target=self.tick, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_flag.set()

    def snapshot(self):
        with self.lock:
            ledger_state = self._replay_ledger()
            replies = []
            for r in self.replies:
                item = dict(r)
                st = ledger_state.get(r["id"])
                if st and st["status"] in ("done", "uncertain", "cancelled"):
                    item["status"] = st["status"]
                item["status_text"] = REPLY_STATUS_TEXT.get(item["status"], item["status"])
                item["priority_text"] = PRIORITY_TEXT.get(item.get("reply_priority"),
                                                          "人工起草·未分类")
                replies.append(item)
            cfg = self.normalized_config()
            return {
                "config": cfg,
                "policy": cfg["reply_policy"],
                "policy_text": REPLY_POLICIES.get(cfg["reply_policy"], ""),
                "priority_text": PRIORITY_TEXT,
                "category_counts": self.category_counts(),
                "candidates": self.reply_candidates(),
                "intent_agent": agent_health(),
                "state": self.state,
                "inbox": list(reversed(self.inbox[-100:])),
                "replies": list(reversed(replies)),
                "ledger": list(reversed(read_jsonl_all(self.paths["ledger"])[-100:])),
                "server_time": datetime.now().isoformat(timespec="seconds"),
            }
