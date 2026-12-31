"""发帖任务调度器：窗口内自动排期，以真实请求账本为唯一权威，重启后按账本重排。

设计约束：
- 发布默认关闭（enabled=False）且默认演练（dry_run=True），必须逐条授权才可能真实发帖。
- 任何真实 HTTP 请求先写 intent 到账本再发出，收到响应后写 result；崩溃留下无 result 的
  intent 时标为 uncertain（需人工确认），绝不自动重发，避免重复发帖。
- planned_at 只是派生计划，服务重启后按剩余窗口与真实账本重新计算。
- 方向计划（content plan）产出的条目先处于 draft 草稿态（允许无图片），不排期也不执行；
  补齐图片后才转正为可排期任务，仍默认未授权，需按批审核授权。
"""

import fcntl
import hashlib
import json
import os
import random
import re
import threading
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from scheduler import DATA_DIR, load_json, save_json

DEFAULT_PUBLISH_CONFIG = {
    "enabled": False,
    "dry_run": True,
    "active_start": "09:00",
    "active_end": "21:00",
    "max_per_day": 1,
    "min_gap_hours": 8,
    "schedule_lead_hours": 2,
    "delivery": "platform_schedule",
    "max_retries": 1,
    "default_window_days": 3,
}

STATUS_TEXT = {
    "draft": "草稿·待补图",
    "pending": "待执行",
    "window_full": "窗口容量不足",
    "uncertain": "结果未知·需确认",
    "done": "已完成",
    "failed": "失败·次数耗尽",
    "cancelled": "已取消",
}

TIME_RE = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def default_publish_paths():
    return {
        "config": DATA_DIR / "publish_config.json",
        "tasks": DATA_DIR / "publish_tasks.json",
        "plans": DATA_DIR / "content_plans.json",
        "ledger": DATA_DIR / "publish_ledger.jsonl",
        "lock": DATA_DIR / "publish.lock",
    }


def clean_images(images):
    """校验并规范化图片路径：必须位于 images 目录（映射到容器内 /app/images）。"""
    if not isinstance(images, list) or not images:
        raise ValueError("至少需要一张图片（容器内路径 /app/images/...）")
    cleaned = []
    for p in images:
        p = str(p).strip()
        if not (p.startswith("/app/images/") or p.startswith("images/")):
            raise ValueError(f"图片须位于 images 目录（映射到 /app/images）：{p}")
        if ".." in p:
            raise ValueError("图片路径不能包含 ..")
        cleaned.append(p if p.startswith("/") else "/app/" + p)
    return cleaned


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


def payload_hash(task):
    raw = json.dumps({k: task.get(k) for k in ("title", "content", "images", "tags")},
                     ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def parse_hhmm(value):
    hh, mm = map(int, value.split(":"))
    return hh, mm


class PublishPlanner:
    """管理图文发帖任务的排期、授权执行与崩溃恢复。"""

    def __init__(self, paths=None, browse_scheduler=None):
        self.paths = paths or default_publish_paths()
        self.browse_scheduler = browse_scheduler
        self.lock = threading.RLock()
        self.config = {**DEFAULT_PUBLISH_CONFIG, **load_json(self.paths["config"], {})}
        self.tasks = load_json(self.paths["tasks"], [])
        if not isinstance(self.tasks, list):
            self.tasks = []
        self.plans = load_json(self.paths.get("plans", DATA_DIR / "content_plans.json"), [])
        if not isinstance(self.plans, list):
            self.plans = []
        self.stop_flag = threading.Event()
        self.thread = None
        self.recover()

    # ---------- 持久化（账本写入带文件锁与 fsync，防止中断丢证据） ----------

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

    def _file_lock(self):
        path = self.paths["lock"]
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return _LockFd(fd)

    def _save_tasks(self):
        save_json(self.paths["tasks"], self.tasks)

    def _save_plans(self):
        save_json(self.paths.get("plans", DATA_DIR / "content_plans.json"), self.plans)

    # ---------- 配置 ----------

    def normalized_config(self):
        return {k: self.config.get(k, v) for k, v in DEFAULT_PUBLISH_CONFIG.items()}

    def update_config(self, patch):
        cfg = self.normalized_config()
        for key in DEFAULT_PUBLISH_CONFIG:
            if key in patch:
                cfg[key] = patch[key]
        for key in ("enabled", "dry_run"):
            if not isinstance(cfg[key], bool):
                raise ValueError(f"{key} 必须是布尔值")
        for key in ("active_start", "active_end"):
            if not isinstance(cfg[key], str) or not TIME_RE.fullmatch(cfg[key].strip()):
                raise ValueError(f"{key} 格式须为 HH:MM")
            cfg[key] = cfg[key].strip()
        if parse_hhmm(cfg["active_end"]) <= parse_hhmm(cfg["active_start"]):
            raise ValueError("active_end 必须晚于 active_start")
        for key in ("max_per_day", "min_gap_hours", "schedule_lead_hours",
                    "max_retries", "default_window_days"):
            try:
                cfg[key] = int(cfg[key])
            except (TypeError, ValueError):
                raise ValueError(f"{key} 必须是整数")
        if cfg["max_per_day"] < 1 or cfg["min_gap_hours"] < 0 or cfg["schedule_lead_hours"] < 0:
            raise ValueError("每日上限/最小间隔/提前量非法")
        if cfg["max_retries"] < 0 or cfg["default_window_days"] < 1:
            raise ValueError("重试次数/默认窗口非法")
        if cfg["delivery"] not in ("platform_schedule", "immediate"):
            raise ValueError("delivery 须为 platform_schedule 或 immediate")
        with self.lock:
            self.config = cfg
            save_json(self.paths["config"], cfg)
            self.reschedule_locked()
        return self.normalized_config()

    # ---------- 账本回放与重启恢复 ----------

    def _replay_ledger(self):
        """按真实请求账本推导每个任务的权威状态。"""
        intents = {}
        results = {}
        resolutions = {}
        for ev in read_jsonl_all(self.paths["ledger"]):
            kind = ev.get("event")
            tid = ev.get("task_id")
            if not tid:
                continue
            if kind == "intent" and ev.get("mode") == "real":
                intents[ev.get("execution_id")] = ev
            elif kind == "result":
                results[ev.get("execution_id")] = ev
            elif kind == "resolution":
                resolutions[tid] = ev
        state = {}
        for task in self.tasks:
            tid = task.get("id")
            if task.get("stage") == "draft":
                state[tid] = {"status": "draft", "failed": 0}
                continue
            real_intents = [i for i in intents.values() if i.get("task_id") == tid]
            exec_results = {r.get("execution_id"): r for r in results.values()
                            if r.get("task_id") == tid}
            success = any(r.get("status") == "success" for r in exec_results.values())
            unknown = any(r.get("status") == "unknown" for r in exec_results.values())
            inflight = any(i.get("execution_id") not in exec_results for i in real_intents)
            failed = sum(1 for r in exec_results.values() if r.get("status") == "failed")
            res = resolutions.get(tid, {}).get("resolution")
            if res == "done" or success:
                state[tid] = {"status": "done", "failed": failed, "result": next(
                    (r for r in exec_results.values() if r.get("status") == "success"), None)}
            elif res == "cancelled":
                state[tid] = {"status": "cancelled", "failed": failed}
            elif res == "retry":
                state[tid] = {"status": "pending", "failed": failed}
            elif unknown or inflight:
                state[tid] = {"status": "uncertain", "failed": failed}
            elif failed > self.normalized_config()["max_retries"]:
                state[tid] = {"status": "failed", "failed": failed}
            else:
                state[tid] = {"status": "pending", "failed": failed}
        return state

    def recover(self):
        """服务启动时调用：以账本覆盖任务状态，再按剩余窗口重新编排计划。"""
        with self.lock:
            ledger_state = self._replay_ledger()
            for t in self.tasks:
                st = ledger_state.get(t.get("id"))
                if st:
                    t["status"] = st["status"]
                    t["failed"] = st["failed"]
                    if st["status"] in ("done", "cancelled", "uncertain"):
                        t["planned_at"] = ""
                    if st.get("result"):
                        t["result_summary"] = st["result"].get("response_summary", "")
            self.reschedule_locked()
            self._append_event({"event": "recover", "pending": sum(
                1 for t in self.tasks if t["status"] == "pending")})

    # ---------- 排期 ----------

    def _task_deadline(self, task):
        if task.get("deadline"):
            try:
                return datetime.strptime(task["deadline"], "%Y-%m-%d").replace(
                    hour=23, minute=59, second=59)
            except ValueError:
                pass
        base = datetime.fromisoformat(task["created_at"])
        return base + timedelta(days=int(task.get("window_days", self.config["default_window_days"])))

    def reschedule_locked(self):
        """在允许时段内、遵守每日上限与最小间隔，为待办任务重新分配时间。"""
        cfg = self.normalized_config()
        pend = [t for t in self.tasks if t.get("status") in ("pending", "window_full")
                and t.get("stage", "ready") == "ready"]
        # 按截止时间升序，紧的先排
        pend.sort(key=lambda t: (self._task_deadline(t), t.get("created_at", "")))

        now = datetime.now()
        start_h, start_m = parse_hhmm(cfg["active_start"])
        end_h, end_m = parse_hhmm(cfg["active_end"])
        max_day = max((self._task_deadline(t) for t in pend), default=now)

        slots = []
        day = now.date()
        while day <= max_day.date():
            win_start = max(datetime.combine(day, datetime.min.time()).replace(
                hour=start_h, minute=start_m), now + timedelta(minutes=2))
            win_end = datetime.combine(day, datetime.min.time()).replace(
                hour=end_h, minute=end_m)
            if win_start <= win_end:
                span = int((win_end - win_start).total_seconds() // 60)
                step = max(1, span // (cfg["max_per_day"] + 1))
                for n in range(cfg["max_per_day"]):
                    lo = n * step
                    hi = min(span - 1, (n + 1) * step - 1)
                    if lo > hi:
                        continue
                    candidates = []
                    for _ in range(30):
                        cand = win_start + timedelta(minutes=random.randint(lo, hi))
                        if all(abs((cand - s).total_seconds()) >= cfg["min_gap_hours"] * 3600
                               for s in slots):
                            candidates.append(cand)
                    if candidates:
                        chosen = min(candidates, key=lambda c: abs(
                            (c - (win_start + timedelta(minutes=(lo + hi) // 2))).total_seconds()))
                        slots.append(chosen)
            day += timedelta(days=1)

        slots.sort()
        for t in pend:
            not_before = None
            if t.get("not_before"):
                try:
                    not_before = datetime.fromisoformat(t["not_before"])
                except ValueError:
                    pass
            eligible = [s for s in slots
                        if (not_before is None or s >= not_before)
                        and self._task_deadline(t) >= s]
            if eligible:
                due = eligible[0]
                slots.remove(due)
                t["planned_at"] = due.isoformat(timespec="seconds")
                t["status"] = "pending"
                t.pop("warning", None)
            else:
                t["planned_at"] = ""
                t["status"] = "window_full"
                t["warning"] = "剩余窗口内无可用时段，请放宽窗口天数或每日上限"
        self._save_tasks()

    def reschedule(self):
        with self.lock:
            self.reschedule_locked()
            return self.snapshot()

    # ---------- 任务增删改 ----------

    def add_task(self, data):
        title = str(data.get("title") or "").strip()
        content = str(data.get("content") or "").strip()
        if not title or not content:
            raise ValueError("标题和正文不能为空")
        stage = data.get("stage", "ready")
        if stage not in ("draft", "ready"):
            raise ValueError("stage 须为 draft 或 ready")
        images = data.get("images") or []
        if stage == "draft" and not images:
            cleaned_images = []
        else:
            cleaned_images = clean_images(images)
        tags = data.get("tags") or []
        if not isinstance(tags, list):
            raise ValueError("tags 必须是列表")
        tags = [str(x).strip().lstrip("#") for x in tags if str(x).strip()]
        try:
            window_days = int(data.get("window_days", self.config["default_window_days"]))
        except (TypeError, ValueError):
            raise ValueError("window_days 必须是整数")
        if window_days < 1 or window_days > 30:
            raise ValueError("window_days 须在 1–30 天之间")
        deadline = data.get("deadline") or ""
        if deadline and (not isinstance(deadline, str) or not DATE_RE.fullmatch(deadline)):
            raise ValueError("deadline 格式须为 YYYY-MM-DD")
        task = {
            "id": uuid.uuid4().hex[:12],
            "title": title,
            "content": content,
            "images": cleaned_images,
            "tags": tags,
            "window_days": window_days,
            "deadline": deadline,
            "created_at": datetime.now().isoformat(timespec="seconds"),
            "stage": stage,
            "plan_id": data.get("plan_id", ""),
            "seq": data.get("seq", 0),
            "suggested_date": data.get("suggested_date", ""),
            "not_before": data.get("not_before", ""),
            "authorized": False,
            "status": "draft" if stage == "draft" else "pending",
            "planned_at": "",
            "failed": 0,
        }
        with self.lock:
            self.tasks.append(task)
            self._append_event({"event": "created", "task_id": task["id"],
                                "stage": stage, "payload_hash": payload_hash(task)})
            self.reschedule_locked()
        return task

    def create_plan(self, data):
        """按方向与周期批量生成文案草稿；草稿不排期、不授权、不发布，等待补图与分批审核。"""
        direction = str(data.get("direction") or "").strip()
        if not direction:
            raise ValueError("内容方向不能为空")
        items = data.get("items")
        if not isinstance(items, list) or not items:
            raise ValueError("items 不能为空")
        try:
            cadence_days = int(data.get("cadence_days", 2))
        except (TypeError, ValueError):
            raise ValueError("cadence_days 必须是整数")
        if cadence_days < 1 or cadence_days > 14:
            raise ValueError("cadence_days 须在 1–14 天之间")
        start_date = data.get("start_date") or ""
        if start_date and (not isinstance(start_date, str) or not DATE_RE.fullmatch(start_date)):
            raise ValueError("start_date 格式须为 YYYY-MM-DD")
        end_date = data.get("end_date") or ""
        if end_date and (not isinstance(end_date, str) or not DATE_RE.fullmatch(end_date)):
            raise ValueError("end_date 格式须为 YYYY-MM-DD")
        base_date = (datetime.strptime(start_date, "%Y-%m-%d").date() if start_date
                     else datetime.now().date() + timedelta(days=1))
        plan = {
            "id": uuid.uuid4().hex[:12],
            "direction": direction,
            "notes": str(data.get("notes") or "").strip(),
            "cadence_days": cadence_days,
            "start_date": start_date,
            "end_date": end_date,
            "created_at": datetime.now().isoformat(timespec="seconds"),
        }
        created = []
        with self.lock:
            for idx, item in enumerate(items, 1):
                if not isinstance(item, dict):
                    raise ValueError("items 每项必须是对象")
                suggested = (base_date + timedelta(days=(idx - 1) * cadence_days)).isoformat()
                due = (datetime.strptime(suggested, "%Y-%m-%d").date()
                       + timedelta(days=cadence_days)).isoformat()
                task = self.add_task({
                    "title": item.get("title", ""),
                    "content": item.get("content", ""),
                    "images": [],
                    "tags": item.get("tags") or [],
                    "window_days": int(item.get("window_days", 7)),
                    "deadline": item.get("deadline") or due,
                    "stage": "draft",
                    "plan_id": plan["id"],
                    "seq": idx,
                    "suggested_date": item.get("suggested_date") or suggested,
                    "not_before": item.get("suggested_date") or suggested,
                })
                created.append(task)
            plan["item_count"] = len(created)
            self.plans.append(plan)
            self._save_plans()
            self._append_event({"event": "plan_created", "plan_id": plan["id"],
                                "direction": direction, "count": len(created)})
        return {"plan": plan, "tasks": created}

    def attach_images(self, task_id, images):
        """为草稿补齐图片并转正为可排期任务；仍默认未授权，不自动发布。"""
        cleaned = clean_images(images)
        with self.lock:
            task = self._find(task_id)
            if task.get("stage") != "draft":
                raise ValueError("只有草稿任务可以补图转正")
            task["images"] = cleaned
            task["stage"] = "ready"
            task["status"] = "pending"
            self._append_event({"event": "ready", "task_id": task_id,
                                "payload_hash": payload_hash(task)})
            self.reschedule_locked()
            return task

    def authorize_batch(self, task_ids, authorized=True):
        """按批审核授权：逐条记录账本事件，不改变排期，也不绕过 enabled/dry_run 护栏。"""
        if not isinstance(task_ids, list) or not task_ids:
            raise ValueError("task_ids 不能为空")
        with self.lock:
            out = []
            for tid in task_ids:
                task = self._find(tid)
                task["authorized"] = bool(authorized)
                self._append_event({"event": "authorized", "task_id": tid,
                                    "authorized": bool(authorized)})
                out.append(task)
            self._save_tasks()
            return out

    def authorize_task(self, task_id, authorized=True):
        with self.lock:
            task = self._find(task_id)
            task["authorized"] = bool(authorized)
            self._save_tasks()
            return task

    def cancel_task(self, task_id):
        with self.lock:
            task = self._find(task_id)
            task["status"] = "cancelled"
            task["planned_at"] = ""
            self._append_event({"event": "resolution", "task_id": task_id,
                                "resolution": "cancelled"})
            self.reschedule_locked()
            return task

    def resolve_uncertain(self, task_id, resolution):
        if resolution not in ("done", "retry"):
            raise ValueError("resolution 须为 done 或 retry")
        with self.lock:
            task = self._find(task_id)
            if task["status"] != "uncertain":
                raise ValueError("只有结果未知的任务需要人工确认")
            self._append_event({"event": "resolution", "task_id": task_id,
                                "resolution": resolution})
            task["status"] = "done" if resolution == "done" else "pending"
            if resolution == "done":
                task["planned_at"] = ""
            self.reschedule_locked()
            return task

    def _find(self, task_id):
        for t in self.tasks:
            if t.get("id") == task_id:
                return t
        raise KeyError("任务不存在")

    # ---------- 执行 ----------

    def dry_run_task(self, task_id):
        """只记录将发内容与目标时间，不调用真实平台接口。"""
        with self.lock:
            task = self._find(task_id)
            eid = uuid.uuid4().hex[:12]
            self._append_event({"event": "intent", "task_id": task_id, "execution_id": eid,
                                "mode": "dry_run", "planned_at": task.get("planned_at", ""),
                                "payload_hash": payload_hash(task)})
            self._append_event({"event": "result", "task_id": task_id, "execution_id": eid,
                                "status": "dry_run",
                                "response_summary": "演练：未向平台发送任何请求"})
            return {"task_id": task_id, "execution_id": eid, "dry_run": True}

    def _post_publish(self, task, delivery):
        cfg = self.normalized_config()
        base = os.getenv("XHS_BASE_URL", "http://127.0.0.1:18060").rstrip("/")
        payload = {
            "title": task["title"],
            "content": task["content"],
            "images": task["images"],
            "tags": task.get("tags", []),
        }
        if delivery == "platform_schedule" and task.get("planned_at"):
            due = datetime.fromisoformat(task["planned_at"])
            schedule_at = max(due + timedelta(hours=cfg["schedule_lead_hours"]),
                              datetime.now() + timedelta(hours=cfg["schedule_lead_hours"]))
            payload["schedule_at"] = schedule_at.isoformat(timespec="seconds")
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(base + "/api/v1/publish", data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=180) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def _execute_due_locked(self):
        cfg = self.normalized_config()
        if not cfg["enabled"] or cfg["dry_run"]:
            return
        # 避免与只读浏览子进程同时驱动两个浏览器实例
        bs = self.browse_scheduler
        if bs is not None and bs.proc is not None and bs.proc.poll() is None:
            return
        now = datetime.now()
        for t in self.tasks:
            if (t.get("status") != "pending" or t.get("stage", "ready") != "ready"
                    or not t.get("authorized") or not t.get("planned_at")):
                continue
            if now < datetime.fromisoformat(t["planned_at"]):
                continue
            eid = uuid.uuid4().hex[:12]
            delivery = cfg["delivery"]
            # 先落 intent 再发请求：崩溃时留下无 result 的 intent，恢复时标 uncertain
            self._append_event({"event": "intent", "task_id": t["id"], "execution_id": eid,
                                "mode": "real", "delivery": delivery,
                                "planned_at": t["planned_at"],
                                "payload_hash": payload_hash(t)})
            try:
                status, resp = self._post_publish(t, delivery)
                ok = status == 200 and resp.get("success") is True
                if ok:
                    summary = json.dumps(resp.get("data"), ensure_ascii=False)[:500]
                    self._append_event({"event": "result", "task_id": t["id"],
                                        "execution_id": eid, "status": "success",
                                        "http_status": status, "response_summary": summary})
                    t["status"] = "done"
                    t["planned_at"] = ""
                    t["result_summary"] = summary
                else:
                    # 非 2xx 但可能已被受理时按未知处理，避免重复发帖
                    self._append_event({"event": "result", "task_id": t["id"],
                                        "execution_id": eid, "status": "unknown",
                                        "http_status": status,
                                        "error": str(resp)[:500]})
                    t["status"] = "uncertain"
                    t["planned_at"] = ""
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")[:300]
                certainty = "failed" if 400 <= e.code < 500 and e.code != 429 else "unknown"
                self._append_event({"event": "result", "task_id": t["id"],
                                    "execution_id": eid, "status": certainty,
                                    "http_status": e.code, "error": body})
                t["failed"] = t.get("failed", 0) + 1
                if certainty == "unknown":
                    t["status"] = "uncertain"
                else:
                    t["status"] = "failed" if t["failed"] > cfg["max_retries"] else "pending"
                t["planned_at"] = ""
            except Exception as e:
                self._append_event({"event": "result", "task_id": t["id"],
                                    "execution_id": eid, "status": "unknown",
                                    "error": str(e)[:500]})
                t["status"] = "uncertain"
                t["planned_at"] = ""
            # 一次 tick 最多提交一条，控制频率
            break
        self.reschedule_locked()

    def tick(self):
        while not self.stop_flag.is_set():
            try:
                with self.lock:
                    self._execute_due_locked()
            except Exception as e:
                self._append_event({"event": "planner_error", "error": str(e)[:500]})
            self.stop_flag.wait(15)

    # ---------- 视图 ----------

    def snapshot(self):
        with self.lock:
            cfg = self.normalized_config()
            ledger_state = self._replay_ledger()
            tasks = []
            for t in self.tasks:
                item = dict(t)
                item["status_text"] = STATUS_TEXT.get(t.get("status"), t.get("status"))
                item["payload_hash"] = payload_hash(t)
                # 账本权威状态与缓存不一致时以账本为准展示（草稿不参与账本判定）
                st = ledger_state.get(t.get("id"))
                if st and st["status"] in ("done", "uncertain", "cancelled"):
                    item["status"] = st["status"]
                    item["status_text"] = STATUS_TEXT[st["status"]]
                tasks.append(item)
            plans = []
            for p in self.plans:
                own = [t for t in tasks if t.get("plan_id") == p["id"]]
                summary = {"draft": 0, "pending": 0, "done": 0, "other": 0}
                for t in own:
                    s = t.get("status")
                    if s == "draft":
                        summary["draft"] += 1
                    elif s == "pending":
                        summary["pending"] += 1
                    elif s == "done":
                        summary["done"] += 1
                    else:
                        summary["other"] += 1
                plans.append({**p, "summary": summary})
            return {
                "config": cfg,
                "plans": list(reversed(plans)),
                "tasks": tasks,
                "ledger": list(reversed(read_jsonl_all(self.paths["ledger"])[-100:])),
                "server_time": datetime.now().isoformat(timespec="seconds"),
            }

    def start(self):
        self.thread = threading.Thread(target=self.tick, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_flag.set()


class _LockFd:
    def __init__(self, fd):
        self.fd = fd

    def __enter__(self):
        return self.fd

    def __exit__(self, *_args):
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)
