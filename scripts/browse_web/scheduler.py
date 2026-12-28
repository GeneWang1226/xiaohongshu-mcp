"""定时浏览调度器：按配置的时间点安排只读浏览子进程运行。"""

import json
import os
import random
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path

WEB_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = WEB_DIR.parent
PROJECT_DIR = SCRIPTS_DIR.parent
DATA_DIR = PROJECT_DIR / "docker" / "data"
BROWSE_SCRIPT = SCRIPTS_DIR / "browse_feeds.py"
INDEX_FILE = WEB_DIR / "index.html"

DEFAULT_CONFIG = {
    "enabled": True,
    "times": ["10:00", "14:00", "17:00"],
    "jitter_min": 10,
    "jitter_max": 30,
    "duration_min": 10,
    "interval_min": 2,
    "interval_max": 4,
    "min_interval": 120,
    "max_items": 10,
    "max_log_lines": 100,
}


def default_paths():
    return {
        "config": DATA_DIR / "browse_web_config.json",
        "state": DATA_DIR / "browse_web_scheduler.json",
        "runs": DATA_DIR / "browse_web_runs.log",
        "browse_log": DATA_DIR / "browse_feeds.log",
        "browse_state": DATA_DIR / "browse_feeds_state.json",
    }


def load_json(path, fallback):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return json.loads(json.dumps(fallback))


def save_json(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def append_run_log(path, entry):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def tail_jsonl(path, limit):
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    out = []
    for line in reversed(lines[-limit:]):
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


class Scheduler:
    """按配置的时间点安排当天运行，并维护运行状态。"""

    def __init__(self, paths=None):
        self.paths = paths or default_paths()
        self.lock = threading.Lock()
        self.config = {**DEFAULT_CONFIG, **load_json(self.paths["config"], {})}
        self.state = load_json(self.paths["state"], {})
        self.proc = None
        self.stop_flag = threading.Event()
        self.thread = None

    def normalized_config(self):
        return {k: self.config.get(k, v) for k, v in DEFAULT_CONFIG.items()}

    def update_config(self, patch):
        cfg = self.normalized_config()
        for key in DEFAULT_CONFIG:
            if key in patch:
                cfg[key] = patch[key]
        if not isinstance(cfg["enabled"], bool):
            raise ValueError("enabled 必须是布尔值")
        times = cfg["times"]
        if isinstance(times, str):
            times = [t.strip() for t in times.split(",") if t.strip()]
        if not isinstance(times, list) or not times:
            raise ValueError("times 不能为空")
        cleaned = []
        for t in times:
            if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", str(t).strip()):
                raise ValueError(f"时间格式须为 HH:MM: {t}")
            cleaned.append(str(t).strip())
        cfg["times"] = sorted(set(cleaned))
        for key in ("jitter_min", "jitter_max", "duration_min", "interval_min",
                    "interval_max", "min_interval", "max_items", "max_log_lines"):
            try:
                cfg[key] = int(cfg[key])
            except (TypeError, ValueError):
                raise ValueError(f"{key} 必须是整数")
        if cfg["jitter_min"] < 0 or cfg["jitter_max"] < cfg["jitter_min"]:
            raise ValueError("抖动范围非法")
        if cfg["interval_min"] < 0 or cfg["interval_max"] < cfg["interval_min"]:
            raise ValueError("浏览间隔范围非法")
        if cfg["duration_min"] < 0 or cfg["min_interval"] < 0 or cfg["max_items"] <= 0:
            raise ValueError("时长/最小间隔/条数非法")
        with self.lock:
            self.config = cfg
            save_json(self.paths["config"], cfg)
            self.state = {}
            save_json(self.paths["state"], self.state)
        return self.normalized_config()

    def ensure_today_plan(self, today):
        """为当天每个基准时间点生成带抖动的计划，避免整天重复生成。"""
        if self.state.get("date") != today:
            cfg = self.normalized_config()
            plan = []
            for t in cfg["times"]:
                hh, mm = map(int, t.split(":"))
                base = datetime.strptime(today, "%Y-%m-%d").replace(hour=hh, minute=mm)
                jitter = random.randint(cfg["jitter_min"], cfg["jitter_max"])
                due = base + timedelta(minutes=jitter)
                plan.append({"base": t, "jitter_min": jitter,
                             "due": due.isoformat(timespec="seconds"), "status": "pending"})
            self.state = {"date": today, "plan": plan}
            save_json(self.paths["state"], self.state)
        return self.state["plan"]

    def _last_finish_ts(self):
        return load_json(self.paths["browse_state"], {}).get("last_run_ts")

    def start_run(self, no_jitter=False, source="scheduled"):
        """启动一次浏览子进程；同一时刻只允许一个实例。"""
        with self.lock:
            if self.proc is not None and self.proc.poll() is None:
                return {"started": False, "reason": "已有运行中的任务"}
            cfg = self.normalized_config()
            last_ts = self._last_finish_ts()
            if last_ts is not None and time.time() - last_ts < cfg["min_interval"] * 60:
                wait = int((cfg["min_interval"] * 60 - (time.time() - last_ts)) / 60)
                return {"started": False, "reason": f"距上次运行不足 {cfg['min_interval']} 分钟，请 {wait} 分钟后再试"}

            cmd = [sys.executable, str(BROWSE_SCRIPT),
                   "--base-url", os.getenv("XHS_BASE_URL", "http://127.0.0.1:18060"),
                   "--duration-min", str(cfg["duration_min"]),
                   "--interval-min", str(cfg["interval_min"]),
                   "--interval-max", str(cfg["interval_max"]),
                   "--min-interval", "0",
                   "--max-items", str(cfg["max_items"])]
            if no_jitter:
                cmd.append("--no-jitter")
            self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                         stderr=subprocess.STDOUT, text=True)
            proc = self.proc
            started_at = datetime.now().isoformat(timespec="seconds")
            append_run_log(self.paths["runs"], {
                "time": started_at, "event": "start", "source": source,
                "no_jitter": no_jitter, "pid": proc.pid,
            })
            entry = {"time": started_at, "event": "finish", "source": source,
                     "no_jitter": no_jitter, "pid": proc.pid}
        started_ts = time.time()

        def collect():
            output, _ = proc.communicate()
            entry["returncode"] = proc.returncode
            entry["duration_sec"] = round(time.time() - started_ts, 1)
            if proc.returncode != 0:
                entry["error"] = (output or "").strip()[-500:]
            append_run_log(self.paths["runs"], entry)
            with self.lock:
                if self.proc is proc:
                    self.proc = None

        threading.Thread(target=collect, daemon=True).start()
        return {"started": True, "pid": proc.pid, "started_at": started_at}

    def stop_run(self):
        with self.lock:
            proc = self.proc
        if proc is None or proc.poll() is not None:
            return {"stopped": False, "reason": "当前没有运行中的任务"}
        proc.terminate()
        return {"stopped": True, "pid": proc.pid}

    def loop(self):
        while not self.stop_flag.is_set():
            try:
                now = datetime.now()
                today = now.strftime("%Y-%m-%d")
                with self.lock:
                    enabled = self.normalized_config()["enabled"]
                if enabled:
                    plan = self.ensure_today_plan(today)
                    for item in plan:
                        if item["status"] != "pending":
                            continue
                        if now >= datetime.fromisoformat(item["due"]):
                            res = self.start_run(no_jitter=True, source="scheduled")
                            with self.lock:
                                item["status"] = "started" if res["started"] else f"skipped:{res['reason']}"
                                item["due"] = ""
                                save_json(self.paths["state"], self.state)
            except Exception as e:
                append_run_log(self.paths["runs"], {
                    "time": datetime.now().isoformat(timespec="seconds"),
                    "event": "scheduler_error", "error": str(e),
                })
            self.stop_flag.wait(15)

    def status(self):
        with self.lock:
            cfg = self.normalized_config()
            proc = self.proc
            state = dict(self.state)
        running = proc is not None and proc.poll() is None
        next_due = None
        if cfg["enabled"]:
            plan = self.ensure_today_plan(datetime.now().strftime("%Y-%m-%d"))
            upcoming = [p["due"] for p in plan if p["status"] == "pending" and p["due"]]
            next_due = min(upcoming) if upcoming else None
        return {
            "config": cfg,
            "running": running,
            "pid": proc.pid if running else None,
            "next_due": next_due,
            "server_time": datetime.now().isoformat(timespec="seconds"),
            "plan": state.get("plan", []),
        }

    def start(self):
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_flag.set()
        self.stop_run()
