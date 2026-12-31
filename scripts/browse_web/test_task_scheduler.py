"""发帖调度器回归测试：覆盖排期、授权、演练、方向计划草稿与基于真实账本的崩溃恢复。"""

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from task_scheduler import PublishPlanner


def make_paths(root):
    d = Path(root)
    return {
        "config": d / "publish_config.json",
        "tasks": d / "publish_tasks.json",
        "plans": d / "content_plans.json",
        "ledger": d / "publish_ledger.jsonl",
        "lock": d / "publish.lock",
    }


def append_event(path, event):
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


class PublishPlannerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = make_paths(self.tmp.name)
        self.planner = PublishPlanner(paths=self.paths)

    def tearDown(self):
        self.tmp.cleanup()

    def sample(self):
        return {
            "title": "测试标题", "content": "测试正文内容",
            "images": ["images/photo1.jpg"], "tags": ["记录"], "window_days": 3,
        }

    def test_defaults_are_safe(self):
        cfg = self.planner.normalized_config()
        self.assertFalse(cfg["enabled"])
        self.assertTrue(cfg["dry_run"])
        self.assertEqual(cfg["max_per_day"], 1)

    def test_add_task_auto_schedule_unauthorized(self):
        task = self.planner.add_task(self.sample())
        self.assertEqual(task["status"], "pending")
        self.assertTrue(task["planned_at"])
        self.assertFalse(task["authorized"])
        self.assertEqual(task["images"], ["/app/images/photo1.jpg"])

    def test_reject_invalid_image_path(self):
        data = self.sample()
        data["images"] = ["/etc/passwd"]
        with self.assertRaises(ValueError):
            self.planner.add_task(data)

    def test_dry_run_writes_ledger_without_real_intent(self):
        task = self.planner.add_task(self.sample())
        res = self.planner.dry_run_task(task["id"])
        self.assertTrue(res["dry_run"])
        events = [json.loads(x) for x in self.paths["ledger"].read_text().splitlines()]
        modes = [e.get("mode") for e in events if e.get("event") == "intent"]
        self.assertNotIn("real", modes)
        self.assertTrue(any(e.get("event") == "result" and e.get("status") == "dry_run"
                            for e in events))

    def test_restart_with_inflight_intent_marks_uncertain(self):
        """进程在请求发出后崩溃：恢复时必须标 uncertain，绝不自动重排重发。"""
        task = self.planner.add_task(self.sample())
        append_event(self.paths["ledger"], {
            "event": "intent", "ts": datetime.now().isoformat(timespec="seconds"),
            "task_id": task["id"], "execution_id": "exec1",
            "mode": "real", "delivery": "platform_schedule",
            "planned_at": task["planned_at"], "payload_hash": "abc",
        })
        recovered = PublishPlanner(paths=self.paths)
        t = next(t for t in recovered.tasks if t["id"] == task["id"])
        self.assertEqual(t["status"], "uncertain")
        self.assertEqual(t["planned_at"], "")

    def test_restart_with_success_never_resends(self):
        task = self.planner.add_task(self.sample())
        append_event(self.paths["ledger"], {
            "event": "intent", "ts": datetime.now().isoformat(timespec="seconds"),
            "task_id": task["id"], "execution_id": "exec2",
            "mode": "real", "delivery": "platform_schedule",
            "planned_at": task["planned_at"], "payload_hash": "abc",
        })
        append_event(self.paths["ledger"], {
            "event": "result", "ts": datetime.now().isoformat(timespec="seconds"),
            "task_id": task["id"], "execution_id": "exec2",
            "status": "success", "http_status": 200, "response_summary": "{}",
        })
        recovered = PublishPlanner(paths=self.paths)
        t = next(t for t in recovered.tasks if t["id"] == task["id"])
        self.assertEqual(t["status"], "done")
        self.assertEqual(t["planned_at"], "")

    def test_resolution_retry_reschedules(self):
        task = self.planner.add_task(self.sample())
        append_event(self.paths["ledger"], {
            "event": "intent", "ts": datetime.now().isoformat(timespec="seconds"),
            "task_id": task["id"], "execution_id": "exec3",
            "mode": "real", "delivery": "immediate",
            "planned_at": task["planned_at"], "payload_hash": "abc",
        })
        recovered = PublishPlanner(paths=self.paths)
        self.assertEqual(recovered.resolve_uncertain(task["id"], "retry")["status"], "pending")
        self.assertTrue(recovered.snapshot()["tasks"][0]["planned_at"])

    def test_content_plan_drafts_not_scheduled_or_published(self):
        """方向计划产出草稿：无图、不排期、不授权，崩溃恢复也不进入执行。"""
        result = self.planner.create_plan({
            "direction": "女性向内容", "cadence_days": 2, "start_date": "2027-01-02",
            "items": [{"title": f"第{i}篇", "content": "正文", "tags": ["生活"]}
                      for i in range(1, 4)],
        })
        self.assertEqual(len(result["tasks"]), 3)
        self.assertEqual(len(self.planner.plans), 1)
        for t in result["tasks"]:
            self.assertEqual(t["status"], "draft")
            self.assertEqual(t["stage"], "draft")
            self.assertEqual(t["images"], [])
            self.assertEqual(t["planned_at"], "")
            self.assertFalse(t["authorized"])
            self.assertTrue(t["not_before"])
        # 即使打开发帖开关，草稿也不会被提交
        self.planner.update_config({"enabled": True, "dry_run": False})
        self.planner._execute_due_locked()
        events = [json.loads(x) for x in self.paths["ledger"].read_text().splitlines()]
        self.assertFalse(any(e.get("event") == "intent" and e.get("mode") == "real"
                             for e in events))
        # 重启后草稿仍为草稿
        recovered = PublishPlanner(paths=self.paths)
        self.assertTrue(all(t["status"] == "draft" for t in recovered.tasks))
        snap = recovered.snapshot()
        self.assertEqual(snap["plans"][0]["summary"]["draft"], 3)

    def test_attach_images_and_authorize_batch(self):
        """补图转正后进入排期，但默认未授权；分批授权逐条记入账本。"""
        result = self.planner.create_plan({
            "direction": "女性向内容", "cadence_days": 2, "start_date": "2027-01-02",
            "items": [{"title": "第一篇", "content": "正文"}, {"title": "第二篇", "content": "正文"}],
        })
        ids = [t["id"] for t in result["tasks"]]
        ready = self.planner.attach_images(ids[0], ["images/a.jpg"])
        self.assertEqual(ready["stage"], "ready")
        self.assertEqual(ready["status"], "pending")
        self.assertEqual(ready["images"], ["/app/images/a.jpg"])
        self.assertTrue(ready["planned_at"])
        self.assertFalse(ready["authorized"])
        # 草稿仍不可补图以外的方式转正
        with self.assertRaises(ValueError):
            self.planner.attach_images(ids[0], ["images/b.jpg"])
        batch = self.planner.authorize_batch([ids[0]])
        self.assertTrue(batch[0]["authorized"])
        events = [json.loads(x) for x in self.paths["ledger"].read_text().splitlines()]
        self.assertTrue(any(e.get("event") == "ready" and e.get("task_id") == ids[0]
                            for e in events))
        self.assertTrue(any(e.get("event") == "authorized" and e.get("task_id") == ids[0]
                            for e in events))

    def test_config_validation(self):
        with self.assertRaises(ValueError):
            self.planner.update_config({"active_start": "99:00"})
        with self.assertRaises(ValueError):
            self.planner.update_config({"delivery": "invalid"})


if __name__ == "__main__":
    unittest.main()
