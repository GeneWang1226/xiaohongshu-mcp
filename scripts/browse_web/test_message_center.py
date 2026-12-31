"""消息中心回归测试：只读轮询、授权回复与基于真实账本的崩溃恢复。"""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from message_center import MessageCenter, read_jsonl_all

NOTIFICATIONS = {
    "tab": "mentions", "filtered": 1,
    "items": [
        {"id": "n1", "type": "comment", "comment_id": "c1", "comment_text": "写得好",
         "from": {"nickname": "小A", "user_id": "u1"}, "feed_id": "f1",
         "feed_title": "笔记一", "time": 1767000000},
        {"id": "n2", "type": "comment", "comment_id": "c2", "comment_text": "求更新",
         "from": {"nickname": "小B", "user_id": "u2"}, "feed_id": "f1", "time": 1767000100},
    ],
}


class FakeCaller:
    def __init__(self, unread=None, fail_reply=False):
        self.calls = []
        self.unread = unread or {"mentions": 2, "likes": 3, "connections": 0, "unread": 5}
        self.fail_reply = fail_reply

    def __call__(self, tool, arguments):
        self.calls.append((tool, arguments))
        if tool == "get_unread_count":
            return self.unread
        if tool == "list_notifications":
            return NOTIFICATIONS
        if tool == "reply_notification":
            if self.fail_reply:
                raise RuntimeError("连接中断（可能已到达平台）")
            return {"success": True, "message": "回复成功"}
        raise ValueError(tool)


class MessageCenterTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.paths = {
            "config": d / "message_config.json",
            "state": d / "message_state.json",
            "inbox": d / "message_inbox.json",
            "replies": d / "message_replies.json",
            "ledger": d / "reply_ledger.jsonl",
            "lock": d / "message.lock",
        }
        self.caller = FakeCaller()
        # 单测不依赖外部意图 Agent：默认模拟「后端不可用 → abstain」
        self.agent_patch = patch(
            "message_center.agent_classify_batch",
            side_effect=lambda texts: [{"priority": "unknown",
                                        "error": "no_embedding_backend"} for _ in texts])
        self.health_patch = patch("message_center.agent_health",
                                  return_value={"available": False})
        self.agent_patch.start()
        self.health_patch.start()
        self.addCleanup(self.agent_patch.stop)
        self.addCleanup(self.health_patch.stop)
        self.mc = MessageCenter(paths=self.paths, caller=self.caller)

    def tearDown(self):
        self.tmp.cleanup()

    def events(self):
        return read_jsonl_all(self.paths["ledger"])

    def test_default_all_switches_off(self):
        cfg = self.mc.normalized_config()
        self.assertFalse(cfg["poll_enabled"])
        self.assertFalse(cfg["enabled"])
        self.assertTrue(cfg["dry_run"])
        # 构造与启动都不允许自行触达上游
        self.assertEqual(self.caller.calls, [])
        self.mc.start()
        self.mc.stop()

    def test_poll_reads_unread_and_dedupes_inbox(self):
        out = self.mc.poll_once()
        self.assertEqual(out["unread"]["mentions"], 2)
        self.assertEqual(out["new_items"], 2)
        self.assertEqual([t for t, _ in self.caller.calls],
                         ["get_unread_count", "list_notifications"])
        # 再轮询一次不应重复入库
        self.mc.poll_once()
        self.assertEqual(len(self.mc.inbox), 2)
        self.assertEqual(self.mc.inbox[0]["nickname"], "小A")

    def test_poll_unread_only_does_not_clear_unread(self):
        self.mc.poll_once(fetch_override=False)
        self.assertEqual([t for t, _ in self.caller.calls], ["get_unread_count"])

    def test_reply_requires_authorization_and_switches(self):
        self.mc.poll_once()
        r = self.mc.add_reply("c1", "谢谢喜欢～")
        self.assertFalse(r["authorized"])
        self.assertEqual(self.mc.dry_run_reply(r["id"])["would_send"], False)
        # 默认全关：即便手动授权也不发
        self.mc.authorize_reply(r["id"])
        self.mc._execute_due_locked()
        self.assertFalse(any(t == "reply_notification" for t, _ in self.caller.calls))
        # 仅关闭演练、未开 enabled 也不发
        self.mc.update_config({"dry_run": False})
        self.mc._execute_due_locked()
        self.assertFalse(any(t == "reply_notification" for t, _ in self.caller.calls))
        # 两道开关都打开后，先由意图 Agent 分级（此处模拟人工改标为业务咨询），
        # 再等到 planned_at 才发
        self.mc.update_config({"enabled": True})
        self.mc.mark_category("n1", "high")
        self.mc.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        self.mc._execute_due_locked()
        self.assertTrue(any(t == "reply_notification" for t, _ in self.caller.calls))
        self.assertEqual(self.mc.replies[0]["status"], "done")
        kinds = [e["event"] for e in self.events()]
        self.assertIn("intent", kinds)
        self.assertIn("result", kinds)

    def test_real_request_writes_intent_before_result(self):
        self.mc.update_config({"enabled": True, "dry_run": False})
        r = self.mc.add_reply("c1", "谢谢")
        self.mc.authorize_reply(r["id"])
        self.mc.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        self.mc._execute_due_locked()
        ev = self.events()
        intent = next(e for e in ev if e["event"] == "intent")
        result = next(e for e in ev if e["event"] == "result")
        self.assertLess(ev.index(intent), ev.index(result))
        self.assertEqual(intent["execution_id"], result["execution_id"])
        self.assertEqual(result["status"], "success")

    def test_crash_leaves_inflight_intent_uncertain_never_retries(self):
        self.mc.update_config({"enabled": True, "dry_run": False})
        r = self.mc.add_reply("c1", "谢谢")
        self.mc.authorize_reply(r["id"])
        # 模拟崩溃：只留 intent，没有 result
        self.mc._append_event({"event": "intent", "reply_id": r["id"],
                               "execution_id": "eid_crash", "mode": "real",
                               "tool": "reply_notification", "comment_id": "c1"})
        recovered = MessageCenter(paths=self.paths, caller=self.caller)
        self.assertEqual(recovered.replies[0]["status"], "uncertain")
        recovered.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        recovered._execute_due_locked()
        self.assertEqual(recovered.caller.calls, [])
        self.assertEqual(recovered.replies[0]["status"], "uncertain")

    def test_network_failure_marks_unknown_not_retry(self):
        failing = FakeCaller(fail_reply=True)
        mc = MessageCenter(paths=self.paths, caller=failing)
        mc.update_config({"enabled": True, "dry_run": False})
        r = mc.add_reply("c1", "谢谢")
        mc.authorize_reply(r["id"])
        mc.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        mc._execute_due_locked()
        self.assertEqual(mc.replies[0]["status"], "uncertain")
        mc._execute_due_locked()
        self.assertEqual(sum(1 for t, _ in failing.calls if t == "reply_notification"), 1)

    def test_success_never_reposts_after_restart(self):
        self.mc.update_config({"enabled": True, "dry_run": False})
        r = self.mc.add_reply("c1", "谢谢")
        self.mc.authorize_reply(r["id"])
        self.mc.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        self.mc._execute_due_locked()
        before = len(self.caller.calls)
        restarted = MessageCenter(paths=self.paths, caller=self.caller)
        self.assertEqual(restarted.replies[0]["status"], "done")
        restarted.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        restarted._execute_due_locked()
        self.assertEqual(len(self.caller.calls), before)

    def test_daily_cap_and_min_gap(self):
        self.mc.update_config({"enabled": True, "dry_run": False})
        for i in range(4):
            r = self.mc.add_reply(f"c{i}", f"回复{i}")
            self.mc.authorize_reply(r["id"])
            self.mc.replies[i]["planned_at"] = "2020-01-01T00:00:00"
        # 最小间隔 2h 保护：一次 tick 最多一条
        self.mc._execute_due_locked()
        self.assertEqual(sum(1 for t, _ in self.caller.calls if t == "reply_notification"), 1)
        # 人为把账本记到昨天后继续，也受每日上限约束
        self.mc.update_config({"min_reply_gap_hours": 0, "max_replies_per_day": 1})
        self.mc._execute_due_locked()
        self.assertEqual(sum(1 for t, _ in self.caller.calls if t == "reply_notification"), 1)

    def test_blocked_priority_never_sends_until_manual_override(self):
        """Agent 不可用/判为噪声或风险时，即便授权也不自动发出。"""
        self.mc.poll_once()
        self.assertTrue(all(x["reply_priority"] == "unknown" for x in self.mc.inbox))
        r = self.mc.add_reply("c1", "谢谢")
        self.assertEqual(r["reply_priority"], "unknown")
        self.mc.update_config({"enabled": True, "dry_run": False})
        self.mc.authorize_reply(r["id"])
        self.mc.replies[0]["planned_at"] = "2020-01-01T00:00:00"
        self.mc._execute_due_locked()
        self.assertFalse(any(t == "reply_notification" for t, _ in self.caller.calls))
        self.assertTrue(any(e["event"] == "skipped_by_policy" for e in self.events()))
        # 人工改标后解除护栏，仍须逐条授权
        self.mc.mark_category("n1", "high")
        self.mc._execute_due_locked()
        self.assertTrue(any(t == "reply_notification" for t, _ in self.caller.calls))

    def test_candidates_are_business_first_with_interaction_cap(self):
        self.mc.poll_once()
        for mid, priority in [("n1", "high"), ("n2", "optional")]:
            self.mc.mark_category(mid, priority)
        self.mc.update_config({"interaction_candidate_cap": 1})
        cands = self.mc.reply_candidates()
        self.assertEqual([c["reply_priority"] for c in cands], ["high", "optional"])
        self.assertEqual(cands[0]["candidate_reason"], "业务咨询·优先回复")
        self.mc.update_config({"reply_policy": "business_only"})
        self.assertEqual([c["reply_priority"] for c in self.mc.reply_candidates()], ["high"])
        self.mc.update_config({"reply_policy": "manual"})
        self.assertEqual(self.mc.reply_candidates(), [])

    def test_ignored_written_once_to_ledger(self):
        self.mc.poll_once()
        self.mc.mark_category("n1", "none")
        self.mc.mark_category("n2", "review")
        first = self.mc.classify_inbox(force=True)
        second = self.mc.classify_inbox(force=True)
        ignored = [e for e in self.events() if e["event"] == "ignored"]
        self.assertEqual(len(ignored), 2)
        # 人工改标过的条目不会被向量重算覆盖，也不重复写忽略事件
        self.assertEqual(first["classified"], 0)
        self.assertEqual(second["ignored_logged"], 0)
        self.assertEqual([x["reply_priority"] for x in self.mc.inbox], ["none", "review"])

    def test_config_validation(self):
        with self.assertRaises(ValueError):
            self.mc.update_config({"active_start": "99:99"})
        with self.assertRaises(ValueError):
            self.mc.update_config({"enabled": "yes"})
        with self.assertRaises(ValueError):
            self.mc.update_config({"max_replies_per_day": 0})


if __name__ == "__main__":
    unittest.main()
