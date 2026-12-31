"""MCP 服务注册表回归测试：配置读写、容器内地址重写与写入类工具保护。"""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import mcp_registry
from mcp_registry import MCPRegistry, is_write_tool

SERVERS = {
    "xhs-publish-planner": {"url": "http://localhost:18061/mcp", "type": "http"},
    "xiaohongshu-mcp": {"url": "http://localhost:18060/mcp", "type": "http"},
}


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.files = {"codebuddy": d / "codebuddy" / "mcp.json",
                      "workbuddy": d / "workbuddy" / "mcp.json"}
        self.files["codebuddy"].parent.mkdir()
        self.files["workbuddy"].parent.mkdir()
        for p in self.files.values():
            p.write_text(json.dumps({"mcpServers": SERVERS}), encoding="utf-8")
        self.backup = d / "backups"
        patcher = patch.object(mcp_registry, "BACKUP_DIR", self.backup)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.reg = MCPRegistry(config_files=self.files)

    def tearDown(self):
        self.tmp.cleanup()

    def test_read_configs_and_primary(self):
        cfg = self.reg.read_configs()
        self.assertEqual(cfg["codebuddy"]["servers"], SERVERS)
        self.assertEqual(self.reg.primary_servers(), SERVERS)

    def test_write_tool_detection(self):
        for name in ["publish_content", "add_publish_task", "authorize_reply",
                     "reply_notification", "update_message_config", "run_browse_now"]:
            self.assertTrue(is_write_tool(name), name)
        for name in ["get_overview", "list_publish_tasks", "get_unread_count",
                     "list_notifications", "get_publish_ledger", "check_login_status"]:
            self.assertFalse(is_write_tool(name), name)

    def test_runtime_url_rewrite_for_container(self):
        with patch.dict(os.environ, {"XHS_BASE_URL": "http://xiaohongshu-mcp:18060"}):
            self.assertEqual(MCPRegistry._runtime_url("http://localhost:18060/mcp"),
                             "http://xiaohongshu-mcp:18060/mcp")
            # 本服务端口不应被重写
            self.assertEqual(MCPRegistry._runtime_url("http://localhost:18061/mcp"),
                             "http://localhost:18061/mcp")
            # 非 localhost 不动
            self.assertEqual(MCPRegistry._runtime_url("http://example.com:18060/mcp"),
                             "http://example.com:18060/mcp")
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(MCPRegistry._runtime_url("http://localhost:18060/mcp"),
                             "http://localhost:18060/mcp")

    def test_probe_keeps_configured_url_but_uses_runtime_url(self):
        calls = []

        def fake_rpc(url, method, params, timeout=15, extra_headers=None):
            calls.append(url)
            payload = {"result": {"serverInfo": {"name": "x"}, "protocolVersion": "2025-03-26"}}
            if method == "tools/list":
                payload = {"result": {"tools": [{"name": "get_overview"}]}}
            return payload, 5, {}

        with patch.dict(os.environ, {"XHS_BASE_URL": "http://xiaohongshu-mcp:18060"}), \
             patch.object(MCPRegistry, "_rpc", staticmethod(fake_rpc)):
            info = self.reg.probe("xiaohongshu-mcp", SERVERS["xiaohongshu-mcp"])
        self.assertTrue(info["ok"])
        self.assertEqual(info["url"], "http://localhost:18060/mcp")
        self.assertEqual(info["probe_url"], "http://xiaohongshu-mcp:18060/mcp")
        self.assertEqual(info["tool_count"], 1)
        self.assertEqual(calls, ["http://xiaohongshu-mcp:18060/mcp"] * 2)

    def test_write_tool_call_requires_confirmation(self):
        with self.assertRaises(ValueError):
            self.reg.call_tool("xiaohongshu-mcp", "publish_content", {})
        with patch.object(MCPRegistry, "_rpc", return_value=({"result": {"ok": True}}, 5, {})):
            out = self.reg.call_tool("xiaohongshu-mcp", "publish_content", {}, allow_write=True)
        self.assertEqual(out["result"], {"ok": True})

    def test_write_configs_validates_and_backs_up(self):
        new_servers = {"only-one": {"url": "http://localhost:18061/mcp", "type": "http"}}
        out = self.reg.write_configs(new_servers)
        self.assertEqual(self.reg.primary_servers(), new_servers)
        for p in self.files.values():
            self.assertEqual(json.loads(p.read_text(encoding="utf-8"))["mcpServers"], new_servers)
        backups = list(self.backup.glob("*.json"))
        self.assertEqual(len(backups), 2)
        self.assertEqual(json.loads(backups[0].read_text(encoding="utf-8"))["mcpServers"], SERVERS)
        with self.assertRaises(ValueError):
            self.reg.write_configs({"bad name": {"url": "http://localhost:18061/mcp"}})
        with self.assertRaises(ValueError):
            self.reg.write_configs({"ok": {"url": "ftp://localhost/x"}})

    def test_snippets(self):
        s = self.reg.snippets()
        self.assertIn("localhost:18060/mcp", s["json"])
        self.assertIn("claude mcp add", s["claude_code"])
        self.assertEqual(len(s["endpoints"]), 2)


if __name__ == "__main__":
    unittest.main()
