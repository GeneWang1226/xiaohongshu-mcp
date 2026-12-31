"""意图 Agent 测试区只读代理的回归测试（不启动服务、不写账本）。"""

import unittest
from unittest.mock import patch

from fastapi import HTTPException

from intent_api import agent_call, agent_request, test_texts


class TestTextValidation(unittest.TestCase):
    def test_string_lines_are_trimmed_and_empties_dropped(self):
        self.assertEqual(test_texts(" 这个多少钱 \n\n  哈哈哈\n"),
                         ["这个多少钱", "哈哈哈"])

    def test_list_input(self):
        self.assertEqual(test_texts(["a", "", None, 12]), ["a", "12"])

    def test_empty_rejected(self):
        for raw in ("", "  \n\n", [], None, 123):
            with self.subTest(raw=raw), self.assertRaises(HTTPException) as ctx:
                test_texts(raw)
            self.assertEqual(ctx.exception.status_code, 400)

    def test_too_long_rejected(self):
        with self.assertRaises(HTTPException):
            test_texts(["x" * 2001])

    def test_too_many_rejected(self):
        with self.assertRaises(HTTPException) as ctx:
            test_texts([f"t{i}" for i in range(51)])
        self.assertIn("50", ctx.exception.detail)

    def test_boundary_accepted(self):
        self.assertEqual(len(test_texts(["x" * 2000])), 1)
        self.assertEqual(len(test_texts([f"t{i}" for i in range(50)])), 50)


class TestAgentProxy(unittest.TestCase):
    @patch("intent_api.urllib.request.urlopen")
    def test_agent_request_posts_json_and_returns_payload(self, opener):
        class Resp:
            def read(self): return b'{"priority":"high"}'
            def __enter__(self): return self
            def __exit__(self, *a): return False
        opener.return_value = Resp()
        out = agent_request("POST", "/classify", {"text": "多少钱"})
        self.assertEqual(out, {"priority": "high"})
        req = opener.call_args[0][0]
        self.assertEqual(req.get_method(), "POST")
        self.assertIn(b'"text"', req.data)

    @patch("intent_api.agent_request", return_value={"warmup": {"built": 4}})
    def test_agent_call_passthrough(self, mocked):
        self.assertEqual(agent_call("POST", "/warmup", {}), {"warmup": {"built": 4}})
        self.assertEqual(mocked.call_args[0][:2], ("POST", "/warmup"))

    @patch("intent_api.agent_request", side_effect=TimeoutError("timed out"))
    def test_agent_call_unreachable_is_502(self, _mocked):
        with self.assertRaises(HTTPException) as ctx:
            agent_call("POST", "/classify", {"text": "x"})
        self.assertEqual(ctx.exception.status_code, 502)
        self.assertIn("不可达", ctx.exception.detail)


if __name__ == "__main__":
    unittest.main()
