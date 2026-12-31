"""MCP 服务注册表：读取客户端连接配置、探测端点、浏览工具、安全调试。

连接配置由 WorkBuddy 客户端读取（~/.codebuddy/mcp.json 与 ~/.workbuddy/mcp.json），
本模块不做连接托管，只提供「查看 / 校验 / 生成 / 安全调试」能力，复用同一 Web 端口。
写入类工具默认禁止在线调试，必须显式 allow_write，避免误触真实平台操作。
"""

import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

from scheduler import DATA_DIR, load_json, save_json

CONFIG_ROOT = Path(os.getenv("MCP_CONFIG_ROOT", "/app/config"))
CONFIG_FILES = {
    "codebuddy": CONFIG_ROOT / "codebuddy" / "mcp.json",
    "workbuddy": CONFIG_ROOT / "workbuddy" / "mcp.json",
}
BACKUP_DIR = DATA_DIR / "mcp_config_backups"

# 会改变本地状态或触达平台的工具，在线调试默认拒绝
WRITE_PATTERN = re.compile(
    r"(publish|post_comment|reply|like|favorite|delete|authorize|cancel|resolve|"
    r"attach|add_|create_|update_|reschedule|run_|stop_|set_|remove_|clear_)", re.I)

HEADERS = {"Content-Type": "application/json",
           "Accept": "application/json, text/event-stream"}


def parse_jsonrpc(raw):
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


def is_write_tool(name):
    return bool(WRITE_PATTERN.search(name or ""))


class MCPRegistry:
    def __init__(self, config_files=None, cache_ttl=60):
        self.config_files = config_files or CONFIG_FILES
        self.cache_ttl = cache_ttl
        self.lock = threading.RLock()
        self._cache = {}

    # ---------- 配置 ----------

    def read_configs(self):
        out = {}
        for target, path in self.config_files.items():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                servers = data.get("mcpServers", {}) if isinstance(data, dict) else {}
                out[target] = {"path": str(path), "exists": True,
                               "servers": servers if isinstance(servers, dict) else {},
                               "error": ""}
            except FileNotFoundError:
                out[target] = {"path": str(path), "exists": False, "servers": {},
                               "error": "文件不存在"}
            except (OSError, ValueError) as exc:
                out[target] = {"path": str(path), "exists": True, "servers": {},
                               "error": str(exc)}
        return out

    def primary_servers(self):
        """以 codebuddy 配置为准（WorkBuddy 实际读取的那份），缺失时回退 workbuddy。"""
        cfg = self.read_configs()
        for key in ("codebuddy", "workbuddy"):
            if cfg[key]["servers"]:
                return cfg[key]["servers"]
        return {}

    def write_configs(self, servers, targets=("codebuddy", "workbuddy")):
        if not isinstance(servers, dict):
            raise ValueError("servers 须为对象")
        cleaned = {}
        for name, entry in servers.items():
            if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", str(name)):
                raise ValueError(f"服务名非法: {name}")
            if not isinstance(entry, dict):
                raise ValueError(f"{name} 的配置须为对象")
            url = str(entry.get("url", "")).strip()
            if not re.match(r"^https?://[^\s]+$", url):
                raise ValueError(f"{name} 的 url 非法（须为 http/https）")
            item = {"url": url}
            if entry.get("type"):
                item["type"] = str(entry["type"])
            if isinstance(entry.get("headers"), dict):
                item["headers"] = entry["headers"]
            cleaned[str(name)] = item
        payload = {"mcpServers": cleaned}
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        written = []
        for target in targets:
            if target not in self.config_files:
                raise ValueError(f"未知配置目标: {target}")
            path = self.config_files[target]
            if path.exists():
                backup = BACKUP_DIR / f"{target}-mcp-{stamp}.json"
                backup.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
                written.append(str(backup))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
                            encoding="utf-8")
            written.append(str(path))
        with self.lock:
            self._cache.clear()
        return {"servers": cleaned, "written": written}

    # ---------- JSON-RPC ----------

    @staticmethod
    def _rpc(url, method, params, timeout=15, extra_headers=None):
        body = json.dumps({"jsonrpc": "2.0", "id": str(uuid.uuid4())[:8],
                           "method": method, "params": params},
                          ensure_ascii=False).encode("utf-8")
        headers = dict(HEADERS)
        if extra_headers:
            headers.update(extra_headers)
        req = urllib.request.Request(url, data=body, method="POST", headers=headers)
        t0 = time.monotonic()
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
        return parse_jsonrpc(raw), int((time.monotonic() - t0) * 1000), resp.headers

    @staticmethod
    def _entry_headers(entry):
        h = entry.get("headers") or {}
        return {str(k): str(v) for k, v in h.items()} if isinstance(h, dict) else {}

    def probe(self, name, entry, with_tools=True):
        url = str(entry.get("url", "")).rstrip("/")
        info = {"name": name, "url": url, "type": entry.get("type", "http"),
                "ok": False, "latency_ms": 0, "error": "", "server_info": {},
                "protocol_version": "", "tools": [], "tool_count": 0,
                "checked_at": datetime.now().isoformat(timespec="seconds")}
        try:
            data, ms, headers = self._rpc(
                url, "initialize",
                {"protocolVersion": "2025-03-26", "capabilities": {},
                 "clientInfo": {"name": "mcp-web-manager", "version": "1.0"}},
                timeout=10, extra_headers=self._entry_headers(entry))
            result = data.get("result") or {}
            info["latency_ms"] = ms
            info["server_info"] = result.get("serverInfo") or {}
            info["protocol_version"] = result.get("protocolVersion", "")
            session = headers.get("mcp-session-id")
            if with_tools:
                tdata, tms, _ = self._rpc(
                    url, "tools/list", {}, timeout=15,
                    extra_headers=({"mcp-session-id": session} if session
                                   else self._entry_headers(entry)))
                tools = (tdata.get("result") or {}).get("tools") or []
                info["tools"] = tools
                info["tool_count"] = len(tools)
                info["latency_ms"] = ms + tms
            info["ok"] = True
        except Exception as exc:
            info["error"] = str(exc)[:300]
        return info

    def cached_probe(self, name, entry, force=False):
        key = f"{name}|{entry.get('url')}"
        with self.lock:
            hit = self._cache.get(key)
            if not force and hit and time.time() - hit[0] < self.cache_ttl:
                return hit[1]
        info = self.probe(name, entry)
        with self.lock:
            self._cache[key] = (time.time(), info)
        return info

    def overview(self, force=False):
        cfg = self.read_configs()
        servers = self.primary_servers()
        probes = [self.cached_probe(name, entry, force=force)
                  for name, entry in servers.items()]
        return {
            "configs": cfg,
            "servers": servers,
            "probes": probes,
            "healthy": sum(1 for p in probes if p["ok"]),
            "tool_total": sum(p["tool_count"] for p in probes),
            "server_time": datetime.now().isoformat(timespec="seconds"),
        }

    def tools_of(self, name):
        entry = self.primary_servers().get(name)
        if not entry:
            raise ValueError(f"未注册的服务: {name}")
        return self.cached_probe(name, entry, force=True)

    def call_tool(self, name, tool, arguments, allow_write=False):
        entry = self.primary_servers().get(name)
        if not entry:
            raise ValueError(f"未注册的服务: {name}")
        if not isinstance(arguments, dict):
            raise ValueError("arguments 须为对象")
        if is_write_tool(tool) and not allow_write:
            raise ValueError("该工具会改变状态或触达平台，需显式确认后才可在线调试")
        data, ms, _ = self._rpc(entry["url"], "tools/call",
                                {"name": tool, "arguments": arguments}, timeout=120,
                                extra_headers=self._entry_headers(entry))
        if "error" in data:
            raise RuntimeError(str(data["error"])[:500])
        return {"result": data.get("result"), "latency_ms": ms,
                "checked_at": datetime.now().isoformat(timespec="seconds")}

    def snippets(self):
        servers = self.primary_servers()
        body = json.dumps({"mcpServers": servers}, ensure_ascii=False, indent=2)
        cmds = "\n".join(
            f"claude mcp add --transport http {n} {e.get('url')}"
            for n, e in servers.items())
        return {"json": body, "claude_code": cmds,
                "endpoints": [{"name": n, "url": e.get("url")} for n, e in servers.items()]}
