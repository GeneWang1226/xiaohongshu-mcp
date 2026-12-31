"""FastAPI 应用：浏览调度、发帖排期、消息评论与 MCP 服务管理的统一 Web 接口与页面。"""

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from intent_api import agent_call, agent_request, test_texts
from mcp_registry import MCPRegistry
from mcp_server import CombinedASGI, create_mcp_server
from message_center import MessageCenter
from scheduler import INDEX_FILE, Scheduler, tail_jsonl
from task_scheduler import PublishPlanner


class RunRequest(BaseModel):
    no_jitter: bool = False


class AuthorizeRequest(BaseModel):
    authorized: bool = True


class ResolveRequest(BaseModel):
    resolution: str


class CallToolRequest(BaseModel):
    server: str
    tool: str
    arguments: dict[str, Any] = {}
    allow_write: bool = False


scheduler = Scheduler()
planner = PublishPlanner(browse_scheduler=scheduler)
messages = MessageCenter(browse_scheduler=scheduler)
registry = MCPRegistry()
mcp_server = create_mcp_server(planner, scheduler, messages)
mcp_app = mcp_server.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp_server.session_manager.run():
        scheduler.start()
        planner.start()
        messages.start()
        try:
            yield
        finally:
            messages.stop()
            planner.stop()
            scheduler.stop()


app = FastAPI(title="小红书任务与 MCP 管理台", lifespan=lifespan)
asgi = CombinedASGI(app, mcp_app)


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(INDEX_FILE, media_type="text/html; charset=utf-8")


@app.get("/api/status")
def status():
    return scheduler.status()


@app.get("/api/logs")
def logs():
    limit = scheduler.config.get("max_log_lines", 100)
    return {
        "runs": list(reversed(tail_jsonl(scheduler.paths["runs"], limit))),
        "feeds": list(reversed(tail_jsonl(scheduler.paths["browse_log"], limit))),
    }


@app.post("/api/config")
def update_config(patch: dict[str, Any]):
    try:
        return {"config": scheduler.update_config(patch)}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/run")
def run_now(req: RunRequest = RunRequest()):
    return scheduler.start_run(no_jitter=req.no_jitter, source="manual")


@app.post("/api/stop")
def stop_run():
    return scheduler.stop_run()


@app.get("/api/tasks")
def tasks():
    return planner.snapshot()


@app.post("/api/tasks")
def add_task(data: dict[str, Any]):
    try:
        return {"task": planner.add_task(data), "tasks": planner.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tasks/config")
def update_publish_config(patch: dict[str, Any]):
    try:
        return {"config": planner.update_config(patch), "tasks": planner.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tasks/reschedule")
def reschedule():
    return planner.reschedule()


@app.post("/api/plans")
def create_plan(data: dict[str, Any]):
    try:
        result = planner.create_plan(data)
        return {"plan": result["plan"], "tasks": result["tasks"],
                "snapshot": planner.snapshot()}
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tasks/{task_id}/images")
def attach_images(task_id: str, data: dict[str, Any]):
    try:
        return {"task": planner.attach_images(task_id, data.get("images") or []),
                "snapshot": planner.snapshot()}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tasks/authorize-batch")
def authorize_batch(data: dict[str, Any]):
    try:
        items = planner.authorize_batch(data.get("task_ids") or [],
                                        data.get("authorized", True))
        return {"count": len(items), "snapshot": planner.snapshot()}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tasks/{task_id}/authorize")
def authorize_task(task_id: str, req: AuthorizeRequest):
    try:
        return {"task": planner.authorize_task(task_id, req.authorized),
                "tasks": planner.snapshot()}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/api/tasks/{task_id}/cancel")
def cancel_task(task_id: str):
    try:
        return {"task": planner.cancel_task(task_id), "tasks": planner.snapshot()}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/api/tasks/{task_id}/dry-run")
def dry_run_task(task_id: str):
    try:
        return planner.dry_run_task(task_id)
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/api/tasks/{task_id}/resolve")
def resolve_task(task_id: str, req: ResolveRequest):
    try:
        return {"task": planner.resolve_uncertain(task_id, req.resolution),
                "tasks": planner.snapshot()}
    except (KeyError, ValueError) as e:
        raise HTTPException(status_code=404 if isinstance(e, KeyError) else 400, detail=str(e))


# ---------- 消息与评论 ----------

@app.get("/api/messages")
def message_snapshot():
    return messages.snapshot()


@app.post("/api/messages/config")
def update_message_config(patch: dict[str, Any]):
    try:
        return {"config": messages.update_config(patch), "snapshot": messages.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/poll")
def poll_messages(data: dict[str, Any] | None = None):
    try:
        override = (data or {}).get("fetch_details")
        return {"result": messages.poll_once(fetch_override=override),
                "snapshot": messages.snapshot()}
    except (RuntimeError, ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/replies")
def add_message_reply(data: dict[str, Any]):
    try:
        return {"reply": messages.add_reply(data.get("comment_id", ""),
                                            data.get("content", ""),
                                            data.get("message_id", "")),
                "snapshot": messages.snapshot()}
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/replies/{reply_id}/authorize")
def authorize_message_reply(reply_id: str, req: AuthorizeRequest):
    try:
        return {"reply": messages.authorize_reply(reply_id, req.authorized),
                "snapshot": messages.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/replies/{reply_id}/cancel")
def cancel_message_reply(reply_id: str):
    try:
        return {"reply": messages.cancel_reply(reply_id), "snapshot": messages.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/replies/{reply_id}/resolve")
def resolve_message_reply(reply_id: str, req: ResolveRequest):
    try:
        return {"reply": messages.resolve_uncertain_reply(reply_id, req.resolution),
                "snapshot": messages.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/messages/replies/{reply_id}/dry-run")
def dry_run_message_reply(reply_id: str):
    try:
        return messages.dry_run_reply(reply_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


# ---------- 独立意图 Agent 管理（密钥由 Web 接管，转发给 18062） ----------

@app.get("/api/intent/overview")
def intent_overview():
    try:
        health = agent_request("GET", "/health")
        config = agent_request("GET", "/config")
    except Exception as e:
        health, config = {"available": False, "error": str(e)[:200]}, {}
    snap = messages.snapshot()
    return {"health": health, "config": config,
            "policy": snap["policy"], "policy_text": snap["policy_text"],
            "priority_text": snap["priority_text"],
            "category_counts": snap["category_counts"],
            "candidates": snap["candidates"]}


@app.post("/api/intent/config")
def intent_config(patch: dict[str, Any]):
    try:
        out = agent_request("POST", "/config", patch, timeout=15)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"意图 Agent 不可达: {str(e)[:200]}")
    if not out.get("ok"):
        raise HTTPException(status_code=400, detail=out.get("error", "配置保存失败"))
    return out


@app.post("/api/intent/reclassify")
def intent_reclassify():
    return {"result": messages.classify_inbox(force=True),
            "snapshot": messages.snapshot()}


@app.post("/api/intent/mark")
def intent_mark(data: dict[str, Any]):
    try:
        return {"result": messages.mark_category(str(data.get("message_id", "")),
                                                 str(data.get("priority", ""))),
                "snapshot": messages.snapshot()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/intent/calibrate")
def intent_calibrate():
    try:
        return agent_request("GET", "/calibrate", timeout=180)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)[:200])


# ---------- Agent 测试区（纯只读，只调 embedding/rerank，不触碰收件箱与账本） ----------

@app.post("/api/intent/classify")
def intent_classify(data: dict[str, Any]):
    text = test_texts([data.get("text", "")])[0]
    return agent_call("POST", "/classify", {"text": text})


@app.post("/api/intent/classify/batch")
def intent_classify_batch(data: dict[str, Any]):
    texts = test_texts(data.get("texts", ""))
    results = agent_call("POST", "/classify/batch", {"texts": texts}, timeout=180)
    if not isinstance(results, list) or len(results) != len(texts):
        raise HTTPException(status_code=502, detail="意图 Agent 返回结果数量不符")
    return {"texts": texts,
            "results": [dict(text=t, **(r if isinstance(r, dict) else {})) for t, r in zip(texts, results)]}


@app.post("/api/intent/warmup")
def intent_warmup():
    return agent_call("POST", "/warmup", {}, timeout=10)


# ---------- MCP 服务管理 ----------

@app.get("/api/mcp/overview")
def mcp_overview():
    return registry.overview()


@app.post("/api/mcp/refresh")
def mcp_refresh():
    return registry.overview(force=True)


@app.get("/api/mcp/tools")
def mcp_tools(server: str):
    try:
        return registry.tools_of(server)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/api/mcp/probe")
def mcp_probe(data: dict[str, Any]):
    url, name = str(data.get("url", "")).strip(), str(data.get("name", "probe"))
    if not url.startswith("http://") and not url.startswith("https://"):
        raise HTTPException(status_code=400, detail="url 须为 http/https")
    return registry.probe(name, {"url": url}, with_tools=True)


@app.post("/api/mcp/call")
def mcp_call(req: CallToolRequest):
    try:
        return registry.call_tool(req.server, req.tool, req.arguments, req.allow_write)
    except (ValueError, RuntimeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/mcp/snippets")
def mcp_snippets():
    return registry.snippets()


@app.post("/api/mcp/config")
def mcp_write_config(data: dict[str, Any]):
    try:
        targets = data.get("targets") or ["codebuddy", "workbuddy"]
        return registry.write_configs(data.get("servers") or {}, tuple(targets))
    except (ValueError, OSError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))
