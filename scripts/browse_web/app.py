"""FastAPI 应用：提供只读浏览定时与发帖任务计划的 Web 管理接口与页面。"""

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from mcp_server import CombinedASGI, create_mcp_server
from scheduler import INDEX_FILE, Scheduler, tail_jsonl
from task_scheduler import PublishPlanner


class RunRequest(BaseModel):
    no_jitter: bool = False


class AuthorizeRequest(BaseModel):
    authorized: bool = True


class ResolveRequest(BaseModel):
    resolution: str


scheduler = Scheduler()
planner = PublishPlanner(browse_scheduler=scheduler)
mcp_server = create_mcp_server(planner, scheduler)
mcp_app = mcp_server.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp_server.session_manager.run():
        scheduler.start()
        planner.start()
        try:
            yield
        finally:
            planner.stop()
            scheduler.stop()


app = FastAPI(title="浏览与发帖任务管理", lifespan=lifespan)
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
