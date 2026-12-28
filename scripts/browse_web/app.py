"""FastAPI 应用：提供浏览定时任务的 Web 管理接口与页面。"""

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from scheduler import INDEX_FILE, Scheduler, tail_jsonl


class RunRequest(BaseModel):
    no_jitter: bool = False


@asynccontextmanager
async def lifespan(_app: FastAPI):
    scheduler.start()
    try:
        yield
    finally:
        scheduler.stop()


scheduler = Scheduler()
app = FastAPI(title="浏览定时任务管理", lifespan=lifespan)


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
