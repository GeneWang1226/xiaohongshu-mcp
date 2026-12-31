"""MCP 入口：把发帖任务排期与只读浏览调度暴露为 MCP 工具。

与 Web 共用同一个 PublishPlanner / Scheduler 实例及真实请求账本。
安全约定：发帖调度默认关闭且默认演练；新增任务默认未授权，必须逐条授权并显式
关闭演练模式才会真实提交。崩溃后只以真实请求账本为准，不自动重发未知结果任务。
方向计划生成的条目先处于草稿态（允许无图、不排期、不执行），补图转正后仍需分批审核授权。
"""

import json

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from task_scheduler import read_jsonl_all


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, indent=2)


def create_mcp_server(planner, scheduler):
    mcp = FastMCP(
        "xiaohongshu-publish-planner",
        stateless_http=True,
        json_response=True,
        # 同端口的 Web 写接口已面向同一网络开放，MCP 不额外收紧 Host 校验，
        # 避免客户端经局域网 IP 或容器服务名访问时被 421 拒绝。
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @mcp.tool()
    def get_overview() -> str:
        """查看浏览调度与发帖任务的整体状态、安全护栏和任务统计。"""
        ps = planner.snapshot()
        ss = scheduler.status()
        counts = {}
        for t in ps["tasks"]:
            counts[t["status"]] = counts.get(t["status"], 0) + 1
        return _dump({
            "browse": {"enabled": ss["config"]["enabled"], "running": ss["running"],
                       "next_due": ss["next_due"]},
            "publish": {"config": ps["config"], "task_counts": counts,
                        "total": len(ps["tasks"]), "server_time": ps["server_time"]},
        })

    @mcp.tool()
    def list_publish_tasks() -> str:
        """列出所有发帖任务、自动排期时间、授权状态与派生状态（以真实请求账本为准）。"""
        return _dump(planner.snapshot()["tasks"])

    @mcp.tool()
    def add_publish_task(title: str, content: str, images: list[str],
                         tags: list[str] | None = None, window_days: int = 3,
                         deadline: str = "") -> str:
        """新建一个图文发帖任务并自动排期。默认未授权、不发布；确认内容后需先授权。

        images 为容器内路径（如 images/photo1.jpg，对应宿主机 docker/images）。
        window_days 为几天内完成，deadline 可选 YYYY-MM-DD 最晚日期。
        """
        try:
            task = planner.add_task({
                "title": title, "content": content, "images": images,
                "tags": tags or [], "window_days": window_days, "deadline": deadline,
            })
            return _dump({"task": task})
        except (ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def authorize_task(task_id: str, authorized: bool = True) -> str:
        """对指定任务设置发布授权（逐条确认）。授权本身不会立即发布，仍受护栏与排期约束。"""
        try:
            return _dump({"task": planner.authorize_task(task_id, authorized)})
        except KeyError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def cancel_task(task_id: str) -> str:
        """取消指定任务，并把决定写入真实请求账本。"""
        try:
            return _dump({"task": planner.cancel_task(task_id)})
        except KeyError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def dry_run_task(task_id: str) -> str:
        """演练指定任务：记录将发内容与目标时间，不调用小红书任何接口。"""
        try:
            return _dump(planner.dry_run_task(task_id))
        except KeyError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def resolve_uncertain_task(task_id: str, resolution: str) -> str:
        """人工确认结果未知的任务：resolution 为 done（确认已发布）或 retry（确认未发布并重排）。"""
        try:
            return _dump({"task": planner.resolve_uncertain(task_id, resolution)})
        except (KeyError, ValueError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def update_publish_config(enabled: bool | None = None,
                              dry_run: bool | None = None,
                              active_start: str | None = None,
                              active_end: str | None = None,
                              max_per_day: int | None = None,
                              min_gap_hours: int | None = None,
                              schedule_lead_hours: int | None = None,
                              delivery: str | None = None,
                              max_retries: int | None = None,
                              default_window_days: int | None = None) -> str:
        """修改发帖调度安全护栏；改动立即生效并重排任务。默认 enabled=False、dry_run=True。"""
        patch = {k: v for k, v in locals().items() if v is not None}
        try:
            return _dump({"config": planner.update_config(patch)})
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def reschedule_tasks() -> str:
        """依据真实请求账本重新编排未完成任务的时间；已成功或结果未知的任务不重排重发。"""
        return _dump(planner.reschedule())

    @mcp.tool()
    def create_content_plan(direction: str, items: list[dict],
                            cadence_days: int = 2, start_date: str = "",
                            end_date: str = "", notes: str = "") -> str:
        """按内容方向批量规划一段时间的文案草稿（如半个月到两个月）。

        items 每项含 title、content，可选 tags、deadline；cadence_days 为建议间隔天数。
        草稿允许无图片、不排期、不授权、不发布；补齐图片后才转正进入排期，仍需分批审核授权。
        """
        try:
            result = planner.create_plan({
                "direction": direction, "items": items, "cadence_days": cadence_days,
                "start_date": start_date, "end_date": end_date, "notes": notes,
            })
            return _dump({"plan": result["plan"], "count": len(result["tasks"]),
                          "task_ids": [t["id"] for t in result["tasks"]]})
        except (ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def list_content_plans() -> str:
        """查看所有方向内容计划及各计划的草稿/待执行/已完成统计。"""
        return _dump(planner.snapshot()["plans"])

    @mcp.tool()
    def attach_images(task_id: str, images: list[str]) -> str:
        """为草稿补齐图片并转正为可排期任务；仍默认未授权，需分批审核授权后才可能发布。"""
        try:
            return _dump({"task": planner.attach_images(task_id, images)})
        except (KeyError, ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def authorize_batch(task_ids: list[str], authorized: bool = True) -> str:
        """按批审核授权多个任务：逐条记入账本，不绕过 enabled/dry_run 护栏。"""
        try:
            items = planner.authorize_batch(task_ids, authorized)
            return _dump({"count": len(items),
                          "tasks": [{"id": t["id"], "authorized": t["authorized"]} for t in items]})
        except (KeyError, ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def get_publish_ledger(limit: int = 50) -> str:
        """查看真实请求账本（append-only），含 intent / result / resolution 事件。"""
        events = read_jsonl_all(planner.paths["ledger"])
        return _dump(list(reversed(events[-max(1, min(limit, 500)):])))

    @mcp.tool()
    def run_browse_now(no_jitter: bool = False) -> str:
        """手动触发一次只读浏览首页信息流（不做点赞、评论或发帖）。"""
        return _dump(scheduler.start_run(no_jitter=no_jitter, source="mcp"))

    @mcp.tool()
    def stop_browse() -> str:
        """停止当前运行中的只读浏览任务。"""
        return _dump(scheduler.stop_run())

    return mcp


class CombinedASGI:
    """按路径分发：/mcp 交给 FastMCP，其余交给 FastAPI。"""

    def __init__(self, fastapi_app, mcp_app):
        self.fastapi_app = fastapi_app
        self.mcp_app = mcp_app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].rstrip("/") == "/mcp":
            await self.mcp_app(scope, receive, send)
        else:
            await self.fastapi_app(scope, receive, send)
