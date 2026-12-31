"""MCP 入口：把发帖任务排期、只读浏览调度与消息评论管理暴露为 MCP 工具。

与 Web 共用同一个 PublishPlanner / Scheduler / MessageCenter 实例及真实请求账本。
安全约定：发帖与回复调度默认关闭且默认演练；新增任务默认未授权，必须逐条授权并显式
关闭演练模式才会真实提交。崩溃后只以真实请求账本为准，不自动重发未知结果任务。
方向计划生成的条目先处于草稿态（允许无图、不排期、不执行），补图转正后仍需分批审核授权。
消息轮询默认关闭，只读优先；回复话术由人工预置，绝不自动编造回复。
"""

import json

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from task_scheduler import read_jsonl_all


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, indent=2)


def create_mcp_server(planner, scheduler, messages=None):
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
        out = {
            "browse": {"enabled": ss["config"]["enabled"], "running": ss["running"],
                       "next_due": ss["next_due"]},
            "publish": {"config": ps["config"], "task_counts": counts,
                        "total": len(ps["tasks"]), "server_time": ps["server_time"]},
        }
        if messages is not None:
            ms = messages.snapshot()
            out["messages"] = {"config": ms["config"], "unread": ms["state"].get("unread", {}),
                               "last_poll_at": ms["state"].get("last_poll_at", ""),
                               "next_poll_at": ms["state"].get("next_poll_at", ""),
                               "inbox": len(ms["inbox"]), "replies": len(ms["replies"])}
        return _dump(out)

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

    # ---------- 消息与评论 ----------

    @mcp.tool()
    def get_message_overview() -> str:
        """查看消息轮询配置、通知未读数、收件箱与回复任务统计及下次轮询时间。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        ms = messages.snapshot()
        counts = {}
        for r in ms["replies"]:
            counts[r["status"]] = counts.get(r["status"], 0) + 1
        return _dump({"config": ms["config"], "state": ms["state"],
                      "inbox_size": len(ms["inbox"]), "reply_counts": counts,
                      "server_time": ms["server_time"]})

    @mcp.tool()
    def list_messages(limit: int = 50) -> str:
        """查看已收录的通知/评论收件箱（含 comment_id、评论内容、昵称、笔记标题）。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        return _dump(messages.snapshot()["inbox"][:max(1, min(limit, 200))])

    @mcp.tool()
    def poll_messages_now(fetch_details: bool | None = None) -> str:
        """手动低频查看一次消息：先读未读数（不清未读），有未读时按需拉评论详情。

        fetch_details=None 跟随配置；显式 false 时只读未读数，不清除未读标记。
        这是显式触发的真实只读请求，不会自动回复任何内容。
        """
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"result": messages.poll_once(fetch_override=fetch_details)})
        except (RuntimeError, ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def list_replies() -> str:
        """查看所有回复草稿/任务状态（以真实请求账本为准）。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        return _dump(messages.snapshot()["replies"])

    @mcp.tool()
    def add_reply_draft(comment_id: str, content: str, message_id: str = "") -> str:
        """为收到的某条评论预置回复话术。默认未授权、不发送，需人工确认后授权。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"reply": messages.add_reply(comment_id, content, message_id)})
        except (ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def dry_run_reply(reply_id: str) -> str:
        """演练一条回复：只展示将发出的工具名与参数，不触达上游。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump(messages.dry_run_reply(reply_id))
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def authorize_reply(reply_id: str, authorized: bool = True) -> str:
        """逐条授权/撤销授权一条回复；仍受 enabled 与 dry_run 两道全局护栏约束。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"reply": messages.authorize_reply(reply_id, authorized)})
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def cancel_reply(reply_id: str) -> str:
        """取消一条尚未发出的回复；结果未知的回复请用 resolve_uncertain_reply。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"reply": messages.cancel_reply(reply_id)})
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def resolve_uncertain_reply(reply_id: str, resolution: str) -> str:
        """人工确认结果未知的回复：done(已回复) / retry(确认未回复并重排) / cancelled。

        用于服务中断或网络异常后留下的 in-flight intent，系统绝不自动重发。
        """
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"reply": messages.resolve_uncertain_reply(reply_id, resolution)})
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def update_message_config(patch: dict) -> str:
        """更新消息轮询与回复护栏配置。

        关键开关：poll_enabled(低频只读轮询)、fetch_notifications(拉评论详情，会清未读)、
        enabled(允许真实回复)、dry_run(演练)。频率：poll_interval_hours、poll_jitter_min/max、
        active_start/end、max_replies_per_day、min_reply_gap_hours、notification_limit。
        默认全部关闭且演练，只有显式打开 enabled 并关闭 dry_run 后才可能真实回复。
        """
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"config": messages.update_config(patch)})
        except (ValueError, TypeError) as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def get_reply_ledger(limit: int = 50) -> str:
        """查看回复真实请求账本（append-only），含 intent / result / resolution 事件。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        events = read_jsonl_all(messages.paths["ledger"])
        return _dump(list(reversed(events[-max(1, min(limit, 500)):])))

    # ---------- 意图分级与候选（Agent 本身不注册为 MCP，这里只是管理台入口） ----------

    @mcp.tool()
    def get_intent_overview() -> str:
        """查看独立意图 Agent 的向量后端、4 层路由、分级统计与回复策略。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        from message_center import agent_health
        snap = messages.snapshot()
        return _dump({"intent_agent": agent_health(), "policy": snap["policy"],
                      "policy_text": snap["policy_text"],
                      "category_counts": snap["category_counts"],
                      "candidate_count": len(snap["candidates"])})

    @mcp.tool()
    def list_reply_candidates(limit: int = 20) -> str:
        """列出值得回复的候选：业务咨询优先，高质量互动受独立小配额；只列候选不生成话术。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        return _dump(messages.reply_candidates(limit=max(1, min(limit, 100))))

    @mcp.tool()
    def mark_message_category(message_id: str, priority: str) -> str:
        """人工纠正向量分级漏判：priority 为 high / optional / review / none。

        只有显式改标后，被判为噪声、风险或未判定的条目才可能进入回复流程。
        """
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        try:
            return _dump({"result": messages.mark_category(message_id, priority),
                          "candidates": messages.reply_candidates()})
        except ValueError as e:
            return _dump({"error": str(e)})

    @mcp.tool()
    def reclassify_messages() -> str:
        """用独立意图 Agent 重新对收件箱做向量分级（人工改标不会被覆盖）。"""
        if messages is None:
            return _dump({"error": "消息中心未启用"})
        return _dump(messages.classify_inbox(force=True))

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
