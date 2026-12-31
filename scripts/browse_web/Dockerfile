FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim

ENV TZ=Asia/Shanghai
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# 保持与宿主机一致的目录结构，使 scheduler.py 推导出的 DATA_DIR=/app/docker/data
# 与 BROWSE_SCRIPT=/app/scripts/browse_feeds.py 正确指向挂载内容
WORKDIR /app/scripts/browse_web
COPY scripts/browse_web/pyproject.toml scripts/browse_web/uv.lock ./
RUN uv sync --frozen --no-dev

COPY scripts/browse_web/app.py scripts/browse_web/run.py scripts/browse_web/scheduler.py scripts/browse_web/task_scheduler.py scripts/browse_web/mcp_server.py scripts/browse_web/message_center.py scripts/browse_web/mcp_registry.py scripts/browse_web/intent_api.py scripts/browse_web/index.html ./
COPY scripts/browse_feeds.py /app/scripts/browse_feeds.py

EXPOSE 18061

CMD ["uv", "run", "--frozen", "--no-dev", "python", "run.py", "--host", "0.0.0.0", "--port", "18061"]
