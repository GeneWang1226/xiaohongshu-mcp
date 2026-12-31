FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim
WORKDIR /app
COPY scripts/intent_agent/pyproject.toml scripts/intent_agent/uv.lock ./
RUN uv sync --frozen --no-dev
COPY scripts/intent_agent/app.py scripts/intent_agent/config.py \
     scripts/intent_agent/embedder.py scripts/intent_agent/rerank.py \
     scripts/intent_agent/router.py scripts/intent_agent/calibrate.py \
     scripts/intent_agent/examples.json scripts/intent_agent/run.py ./
ENV PATH="/app/.venv/bin:$PATH" \
    PORT=18062 \
    INTENT_AGENT_CONFIG=/app/docker/data/intent_agent.json
EXPOSE 18062
CMD ["python", "run.py"]
