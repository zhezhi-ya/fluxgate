# syntax=docker/dockerfile:1

# ==============================================================================
# Stage 1: Builder (Python 3.12 + uv 虚拟环境构建运行依赖与项目包)
# ==============================================================================
FROM python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

RUN uv venv /app/.venv

COPY pyproject.toml README.md ./
COPY src ./src
COPY mock_upstream ./mock_upstream

RUN uv pip install --python /app/.venv/bin/python --no-cache-dir .

# ==============================================================================
# Stage 2: Runtime (最小化非 root 运行镜像)
# ==============================================================================
FROM python:3.12-slim AS runtime

RUN groupadd --gid 10001 fluxgate \
    && useradd --uid 10001 --gid fluxgate --shell /usr/sbin/nologin --create-home fluxgate

WORKDIR /app

COPY --from=builder --chown=fluxgate:fluxgate /app/.venv /app/.venv
COPY --chown=fluxgate:fluxgate alembic.ini ./
COPY --chown=fluxgate:fluxgate migrations ./migrations
COPY --chown=fluxgate:fluxgate mock_upstream ./mock_upstream

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER fluxgate

EXPOSE 8000

CMD ["uvicorn", "fluxgate.main:app", "--host", "0.0.0.0", "--port", "8000"]
