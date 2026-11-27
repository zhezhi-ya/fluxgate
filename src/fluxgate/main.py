"""FastAPI 应用入口与生命周期管理空壳（对应 DEV_SPEC 第 3、5 章）。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from fluxgate.config import get_settings
from fluxgate.logging import setup_logging


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """管理网关进程生命周期（M0 空壳，后续里程碑接入连接池与优雅停机）。"""
    settings = get_settings()
    setup_logging(settings.log_level)
    # TODO(M1/M3): 初始化与关闭 MySQL / Redis 异步连接池，并在停机时 drain 活跃 SSE 流
    yield


def create_app() -> FastAPI:
    """创建并配置 FastAPI 应用实例。"""
    application = FastAPI(
        title="FluxGate",
        description="高并发大模型统一 API 网关与流式计费调度系统",
        version="0.1.0",
        lifespan=lifespan,
    )

    @application.get("/healthz", tags=["ops"])
    async def healthz() -> dict[str, str]:
        """存活探针端点。"""
        return {"status": "ok"}

    return application


app = create_app()
