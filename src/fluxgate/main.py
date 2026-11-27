"""FastAPI 应用入口、连接池生命周期管理与运维探针（对应 DEV_SPEC 第 3、5、6.5 章）。"""

import inspect
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from fluxgate.api.admin import router as admin_router
from fluxgate.api.middlewares import (
    RequestBodyLimitMiddleware,
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.api.middlewares.admin_audit import AdminAuditMiddleware
from fluxgate.config import get_settings
from fluxgate.errors import build_error_payload
from fluxgate.logging import setup_logging
from fluxgate.storage.mysql.session import close_mysql, init_mysql
from fluxgate.storage.redis.client import close_redis, init_redis

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    """管理网关进程生命周期：创建并在停机时优雅释放 MySQL 引擎与 Redis 连接池。"""
    settings = get_settings()
    setup_logging(settings.log_level)

    mysql_engine, mysql_sessionmaker = init_mysql(settings)
    redis_client = init_redis(settings)
    application.state.mysql_engine = mysql_engine
    application.state.mysql_sessionmaker = mysql_sessionmaker
    application.state.redis = redis_client

    try:
        yield
    finally:
        await close_redis(redis_client)
        await close_mysql(mysql_engine)


def create_app() -> FastAPI:
    """创建并配置 FastAPI 应用实例。"""
    settings = get_settings()
    is_prod = settings.app_env == "prod"
    application = FastAPI(
        title="FluxGate",
        description="高并发大模型统一 API 网关与流式计费调度系统",
        version="0.1.0",
        lifespan=lifespan,
        # prod 不暴露交互文档与 OpenAPI（避免未授权方枚举 /admin/* 接口定义）
        docs_url=None if is_prod else "/docs",
        redoc_url=None if is_prod else "/redoc",
        openapi_url=None if is_prod else "/openapi.json",
        # 关闭尾斜杠 307 重定向：/admin/tenants/ 与 /admin/tenants 语义不同，未命中即 404/401
        redirect_slashes=False,
    )

    register_exception_handlers(application)
    application.add_middleware(UnhandledErrorMiddleware)
    # 位于 Audit 之内、Unhandled 之外：413 也会被审计并带 X-Request-ID
    application.add_middleware(
        RequestBodyLimitMiddleware, max_bytes=settings.max_request_body_bytes
    )
    application.add_middleware(AdminAuditMiddleware)
    application.add_middleware(TraceMiddleware)

    @application.get("/healthz", tags=["ops"])
    async def healthz() -> dict[str, str]:
        """存活探针端点（不依赖任何外部存储服务）。"""
        return {"status": "ok"}

    @application.get("/readyz", tags=["ops"], response_model=None)
    async def readyz(request: Request) -> JSONResponse:
        """就绪探针端点：检查 MySQL SELECT 1 与 Redis PING，任一失败返回 503。"""
        mysql_ok = False
        redis_ok = False

        engine: object = getattr(request.app.state, "mysql_engine", None)
        if isinstance(engine, AsyncEngine):
            try:
                async with engine.connect() as conn:
                    val = (await conn.execute(text("SELECT 1"))).scalar()
                    mysql_ok = val == 1
            except Exception:
                logger.warning("MySQL readiness check failed", exc_info=True)

        redis_client: object = getattr(request.app.state, "redis", None)
        if isinstance(redis_client, Redis):
            try:
                ping_res = redis_client.ping()
                pong = await ping_res if inspect.isawaitable(ping_res) else bool(ping_res)
                redis_ok = bool(pong)
            except Exception:
                logger.warning("Redis readiness check failed", exc_info=True)

        checks = {
            "mysql": "ok" if mysql_ok else "unavailable",
            "redis": "ok" if redis_ok else "unavailable",
        }
        if mysql_ok and redis_ok:
            return JSONResponse(status_code=200, content={"status": "ok", "checks": checks})

        return JSONResponse(
            status_code=503,
            content={
                **build_error_payload(
                    "Service dependencies are not ready",
                    error_type="service_unavailable",
                    code="dependency_unavailable",
                    param=None,
                ),
                "status": "unavailable",
                "checks": checks,
            },
        )

    application.include_router(admin_router)
    return application


app = create_app()
