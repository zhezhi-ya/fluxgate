"""FastAPI 应用入口与连接池生命周期管理（对应 DEV_SPEC 第 3、5 章；探针见 ``api/ops.py``）。"""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from fluxgate.api.admin import router as admin_router
from fluxgate.api.middlewares import (
    RequestBodyLimitMiddleware,
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.api.middlewares.admin_audit import AdminAuditMiddleware
from fluxgate.api.ops import router as ops_router
from fluxgate.api.v1 import router as v1_router
from fluxgate.config import get_settings
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.core.billing.tokenizer import warm_up_tokenizer
from fluxgate.core.proxy.safe_network import create_upstream_client
from fluxgate.core.proxy.stream_proxy import DEFAULT_DRAIN_TIMEOUT_S, drain_background_tasks
from fluxgate.core.ratelimit.limiter import Limiter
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
    upstream_client = create_upstream_client(settings)
    application.state.mysql_engine = mysql_engine
    application.state.mysql_sessionmaker = mysql_sessionmaker
    application.state.redis = redis_client
    application.state.upstream_client = upstream_client
    # 进程级单例：M3 的 L1 缓存/Singleflight/失效监听挂在它上面，不能每请求新建
    application.state.key_authenticator = KeyAuthenticator(mysql_sessionmaker)
    # 进程级单例：M3 多维原子限流器
    limiter = Limiter(redis_client, settings)
    application.state.limiter = limiter
    tokenizer_warmup = asyncio.create_task(warm_up_tokenizer(timeout=None))

    try:
        yield
    finally:
        tokenizer_warmup.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tokenizer_warmup
        # 先排空在途收尾任务（关闭上游 + 记录结果/结算回调/释放限流租约），再关闭它们依赖的连接池
        await drain_background_tasks(DEFAULT_DRAIN_TIMEOUT_S)
        await limiter.aclose()
        await upstream_client.aclose()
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
        RequestBodyLimitMiddleware,
        max_bytes=settings.max_request_body_bytes,
        # 数据面 /v1/* 使用独立的（更大的）chat 请求体上限，管理端仍为 max_request_body_bytes
        prefix_limits={"/v1": settings.max_chat_body_bytes},
    )
    application.add_middleware(AdminAuditMiddleware)
    application.add_middleware(TraceMiddleware)

    application.include_router(ops_router)
    application.include_router(admin_router)
    application.include_router(v1_router)
    return application


app = create_app()
