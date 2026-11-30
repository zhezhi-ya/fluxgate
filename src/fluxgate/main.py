"""FastAPI 应用入口与连接池生命周期管理（DEV_SPEC 第 3、5、6.11 章；探针见 ``api/ops.py``）。"""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from redis.asyncio import Redis

from fluxgate.api.admin import router as admin_router
from fluxgate.api.middlewares import (
    MetricsMiddleware,
    RequestBodyLimitMiddleware,
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.api.middlewares.admin_audit import AdminAuditMiddleware
from fluxgate.api.ops import router as ops_router
from fluxgate.api.v1 import router as v1_router
from fluxgate.config import get_settings
from fluxgate.core.auth.auth_cache import AuthCache
from fluxgate.core.auth.invalidation_listener import InvalidationListener
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.core.billing.pricing import PricingCache
from fluxgate.core.billing.quota_manager import QuotaManager
from fluxgate.core.billing.tokenizer import warm_up_tokenizer
from fluxgate.core.proxy.safe_network import create_upstream_client
from fluxgate.core.proxy.stream_proxy import DEFAULT_DRAIN_TIMEOUT_S, drain_background_tasks
from fluxgate.core.ratelimit.limiter import Limiter
from fluxgate.core.router.circuit_breaker import CircuitBreaker
from fluxgate.logging import setup_logging
from fluxgate.storage.mysql.session import close_mysql, init_mysql
from fluxgate.storage.redis.client import close_redis, create_redis_client, init_redis
from fluxgate.storage.redis.lua_registry import get_lua_registry

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    """管理网关进程生命周期：创建并在停机时优雅释放 MySQL 引擎与 Redis 连接池。"""
    settings = get_settings()
    setup_logging(settings.log_level)

    mysql_engine, mysql_sessionmaker = init_mysql(settings)
    redis_client = init_redis(settings)
    if hasattr(redis_client, "script_load"):
        await get_lua_registry(redis_client).preload()
    upstream_client = create_upstream_client(settings)
    application.state.mysql_engine = mysql_engine
    application.state.mysql_sessionmaker = mysql_sessionmaker
    application.state.redis = redis_client
    application.state.upstream_client = upstream_client
    # 进程级单例：L1 缓存/Singleflight 在 AuthCache 与 PricingCache 里，不能每请求新建
    auth_cache = AuthCache(settings, redis_client)
    pricing_cache = PricingCache(settings)
    application.state.auth_cache = auth_cache
    application.state.pricing_cache = pricing_cache
    application.state.key_authenticator = KeyAuthenticator(mysql_sessionmaker, auth_cache)
    # 真实 Redis 下监听任务独占轻量连接池（单进程仅需 1 条订阅连接，max_connections=2）；
    # 单测注入桩对象时直接复用该桩，不在无网络单测中创建真实连接池。
    if isinstance(redis_client, Redis):
        listener_redis: Any = create_redis_client(settings, max_connections=2)
        close_listener_redis = True
    else:
        listener_redis = redis_client
        close_listener_redis = False
    invalidation_listener = InvalidationListener(
        listener_redis,
        auth_cache,
        pricing_cache=pricing_cache,
        close_client_on_stop=close_listener_redis,
    )
    application.state.invalidation_listener = invalidation_listener
    if hasattr(listener_redis, "pubsub"):
        invalidation_listener.start()
    # 进程级单例：M3 多维限流器 + M4 额度预冻结/结算管理器 + M5 分布式三态熔断器 + 分词器后台预热
    limiter = Limiter(redis_client, settings)
    quota_manager = QuotaManager(redis_client, mysql_sessionmaker, settings)
    circuit_breaker = CircuitBreaker(redis_client, settings)
    application.state.limiter = limiter
    application.state.quota_manager = quota_manager
    application.state.circuit_breaker = circuit_breaker
    tokenizer_warmup = asyncio.create_task(warm_up_tokenizer(timeout=None))

    try:
        yield
    finally:
        tokenizer_warmup.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tokenizer_warmup
        # 先取消 Pub/Sub 监听任务并清理在途回源，随后排空流式收尾、熔断、结算与限流任务，最后关池
        await invalidation_listener.stop()
        await auth_cache.aclose()
        await pricing_cache.aclose()
        await drain_background_tasks(DEFAULT_DRAIN_TIMEOUT_S)
        await circuit_breaker.aclose()
        await quota_manager.aclose()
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
    # 最外层 Prometheus HTTP 监控中间件（捕获 401/413/422/429/500 全部状态码，路由模板低基数）
    application.add_middleware(MetricsMiddleware)

    application.include_router(ops_router)
    application.include_router(admin_router)
    application.include_router(v1_router)
    return application


app = create_app()
