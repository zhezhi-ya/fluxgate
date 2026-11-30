"""FastAPI 请求级依赖注入：数据库会话与 Redis 客户端（对应 DEV_SPEC 第 5、6.6.1、6.11 章）。

事务边界约定（``get_db_session``）：
1. 每个 HTTP 请求获取独立的 ``AsyncSession``（优先取自 ``app.state.mysql_sessionmaker``，
   若测试未启动 lifespan 则回退至 ``get_sessionmaker()``）。
2. **显式提交约定**：依赖函数本身**不自动执行** ``commit()``。
   - 只读接口直接使用 ``session`` 查询即可，请求结束自动归还连接。
   - 写操作接口（如开户、充值、签发/吊销密钥、替换渠道模型等）由调用方在完成全部修改后
     **显式调用 ``await session.commit()``**（若尚未触发 autobegin 亦可用
     ``async with session.begin():``，在先查后写的流程中统一推荐显式 ``commit()``）。
3. **异常自动回滚**：若路由处理或下游仓储抛出任何异常，``get_db_session`` 自动执行
   ``await session.rollback()`` 并原样向上抛出异常，交由统一异常处理器渲染响应。
"""

from collections.abc import AsyncGenerator
from typing import Annotated, Any

import httpx
from fastapi import Depends, Path, Query, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import get_settings
from fluxgate.core.auth.auth_cache import AuthCache
from fluxgate.core.auth.key_authenticator import AuthContext, KeyAuthenticator, parse_bearer_token
from fluxgate.core.billing.pricing import PricingCache
from fluxgate.core.billing.quota_manager import QuotaManager
from fluxgate.core.ratelimit.limiter import Limiter
from fluxgate.core.router.circuit_breaker import CircuitBreaker
from fluxgate.errors import ServiceUnavailableError
from fluxgate.storage.mysql.session import get_sessionmaker
from fluxgate.storage.redis.client import get_redis_client
from fluxgate.storage.redis.lua_registry import RedisScriptClient


async def get_db_session(request: Request) -> AsyncGenerator[AsyncSession, None]:
    """注入请求级 MySQL 异步会话（异常自动回滚，写操作由调用方显式 commit）。"""
    session_factory: async_sessionmaker[AsyncSession] | None = getattr(
        request.app.state,
        "mysql_sessionmaker",
        None,
    )
    if session_factory is None:
        session_factory = get_sessionmaker()

    async with session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


def get_redis(request: Request) -> Redis:
    """注入 lifespan 初始化并挂载于 ``app.state.redis`` 的异步 Redis 客户端。"""
    redis_client: object = getattr(request.app.state, "redis", None)
    if not isinstance(redis_client, Redis):
        raise ServiceUnavailableError("Redis client is not initialized on app.state")
    return redis_client


DbSessionDep = Annotated[AsyncSession, Depends(get_db_session)]
RedisDep = Annotated[Redis, Depends(get_redis)]


def get_session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    """注入会话工厂（数据面用它开**独立短会话**，避免在流式响应期间占用 MySQL 连接）。"""
    session_factory: async_sessionmaker[AsyncSession] | None = getattr(
        request.app.state,
        "mysql_sessionmaker",
        None,
    )
    return session_factory if session_factory is not None else get_sessionmaker()


def get_upstream_client(request: Request) -> httpx.AsyncClient:
    """注入 lifespan 创建并挂在 ``app.state.upstream_client`` 的全局共享上游 HTTP 客户端。"""
    client: object = getattr(request.app.state, "upstream_client", None)
    if not isinstance(client, httpx.AsyncClient):
        raise ServiceUnavailableError("Upstream client is not initialized on app.state")
    return client


def get_key_authenticator(
    request: Request,
    session_factory: Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)],
) -> KeyAuthenticator:
    """返回进程级单例 ``KeyAuthenticator``（``main.lifespan`` 创建并挂在 ``app.state``）。

    未启动 lifespan（部分单测直接用 ASGITransport）时惰性创建一次并缓存到 ``app.state``，
    仍保持“每个应用实例只有一个”。鉴权用独立短会话（见 ``KeyAuthenticator``）。
    """
    state = request.app.state
    authenticator: object = getattr(state, "key_authenticator", None)
    if not isinstance(authenticator, KeyAuthenticator):
        auth_cache: object = getattr(state, "auth_cache", None)
        if not isinstance(auth_cache, AuthCache):
            auth_cache = AuthCache(get_settings(), getattr(state, "redis", None))
            state.auth_cache = auth_cache
        authenticator = KeyAuthenticator(session_factory, auth_cache)
        state.key_authenticator = authenticator
    return authenticator


async def get_auth_context(
    request: Request,
    authenticator: Annotated[KeyAuthenticator, Depends(get_key_authenticator)],
) -> AuthContext:
    """数据面 API Key 鉴权依赖（``Authorization: Bearer fg-...``，失败为 OpenAI 兼容 401/403）。"""
    raw_key = parse_bearer_token(request.headers.get("authorization"))
    return await authenticator.authenticate(raw_key)


def get_limiter(request: Request) -> Limiter:
    """返回进程级单例 ``Limiter``（``main.lifespan`` 创建并挂载于 ``app.state.limiter``）。"""
    state = request.app.state
    limiter: object = getattr(state, "limiter", None)
    if not isinstance(limiter, Limiter):
        redis_obj: Any = getattr(state, "redis", None)
        if redis_obj is None:
            redis_obj = get_redis_client()
        redis_client: RedisScriptClient = redis_obj
        limiter = Limiter(redis_client, get_settings())
        state.limiter = limiter
    return limiter


def get_pricing_cache(request: Request) -> PricingCache:
    """返回进程级单例 ``PricingCache``（由 ``lifespan`` 挂载于 ``app.state.pricing_cache``）。"""
    state = request.app.state
    pricing_cache: object = getattr(state, "pricing_cache", None)
    if not isinstance(pricing_cache, PricingCache):
        pricing_cache = PricingCache(get_settings())
        state.pricing_cache = pricing_cache
    return pricing_cache


def get_quota_manager(
    request: Request,
    session_factory: Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)],
) -> QuotaManager:
    """返回进程级单例 ``QuotaManager``（由 ``lifespan`` 挂载于 ``app.state.quota_manager``）。"""
    state = request.app.state
    quota_manager: object = getattr(state, "quota_manager", None)
    if not isinstance(quota_manager, QuotaManager):
        redis_obj: Any = getattr(state, "redis", None)
        if redis_obj is None:
            redis_obj = get_redis_client()
        quota_manager = QuotaManager(redis_obj, session_factory, get_settings())
        state.quota_manager = quota_manager
    return quota_manager


def get_circuit_breaker(request: Request) -> CircuitBreaker:
    """返回进程级单例 ``CircuitBreaker``（挂载于 ``app.state.circuit_breaker``）。"""
    state = request.app.state
    cb: object = getattr(state, "circuit_breaker", None)
    if not isinstance(cb, CircuitBreaker):
        redis_obj: Any = getattr(state, "redis", None)
        if redis_obj is None:
            try:
                redis_obj = get_redis_client()
            except RuntimeError:
                redis_obj = None
        cb = CircuitBreaker(redis_obj, get_settings())
        state.circuit_breaker = cb
    return cb


SessionFactoryDep = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)]
LimiterDep = Annotated[Limiter, Depends(get_limiter)]
PricingCacheDep = Annotated[PricingCache, Depends(get_pricing_cache)]
QuotaManagerDep = Annotated[QuotaManager, Depends(get_quota_manager)]
CircuitBreakerDep = Annotated[CircuitBreaker, Depends(get_circuit_breaker)]
UpstreamClientDep = Annotated[httpx.AsyncClient, Depends(get_upstream_client)]
AuthContextDep = Annotated[AuthContext, Depends(get_auth_context)]

# MySQL BIGINT 有符号上界：超界的路径 ID / cursor 一律 422，不穿透到数据库层
MAX_BIGINT = 2**63 - 1
PositiveBigIntPath = Annotated[int, Path(ge=1, le=MAX_BIGINT, description="主键 ID")]
CursorQuery = Annotated[
    int | None, Query(ge=1, le=MAX_BIGINT, description="上一页返回的 next_cursor")
]

__all__ = [
    "MAX_BIGINT",
    "AuthContextDep",
    "CircuitBreakerDep",
    "CursorQuery",
    "DbSessionDep",
    "LimiterDep",
    "PositiveBigIntPath",
    "PricingCacheDep",
    "QuotaManagerDep",
    "RedisDep",
    "SessionFactoryDep",
    "UpstreamClientDep",
    "get_auth_context",
    "get_circuit_breaker",
    "get_db_session",
    "get_key_authenticator",
    "get_limiter",
    "get_pricing_cache",
    "get_quota_manager",
    "get_redis",
    "get_session_factory",
    "get_upstream_client",
]
