"""管理端鉴权缓存失效（best-effort；DEV_SPEC 6.9.1「管理端触发点」）。

约定：
- 调用方必须已 ``commit()`` MySQL（“先提交 MySQL，再失效 Redis”），且此时不再持有任何 MySQL 连接；
- 先同步淘汰本进程 ``app.state.auth_cache`` 的对应 L1 条目（保证受理写请求的实例自身具备零延迟的
  read-your-own-writes，即使 Pub/Sub 环回尚未送达或 Redis 故障）；
- 再经 ``auth_invalidate.lua`` 在同一次原子调用内完成：DEL 缓存 Key + SET 墓碑 + PUBLISH；
- Redis 失败仅记录 WARNING（含 “cache invalidation failed” 字样，**不含 Key 明文/哈希**），
  不影响 HTTP 结果：L1 的 TTL 兜底，L2 失效失败时的最坏窗口为 L2 TTL。
"""

import inspect
import logging
from typing import Any

from fastapi import Request

from fluxgate.api.deps import get_redis
from fluxgate.config import get_settings
from fluxgate.core.auth.auth_cache import (
    CACHE_INVALIDATE_CHANNEL,
    AuthCache,
    invalidate_api_key,
    invalidate_tenant,
)
from fluxgate.core.billing.pricing import PricingCache, build_pricing_invalidation_payload

logger = logging.getLogger(__name__)


async def resolve_redis_client(request: Request) -> Any | None:
    """尝试获取 Redis 客户端（兼容 dependency_overrides 与 app.state.redis，不抛 503）。"""
    override = request.app.dependency_overrides.get(get_redis)
    if override is not None:
        sig = inspect.signature(override)
        result = override(request) if len(sig.parameters) >= 1 else override()
        if inspect.isawaitable(result):
            return await result
        return result
    return getattr(request.app.state, "redis", None)


def _local_auth_cache(request: Request) -> AuthCache | None:
    cache: object = getattr(request.app.state, "auth_cache", None)
    return cache if isinstance(cache, AuthCache) else None


def _local_pricing_cache(request: Request) -> PricingCache | None:
    cache: object = getattr(request.app.state, "pricing_cache", None)
    return cache if isinstance(cache, PricingCache) else None


def invalidate_local_api_key_l1(request: Request, *, key_hash: str) -> None:
    """仅同步淘汰本进程 L1 中的指定 API Key 事实（用于幂等重复吊销跳过冗余 Redis 广播）。"""
    local_cache = _local_auth_cache(request)
    if local_cache is not None:
        local_cache.invalidate_key_l1(key_hash)


async def best_effort_invalidate_api_key(
    request: Request,
    *,
    api_key_id: int,
    key_hash: str,
) -> None:
    invalidate_local_api_key_l1(request, key_hash=key_hash)

    try:
        redis_client = await resolve_redis_client(request)
        if redis_client is None:
            logger.warning(
                "cache invalidation failed: Redis client is not configured (target=api_key "
                "key_id=%s)",
                api_key_id,
            )
            return
        await invalidate_api_key(
            redis_client,
            key_hash,
            tombstone_ttl_seconds=get_settings().auth_tombstone_ttl_seconds,
        )
    except Exception:
        logger.warning(
            "cache invalidation failed: target=api_key key_id=%s "
            "(L1 TTL bounds staleness; L2 worst case is its TTL)",
            api_key_id,
            exc_info=True,
        )


async def best_effort_invalidate_tenant(request: Request, *, tenant_id: int) -> None:
    local_cache = _local_auth_cache(request)
    if local_cache is not None:
        local_cache.invalidate_tenant_l1(tenant_id)

    try:
        redis_client = await resolve_redis_client(request)
        if redis_client is None:
            logger.warning(
                "cache invalidation failed: Redis client is not configured (target=tenant "
                "tenant_id=%s)",
                tenant_id,
            )
            return
        await invalidate_tenant(
            redis_client,
            tenant_id,
            tombstone_ttl_seconds=get_settings().auth_tombstone_ttl_seconds,
        )
    except Exception:
        logger.warning(
            "cache invalidation failed: target=tenant tenant_id=%s "
            "(L1 TTL bounds staleness; L2 worst case is its TTL)",
            tenant_id,
            exc_info=True,
        )


async def best_effort_invalidate_pricing(request: Request, *, model_name: str) -> None:
    """同步淘汰本进程 ``PricingCache`` 并通过 ``channel:cache_invalidate`` 广播定价失效。"""
    local_pricing = _local_pricing_cache(request)
    if local_pricing is not None:
        local_pricing.invalidate_model_l1(model_name)

    try:
        redis_client = await resolve_redis_client(request)
        if redis_client is None:
            logger.warning(
                "cache invalidation failed: Redis client is not configured (target=pricing "
                "model_name=%s)",
                model_name,
            )
            return
        publish_fn = getattr(redis_client, "publish", None)
        if callable(publish_fn):
            await publish_fn(
                CACHE_INVALIDATE_CHANNEL,
                build_pricing_invalidation_payload(model_name),
            )
    except Exception:
        logger.warning(
            "cache invalidation failed: target=pricing model_name=%s (L1 TTL bounds staleness)",
            model_name,
            exc_info=True,
        )


__all__ = [
    "best_effort_invalidate_api_key",
    "best_effort_invalidate_pricing",
    "best_effort_invalidate_tenant",
    "invalidate_local_api_key_l1",
    "resolve_redis_client",
]
