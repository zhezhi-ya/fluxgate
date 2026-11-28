"""充值后向 Redis 额度热副本同步（对应 DEV_SPEC 6.3 第 8 条 / 7.2）。

``quota:balance:{tenant_id}`` 仅当 **已存在** 时才 ``INCRBY``（Lua 原子实现）；不存在则跳过，
留给 M4 的带锁懒加载从 MySQL 重建。调用方须保证仅在 MySQL 事务提交成功之后、且仅限首次入账时调用。
"""

import logging

from redis.asyncio import Redis

from fluxgate.storage.redis.lua_registry import get_lua_registry, load_lua_script

__all__ = [
    "INCRBY_IF_EXISTS_SCRIPT",
    "incr_balance_if_exists",
    "load_lua_script",
    "quota_balance_key",
    "sync_recharge_to_redis",
]

logger = logging.getLogger(__name__)

INCRBY_IF_EXISTS_SCRIPT = "incrby_if_exists.lua"


def quota_balance_key(tenant_id: int) -> str:
    """租户实时可用额度 Key（DEV_SPEC 7.2）。"""
    return f"quota:balance:{tenant_id}"


async def incr_balance_if_exists(redis: Redis, tenant_id: int, amount_micros: int) -> int | None:
    """若余额 Key 存在则原子 ``INCRBY`` 并返回新值；Key 不存在返回 ``None``（不创建）。"""
    registry = get_lua_registry(redis)
    result = await registry.run(
        INCRBY_IF_EXISTS_SCRIPT,
        keys=[quota_balance_key(tenant_id)],
        args=[amount_micros],
    )
    return None if result is None else int(result)


async def sync_recharge_to_redis(
    redis: Redis | None,
    tenant_id: int,
    amount_micros: int,
) -> bool:
    """尽力而为的充值同步：任何 Redis 异常仅记录告警，绝不向上抛出（不影响 HTTP 结果）。

    返回 True 表示 Redis 余额 Key 已被增加；False 表示 Key 不存在被跳过或 Redis 异常。
    """
    if redis is None:
        logger.warning(
            "Redis client unavailable; skip quota balance sync after recharge: tenant_id=%s",
            tenant_id,
        )
        return False
    try:
        new_value = await incr_balance_if_exists(redis, tenant_id, amount_micros)
    except Exception:
        logger.warning(
            "Redis quota balance sync failed after committed recharge "
            "(to be reconciled from MySQL): tenant_id=%s amount_micros=%s",
            tenant_id,
            amount_micros,
            exc_info=True,
        )
        return False
    return new_value is not None
