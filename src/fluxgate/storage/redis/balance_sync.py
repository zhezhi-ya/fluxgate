"""充值后向 Redis 额度热副本同步（对应 DEV_SPEC 6.3 第 8 条 / 6.10.2 / 7.2 / 强约束 3）。

设计要点：
- ``quota:balance:{tenant_id}`` 仅当 **已存在** 时才执行增量同步；不存在则返回 ``None``，
  留给 ``QuotaManager`` 的带锁冷启动懒加载从 MySQL 重建。
- 生产充值传入 ``ledger_id >= 1``，由 ``incrby_if_exists.lua`` 在单次原子调用中同时校验：
  1) ``ledger_id <= quota:recharge_watermark:{tenant_id}`` 时跳过（该充值已包含在快照中，
     防止“先提交 MySQL → 懒加载读新余额初始化 → 充值再 INCRBY”导致的双倍加款）；
  2) ``quota:recharge_applied:{ledger_id}`` 幂等键（``EX 600``）防重复应用，且不抬高水位，
     从而保证多笔新充值（如 ``ledger_id=11`` 先于 ``10`` 乱序到达 Redis）均成功入账不漏加。
"""

import logging

from redis.asyncio import Redis

from fluxgate.storage.redis.lua_registry import get_lua_registry, load_lua_script

__all__ = [
    "DEFAULT_RECHARGE_APPLIED_TTL_SECONDS",
    "INCRBY_IF_EXISTS_SCRIPT",
    "incr_balance_if_exists",
    "load_lua_script",
    "quota_balance_key",
    "quota_recharge_applied_key",
    "quota_recharge_watermark_key",
    "sync_recharge_to_redis",
]

logger = logging.getLogger(__name__)

INCRBY_IF_EXISTS_SCRIPT = "incrby_if_exists.lua"
DEFAULT_RECHARGE_APPLIED_TTL_SECONDS = 600


def quota_balance_key(tenant_id: int) -> str:
    """租户实时可用额度 Key（DEV_SPEC 7.2）。"""
    return f"quota:balance:{tenant_id}"


def quota_recharge_watermark_key(tenant_id: int) -> str:
    """租户余额初始化/对账时的最大充值流水 ID 水位 Key（DEV_SPEC 6.10.2）。"""
    return f"quota:recharge_watermark:{tenant_id}"


def quota_recharge_applied_key(ledger_id: int) -> str:
    """单笔充值流水已同步至 Redis 的幂等去重 Key（DEV_SPEC 6.10.2）。"""
    return f"quota:recharge_applied:{ledger_id}"


async def incr_balance_if_exists(
    redis: Redis,
    tenant_id: int,
    amount_micros: int,
    *,
    ledger_id: int = 0,
    applied_ttl_seconds: int = DEFAULT_RECHARGE_APPLIED_TTL_SECONDS,
) -> int | None:
    """若余额 Key 存在则按水位与去重规则原子 ``INCRBY`` 并返回最新余额；Key 不存在返回 ``None``。"""
    if isinstance(ledger_id, bool) or ledger_id < 0:
        raise ValueError("ledger_id must be a non-negative integer")
    registry = get_lua_registry(redis)
    if ledger_id > 0:
        keys = [
            quota_balance_key(tenant_id),
            quota_recharge_watermark_key(tenant_id),
            quota_recharge_applied_key(ledger_id),
        ]
        args = [amount_micros, ledger_id, applied_ttl_seconds]
    else:
        keys = [quota_balance_key(tenant_id)]
        args = [amount_micros]
    result = await registry.run(
        INCRBY_IF_EXISTS_SCRIPT,
        keys=keys,
        args=args,
    )
    return None if result is None else int(result)


async def sync_recharge_to_redis(
    redis: Redis | None,
    tenant_id: int,
    amount_micros: int,
    *,
    ledger_id: int = 0,
    applied_ttl_seconds: int = DEFAULT_RECHARGE_APPLIED_TTL_SECONDS,
) -> bool:
    """尽力而为的充值同步：任何 Redis 异常仅记录告警，绝不向上抛出（不影响 HTTP 结果）。

    返回 True 表示 Redis 余额 Key 存在且已完成同步（或已被水位/去重安全幂等吸收）；
    False 表示 Key 不存在被跳过或 Redis 异常。
    """
    if redis is None:
        logger.warning(
            "Redis client unavailable; skip quota balance sync after recharge: tenant_id=%s",
            tenant_id,
        )
        return False
    try:
        new_value = await incr_balance_if_exists(
            redis,
            tenant_id,
            amount_micros,
            ledger_id=ledger_id,
            applied_ttl_seconds=applied_ttl_seconds,
        )
    except Exception:
        logger.warning(
            "Redis quota balance sync failed after committed recharge "
            "(to be reconciled from MySQL): tenant_id=%s ledger_id=%s amount_micros=%s",
            tenant_id,
            ledger_id,
            amount_micros,
            exc_info=True,
        )
        return False
    return new_value is not None
