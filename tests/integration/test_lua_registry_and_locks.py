"""真实 Redis 7 集成测试：LuaScriptRegistry 自愈、safe_unlock 比对、50 并发抢锁与前缀清理。"""

import asyncio
import secrets
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis

from fluxgate.storage.redis import (
    LuaScriptRegistry,
    acquire_lock,
    close_redis,
    create_redis_client,
    get_lua_registry,
    release_lock,
)
from fluxgate.storage.redis.balance_sync import incr_balance_if_exists, quota_balance_key
from itest_support import REDIS_TEST_PREFIXES, clear_redis_test_keys

pytestmark = pytest.mark.integration


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client = create_redis_client()
    try:
        yield client
    finally:
        await close_redis(client)


async def test_preload_and_auto_recovery_after_script_flush(redis_client: Redis) -> None:
    """真实 Redis SCRIPT FLUSH 后，LuaScriptRegistry.run（含并发调用）自动 SCRIPT LOAD 恢复。"""
    registry: LuaScriptRegistry = get_lua_registry(redis_client)
    loaded = await registry.preload(["incrby_if_exists", "safe_unlock"])
    assert set(loaded) == {"incrby_if_exists.lua", "safe_unlock.lua"}

    shas = [loaded["incrby_if_exists.lua"], loaded["safe_unlock.lua"]]
    assert await redis_client.script_exists(*shas) == [True, True]

    key = quota_balance_key(700_001)
    await redis_client.set(key, 100)
    assert await incr_balance_if_exists(redis_client, 700_001, 20) == 120

    # 清空真实 Redis 服务端全部已缓存 Lua 脚本
    await redis_client.script_flush()
    assert await redis_client.script_exists(*shas) == [False, False]

    # 单次调用与 30 并发调用均应无感自愈（EVALSHA -> NOSCRIPT -> SCRIPT LOAD -> EVALSHA）
    assert await incr_balance_if_exists(redis_client, 700_001, 30) == 150

    await redis_client.script_flush()
    assert await redis_client.script_exists(loaded["incrby_if_exists.lua"]) == [False]
    results = await asyncio.gather(
        *(incr_balance_if_exists(redis_client, 700_001, 2) for _ in range(30))
    )
    assert sorted(r for r in results if r is not None) == [150 + 2 * i for i in range(1, 31)]
    assert await redis_client.get(key) == "210"
    assert await redis_client.script_exists(loaded["incrby_if_exists.lua"]) == [True]


async def test_safe_unlock_owner_check_and_expired_lock_safety(redis_client: Redis) -> None:
    """他人无法释放持锁者的锁；锁过期后被新持锁者获取时，旧持锁者的延迟释放绝不误删新锁。"""
    registry = get_lua_registry(redis_client)
    lock_key = "auth:lock:owner-safety-case"
    owner_a = f"owner-a-{secrets.token_hex(8)}"
    owner_b = f"owner-b-{secrets.token_hex(8)}"

    # 1) A 加锁成功，B 加锁失败且无法释放 A 的锁
    assert await acquire_lock(redis_client, lock_key, owner_a, ttl_ms=5000) is True
    assert await acquire_lock(redis_client, lock_key, owner_b, ttl_ms=5000) is False
    assert await release_lock(registry, lock_key, owner_b) is False
    assert await redis_client.get(lock_key) == owner_a

    # A 正常释放成功；重复释放返回 False
    assert await release_lock(registry, lock_key, owner_a) is True
    assert await redis_client.exists(lock_key) == 0
    assert await release_lock(registry, lock_key, owner_a) is False

    # 2) A 持短 TTL 锁超时后，B 抢占成功 -> 迟到的 A 调用 release_lock 不得误删 B 的锁
    assert await acquire_lock(redis_client, lock_key, owner_a, ttl_ms=80) is True
    await asyncio.sleep(0.14)
    assert await acquire_lock(redis_client, lock_key, owner_b, ttl_ms=5000) is True
    assert await redis_client.get(lock_key) == owner_b

    assert await release_lock(registry, lock_key, owner_a) is False
    assert await redis_client.get(lock_key) == owner_b
    assert await redis_client.pttl(lock_key) > 0

    assert await release_lock(registry, lock_key, owner_b) is True
    assert await redis_client.exists(lock_key) == 0


async def test_50_concurrent_coroutines_competing_for_same_lock_exactly_one_wins(
    redis_client: Redis,
) -> None:
    """50 个协程经 Barrier 对齐后同时争抢同一把锁：恰好 1 个成功，其余 49 个失败且无法释放该锁。"""
    registry = get_lua_registry(redis_client)
    lock_key = "auth:lock:contended-50"
    concurrency = 50
    barrier = asyncio.Barrier(concurrency)
    owners = [f"worker-{i}-{secrets.token_hex(4)}" for i in range(concurrency)]

    async def contend(idx: int) -> tuple[int, bool]:
        await barrier.wait()
        won = await acquire_lock(redis_client, lock_key, owners[idx], ttl_ms=10_000)
        return idx, won

    outcomes = await asyncio.gather(*(contend(i) for i in range(concurrency)))
    winners = [idx for idx, won in outcomes if won]
    losers = [idx for idx, won in outcomes if not won]

    assert len(winners) == 1, f"Expected exactly 1 lock winner, got {winners}"
    assert len(losers) == concurrency - 1

    winner_owner = owners[winners[0]]
    assert await redis_client.get(lock_key) == winner_owner

    # 任意失败者并发尝试释放均返回 False，锁纹丝不动
    loser_releases = await asyncio.gather(
        *(release_lock(registry, lock_key, owners[idx]) for idx in losers)
    )
    assert loser_releases == [False] * (concurrency - 1)
    assert await redis_client.get(lock_key) == winner_owner

    # 唯独真正获胜者可成功释放
    assert await release_lock(registry, lock_key, winner_owner) is True
    assert await redis_client.exists(lock_key) == 0


async def test_itest_support_clears_all_m3_prefixes_without_flushdb(redis_client: Redis) -> None:
    """验证 itest_support 覆盖 auth:/rl:/conc:/quota:/stream: 前缀，且不误删非测试前缀 Key。"""
    required_prefixes = {"auth:", "rl:", "conc:", "quota:", "stream:"}
    assert required_prefixes <= set(REDIS_TEST_PREFIXES)

    external_key = f"external_unrelated_sentinel:{secrets.token_hex(6)}"
    prefixed_keys = [
        "auth:apikey:h1",
        "auth:tenant:1",
        "auth:lock:h1",
        "auth:inval:h1",
        "rl:rpm:1",
        "rl:tpm:1",
        "conc:tenant:1",
        "quota:balance:1",
        "stream:billing_ledger_probe",
    ]
    try:
        await redis_client.set(external_key, "keep-me", ex=60)
        for key in prefixed_keys:
            await redis_client.set(key, "1", ex=60)

        await clear_redis_test_keys(redis_client)

        for key in prefixed_keys:
            assert await redis_client.exists(key) == 0, f"{key} should have been cleared"
        assert await redis_client.get(external_key) == "keep-me"
    finally:
        await redis_client.delete(external_key)
