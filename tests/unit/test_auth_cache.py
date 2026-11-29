"""M3 任务 A 单元测试：L1、Singleflight、L2 协议桩、锁轮询、墓碑、降级与鉴权事实判定。"""

import asyncio
import logging
import random
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi import FastAPI
from sqlalchemy.exc import OperationalError
from starlette.requests import Request

from fluxgate.api.admin.cache_invalidation import (
    best_effort_invalidate_api_key,
    best_effort_invalidate_tenant,
)
from fluxgate.config import Settings
from fluxgate.core.auth import key_authenticator as ka_module
from fluxgate.core.auth.auth_cache import (
    NULL_SENTINEL,
    AuthCache,
    KeyFact,
    Singleflight,
    TenantFact,
    compute_l2_ttl,
    decode_key_fact,
    decode_tenant_fact,
    encode_key_fact,
    encode_tenant_fact,
    tombstone_blocks_fill,
)
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.core.auth.key_hasher import generate_api_key, hash_api_key
from fluxgate.errors import AuthenticationError, PermissionDeniedError, ServiceUnavailableError
from fluxgate.storage.redis.lua_registry import get_lua_script_info

pytestmark = pytest.mark.unit

KEY = KeyFact(key_id=1, tenant_id=2, rpm_limit=3, tpm_limit=4, expires_at=None, is_active=True)
TENANT = TenantFact(status="active", concurrency_limit=5)


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make_cache(clock: FakeClock | None = None, redis: Any = None, **overrides: Any) -> AuthCache:
    settings = Settings(_env_file=None, **overrides)
    return AuthCache(settings, redis, timer=clock or FakeClock())


# ----------------------------------------------------------------------- Singleflight


async def test_singleflight_200_concurrent_callers_run_one_factory() -> None:
    flight: Singleflight[int] = Singleflight()
    calls = 0
    gate = asyncio.Event()

    async def factory() -> int:
        nonlocal calls
        calls += 1
        await gate.wait()
        return 42

    tasks = [asyncio.create_task(flight.do("k", factory)) for _ in range(200)]
    await asyncio.sleep(0.01)
    gate.set()
    assert await asyncio.gather(*tasks) == [42] * 200
    assert calls == 1
    assert flight.joined == 199
    assert flight.inflight() == 0


async def test_singleflight_propagates_exception_to_every_waiter() -> None:
    flight: Singleflight[int] = Singleflight()
    calls = 0

    async def factory() -> int:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        raise RuntimeError("origin down")

    results = await asyncio.gather(
        *(flight.do("k", factory) for _ in range(20)), return_exceptions=True
    )
    assert calls == 1
    assert all(isinstance(r, RuntimeError) and str(r) == "origin down" for r in results)
    # 失败的飞行已清理：下一次调用重新回源
    with pytest.raises(RuntimeError):
        await flight.do("k", factory)
    assert calls == 2


async def test_singleflight_cancelled_origin_does_not_hang_or_poison_waiters() -> None:
    flight: Singleflight[int] = Singleflight()
    started = asyncio.Event()
    calls = 0

    async def factory() -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await asyncio.sleep(3600)  # 第一轮回源永远不会自己结束
        return 7

    waiters = [asyncio.create_task(flight.do("k", factory)) for _ in range(5)]
    await started.wait()
    flight._flights["k"].cancel()  # 外部取消回源协程（如停机）
    results = await asyncio.wait_for(asyncio.gather(*waiters, return_exceptions=True), timeout=2)
    assert results == [7] * 5  # 既不挂起，也不是 CancelledError
    assert calls == 2  # 只重新发起了一轮（合并后）


async def test_cancelling_one_waiter_neither_cancels_origin_nor_other_waiters() -> None:
    flight: Singleflight[int] = Singleflight()
    gate = asyncio.Event()
    calls = 0

    async def factory() -> int:
        nonlocal calls
        calls += 1
        await gate.wait()
        return 1

    first = asyncio.create_task(flight.do("k", factory))
    second = asyncio.create_task(flight.do("k", factory))
    await asyncio.sleep(0.01)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    gate.set()
    assert await second == 1
    assert calls == 1


async def test_cancelling_all_waiters_when_origin_fails_leaves_no_unretrieved_exception() -> None:
    loop = asyncio.get_running_loop()
    unhandled: list[dict[str, Any]] = []
    prev_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, ctx: unhandled.append(ctx))
    try:
        flight: Singleflight[int] = Singleflight()
        gate = asyncio.Event()

        async def failing() -> int:
            await gate.wait()
            raise ValueError("late db failure")

        w1 = asyncio.create_task(flight.do("k", failing))
        w2 = asyncio.create_task(flight.do("k", failing))
        await asyncio.sleep(0.01)
        w1.cancel()
        w2.cancel()
        await asyncio.gather(w1, w2, return_exceptions=True)
        gate.set()
        await asyncio.sleep(0.02)
        assert flight.inflight() == 0
        assert unhandled == []
    finally:
        loop.set_exception_handler(prev_handler)


async def test_singleflight_distinct_keys_do_not_merge() -> None:
    flight: Singleflight[str] = Singleflight()

    async def make(name: str) -> str:
        await asyncio.sleep(0.005)
        return name

    results = await asyncio.gather(
        flight.do("a", lambda: make("a")), flight.do("b", lambda: make("b"))
    )
    assert list(results) == ["a", "b"]


# ----------------------------------------------------------------------- L1 TTL / 容量


async def test_l1_serves_hits_without_reloading_until_ttl_expires() -> None:
    clock = FakeClock()
    cache = make_cache(clock, auth_l1_ttl_seconds=5)
    loads = 0

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        nonlocal loads
        loads += 1
        return KEY, TENANT

    for _ in range(3):
        assert await cache.get_key_fact("h" * 64, loader) == KEY
    assert loads == 1
    assert cache.stats.l1_hit == 2
    assert cache.stats.mysql_lookup == 1
    clock.now += 4.9
    await cache.get_key_fact("h" * 64, loader)
    assert loads == 1  # TTL 从写入时起算，未过期
    clock.now += 0.2
    await cache.get_key_fact("h" * 64, loader)
    assert loads == 2  # 过期后回源


async def test_l1_capacity_is_bounded_for_both_spaces_and_negative_results_are_cached() -> None:
    cache = make_cache(auth_l1_max_entries=3)
    loads: list[str] = []

    def loader_for(name: str) -> Any:
        async def loader() -> tuple[KeyFact | None, TenantFact | None]:
            loads.append(name)
            return None, None  # 不存在

        return loader

    for i in range(10):
        assert await cache.get_key_fact(f"k{i}", loader_for(f"k{i}")) is None
    assert len(cache._keys.l1) <= 3
    loads.clear()
    assert await cache.get_key_fact("k9", loader_for("k9")) is None  # 最近的仍在 L1（哨兵也缓存）
    assert loads == []
    assert cache.stats.null_hit == 1

    async def t_loader() -> TenantFact | None:
        return TENANT

    for tid in range(1, 10):
        assert await cache.get_tenant_fact(tid, t_loader) == TENANT
    assert len(cache._tenants.l1) <= 3


async def test_cold_load_fills_tenant_cache_including_missing_tenant_sentinel() -> None:
    cache = make_cache()
    tenant_loads = 0

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    async def tenant_loader() -> TenantFact | None:
        nonlocal tenant_loads
        tenant_loads += 1
        return TENANT

    assert await cache.get_key_fact("h", loader) == KEY
    assert await cache.get_tenant_fact(KEY.tenant_id, tenant_loader) == TENANT
    assert tenant_loads == 0
    assert cache.stats.mysql_lookup == 1
    assert cache.stats.tenant_l1_hit == 1

    # 孤儿 Key（tenant 行不存在）：JOIN 已得知 tenant_fact=None，不应触发第二次租户查询
    orphan_key = KeyFact(
        key_id=9, tenant_id=999, rpm_limit=1, tpm_limit=1, expires_at=None, is_active=True
    )

    async def orphan_loader() -> tuple[KeyFact | None, TenantFact | None]:
        return orphan_key, None

    assert await cache.get_key_fact("orphan", orphan_loader) == orphan_key
    assert await cache.get_tenant_fact(999, tenant_loader) is None
    assert tenant_loads == 0
    assert cache.stats.tenant_null_hit == 1


async def test_200_concurrent_cold_requests_hit_the_loader_once() -> None:
    cache = make_cache()
    loads = 0

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        nonlocal loads
        loads += 1
        await asyncio.sleep(0.05)
        return KEY, TENANT

    results = await asyncio.gather(*(cache.get_key_fact("h", loader) for _ in range(200)))
    assert results == [KEY] * 200
    assert loads == 1
    assert cache.stats.singleflight_joined == 199


async def test_loader_failure_reaches_all_waiters_and_is_not_cached() -> None:
    cache = make_cache()
    loads = 0

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        nonlocal loads
        loads += 1
        await asyncio.sleep(0.01)
        raise RuntimeError("mysql down")

    results = await asyncio.gather(
        *(cache.get_key_fact("h", loader) for _ in range(10)), return_exceptions=True
    )
    assert all(isinstance(r, RuntimeError) for r in results)
    assert loads == 1
    assert len(cache._keys.l1) == 0


# ----------------------------------------------------------------------- 失效钩子


async def test_invalidate_hooks_drop_l1_entries_and_clear_drops_everything() -> None:
    cache = make_cache()

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    await cache.get_key_fact("h" * 64, loader)
    assert "h" * 64 in cache._keys.l1 and "2" in cache._tenants.l1
    cache.invalidate_key_l1("h" * 64)
    assert "h" * 64 not in cache._keys.l1 and "2" in cache._tenants.l1
    cache.invalidate_tenant_l1(2)
    assert "2" not in cache._tenants.l1
    await cache.get_key_fact("h" * 64, loader)
    cache.clear_l1()
    assert len(cache._keys.l1) == 0 and len(cache._tenants.l1) == 0
    assert cache.stats.l1_cleared == 1


async def test_in_flight_load_does_not_write_l1_after_invalidation_or_clear() -> None:
    cache = make_cache()
    gate = asyncio.Event()
    entered = asyncio.Event()

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        entered.set()
        await gate.wait()
        return KEY, TENANT  # 读到的是“旧行”

    task = asyncio.create_task(cache.get_key_fact("h" * 64, loader))
    await entered.wait()
    cache.invalidate_key_l1("h" * 64)  # 回源期间收到该 Key 的失效广播
    gate.set()
    assert await task == KEY  # 发起得更早的请求拿到旧结果可以接受……
    assert "h" * 64 not in cache._keys.l1  # ……但不能毒化 L1
    assert cache.stats.l1_put_skipped_by_invalidation >= 1

    gate.clear()
    entered.clear()
    task = asyncio.create_task(cache.get_key_fact("h" * 64, loader))
    await entered.wait()
    cache.clear_l1()  # 重连清空 L1
    gate.set()
    await task
    assert len(cache._keys.l1) == 0


# ----------------------------------------------------------------------- 纯函数


def test_l2_ttl_jitter_range_and_spread() -> None:
    rng = random.Random(1234)
    ttls = [compute_l2_ttl(1800, 300, rng) for _ in range(500)]
    assert min(ttls) >= 1800 and max(ttls) <= 2100
    assert len(set(ttls)) > 50  # 真正散开，而不是常数
    assert compute_l2_ttl(1800, 0) == 1800


@pytest.mark.parametrize(
    ("tombstone", "t0", "blocked"),
    [
        (None, 1000, False),  # 没有墓碑：允许写
        (999, 1000, False),  # 墓碑早于 t0：回源发生在失效之后，允许
        (1000, 1000, True),  # 同毫秒：无法区分先后，保守拒绝
        (1001, 1000, True),  # 墓碑晚于 t0：回源可能读到旧行，拒绝
    ],
)
def test_tombstone_blocks_fill_rule(tombstone: int | None, t0: int, blocked: bool) -> None:
    assert tombstone_blocks_fill(tombstone, t0) is blocked


def test_fact_round_trip_and_strict_decoding() -> None:
    assert decode_key_fact(encode_key_fact(KEY)) == KEY
    expiring = KeyFact(1, 2, 3, 4, 1234.5, False)
    assert decode_key_fact(encode_key_fact(expiring)) == expiring
    assert decode_tenant_fact(encode_tenant_fact(TENANT)) == TENANT
    for bad in (
        "not json",
        "[]",
        '{"key_id":true}',
        '{"status":1,"concurrency_limit":1}',
        '{"key_id":1,"tenant_id":2,"rpm_limit":3,"tpm_limit":4,"expires_at":NaN,"is_active":true}',
        '{"key_id":1,"tenant_id":2,"rpm_limit":3,"tpm_limit":4,"expires_at":Infinity,"is_active":true}',
    ):
        with pytest.raises((ValueError, KeyError)):
            decode_key_fact(bad)
    with pytest.raises(ValueError):
        decode_key_fact(
            '{"key_id":1,"tenant_id":2,"rpm_limit":3,"tpm_limit":4,"expires_at":null,'
            '"is_active":"yes"}'
        )


# ----------------------------------------------------------------------- L2 协议桩编排单测


class _StubRedis:
    """不依赖外部 Redis 的最小异步协议桩，验证 AuthCache 的 L2/锁/TIME/墓碑/降级控制流。"""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.ttls: dict[str, int] = {}
        self.now_ms = 50_000
        self.events: list[str] = []
        self.fail_ops: set[str] = set()
        self.published: list[tuple[str, str]] = []
        self._fill_sha = get_lua_script_info("auth_cache_fill.lua").sha1
        self._unlock_sha = get_lua_script_info("safe_unlock.lua").sha1
        self._inval_sha = get_lua_script_info("auth_invalidate.lua").sha1

    async def time(self) -> tuple[int, int]:
        self.events.append("redis.time")
        if "time" in self.fail_ops:
            raise ConnectionError("time failed")
        return self.now_ms // 1000, (self.now_ms % 1000) * 1000

    async def get(self, key: str) -> str | None:
        self.events.append(f"redis.get:{key}")
        if "get" in self.fail_ops:
            raise ConnectionError("get failed")
        return self.kv.get(key)

    async def set(
        self, key: str, value: str, *, px: int | None = None, nx: bool = False
    ) -> bool | None:
        self.events.append(f"redis.set:{key}")
        if "lock" in self.fail_ops:
            raise ConnectionError("lock failed")
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        if px is not None:
            self.ttls[key] = px // 1000
        return True

    async def script_load(self, _script: str) -> str:
        return "loaded"

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        keys = [str(x) for x in keys_and_args[:numkeys]]
        args = list(keys_and_args[numkeys:])
        if sha == self._fill_sha:
            self.events.append(f"lua.fill:{keys[0]}")
            if "fill" in self.fail_ops:
                raise ConnectionError("fill failed")
            ck, tk = keys
            val, ttl, t0 = str(args[0]), int(args[1]), int(args[2])
            tomb_raw = self.kv.get(tk)
            if tomb_raw is not None:
                try:
                    tomb_ms = int(tomb_raw)
                except ValueError:
                    return 0
                if tomb_ms >= t0:
                    return 0
            self.kv[ck] = val
            self.ttls[ck] = ttl
            return 1
        if sha == self._unlock_sha:
            self.events.append(f"lua.unlock:{keys[0]}")
            if "unlock" in self.fail_ops:
                raise ConnectionError("unlock failed")
            if self.kv.get(keys[0]) == str(args[0]):
                del self.kv[keys[0]]
                return 1
            return 0
        if sha == self._inval_sha:
            if "inval" in self.fail_ops:
                raise ConnectionError("inval failed")
            ck, tk = keys
            chan, payload, ttl = str(args[0]), str(args[1]), int(args[2])
            self.kv.pop(ck, None)
            self.kv[tk] = str(self.now_ms)
            self.ttls[tk] = ttl
            self.published.append((chan, payload))
            return 1
        raise AssertionError(f"unexpected sha {sha}")


async def test_t0_is_taken_from_redis_time_strictly_before_mysql_loader() -> None:
    stub = _StubRedis()
    cache = make_cache(redis=stub)

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        stub.events.append("mysql.load")
        return KEY, TENANT

    assert await cache.get_key_fact("h" * 64, loader) == KEY
    assert stub.events.index("redis.time") < stub.events.index("mysql.load")
    assert cache.stats.fill_ok == 2  # KeyFact + TenantFact


async def test_tombstone_rejection_skips_l1_write_so_next_call_reloads_fresh() -> None:
    stub = _StubRedis()
    cache = make_cache(redis=stub)
    h = "b" * 64
    calls = 0

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        nonlocal calls
        calls += 1
        if calls == 1:
            # 读完旧行之后、回填之前，管理端写入了同毫秒/更新的墓碑
            stub.kv[f"auth:inval:{h}"] = str(stub.now_ms)
            return KEY, TENANT
        stub.now_ms += 5
        return KeyFact(1, 2, 999, 4, None, True), TENANT

    first = await cache.get_key_fact(h, loader)
    assert first == KEY
    assert cache.stats.fill_rejected_by_tombstone == 1
    assert h not in cache._keys.l1  # 被墓碑拒绝，连 L1 也不写
    second = await cache.get_key_fact(h, loader)
    assert second is not None and second.rpm_limit == 999
    assert calls == 2


async def test_corrupt_l2_entry_is_treated_as_miss_and_overwritten() -> None:
    stub = _StubRedis()
    h = "c" * 64
    stub.kv[f"auth:apikey:{h}"] = "{broken-json"
    cache = make_cache(redis=stub)

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    assert await cache.get_key_fact(h, loader) == KEY
    assert cache.stats.l2_corrupt == 2  # 初检 + 持锁后双检各识别一次坏数据，随后回源覆盖
    assert decode_key_fact(stub.kv[f"auth:apikey:{h}"]) == KEY
    cache.clear_l1()
    assert await cache.get_key_fact(h, loader) == KEY
    assert cache.stats.l2_corrupt == 2  # 已被合法 JSON 覆盖，后续 L2 命中不再报错


async def test_lock_contention_polls_l2_and_falls_back_after_timeout() -> None:
    stub = _StubRedis()
    h1, h2 = "d" * 64, "e" * 64
    stub.kv[f"auth:lock:{h1}"] = "peer-owner"
    stub.kv[f"auth:lock:{h2}"] = "dead-owner"
    cache = AuthCache(
        Settings(_env_file=None),
        stub,
        poll_interval=0.005,
        lock_wait_seconds=0.04,
    )

    async def never_called() -> tuple[KeyFact | None, TenantFact | None]:
        raise AssertionError("should hit L2 from peer fill")

    async def fill_from_peer() -> None:
        await asyncio.sleep(0.012)
        stub.kv[f"auth:apikey:{h1}"] = NULL_SENTINEL

    res, _ = await asyncio.gather(cache.get_key_fact(h1, never_called), fill_from_peer())
    assert res is None
    assert cache.stats.lock_wait_hit == 1
    assert cache.stats.null_hit == 1

    # 对手崩溃未回填：等待超限后退回直查 MySQL，绝不死等，且不误删别人的锁
    async def fallback_loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    assert await cache.get_key_fact(h2, fallback_loader) == KEY
    assert cache.stats.lock_wait_fallback == 1
    assert stub.kv[f"auth:lock:{h2}"] == "dead-owner"


async def test_redis_degradation_rate_limits_warnings_and_skips_unlock_when_down(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = FakeClock()
    stub = _StubRedis()
    stub.fail_ops = {"time"}  # 加锁成功，随后取 TIME 时 Redis 故障
    cache = AuthCache(
        Settings(_env_file=None),
        stub,
        timer=clock,
        redis_retry_backoff_seconds=1.0,
    )
    caplog.set_level(logging.WARNING)

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    assert await cache.get_key_fact("f" * 64, loader) == KEY
    assert cache.stats.redis_degraded == 1
    # 处于退避期：finally 里的 _unlock 直接跳过，避免二次超时阻塞
    assert not any(ev.startswith("lua.unlock:") for ev in stub.events)
    warnings_t0 = [r for r in caplog.records if "degrading to L1 + MySQL" in r.getMessage()]
    assert len(warnings_t0) == 1

    # 30s 限频窗口内再次触发降级，不重复刷告警日志
    clock.now += 2.0
    assert await cache.get_key_fact("1" * 64, loader) == KEY
    warnings_t2 = [r for r in caplog.records if "degrading to L1 + MySQL" in r.getMessage()]
    assert len(warnings_t2) == 1

    # 超过 30s 后再次允许告警
    clock.now += 30.0
    assert await cache.get_key_fact("2" * 64, loader) == KEY
    warnings_t32 = [r for r in caplog.records if "degrading to L1 + MySQL" in r.getMessage()]
    assert len(warnings_t32) == 2


# ------------------------------------------------------------ KeyAuthenticator + 缓存事实语义


class _StubAuthenticator(KeyAuthenticator):
    def __init__(
        self,
        cache: AuthCache | None,
        rows: dict[str, tuple[KeyFact | None, TenantFact | None]],
    ) -> None:
        super().__init__(session_factory=object(), cache=cache)  # type: ignore[arg-type]
        self.rows = rows
        self.db_calls = 0
        self.db_down = False

    async def _query_key(self, key_hash: str) -> tuple[KeyFact | None, TenantFact | None]:
        self.db_calls += 1
        if self.db_down:
            raise ServiceUnavailableError("Authentication backend is unavailable")
        return self.rows.get(key_hash, (None, None))

    async def _query_tenant(self, tenant_id: int) -> TenantFact | None:
        self.db_calls += 1
        if self.db_down:
            raise ServiceUnavailableError("Authentication backend is unavailable")
        for kf, tf in self.rows.values():
            if kf is not None and kf.tenant_id == tenant_id:
                return tf
        return None


async def test_authenticator_caches_facts_not_decisions_for_expires_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw, _, kh = generate_api_key()
    base_dt = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    exp_epoch = (base_dt + timedelta(seconds=2)).timestamp()
    cache = make_cache(auth_l1_ttl_seconds=60)
    auth = _StubAuthenticator(
        cache,
        {kh: (KeyFact(10, 20, 60, 1000, exp_epoch, True), TenantFact("active", 8))},
    )

    class _FakeDatetime:
        current = base_dt

        @classmethod
        def now(cls, _tz: Any = None) -> datetime:
            return cls.current

    monkeypatch.setattr(ka_module, "datetime", _FakeDatetime)

    # t=0：未过期，写入 L1
    ctx = await auth.authenticate(raw)
    assert (ctx.tenant_id, ctx.api_key_id, ctx.concurrency_limit) == (20, 10, 8)
    assert auth.db_calls == 1

    # t=2.1s：仍在 L1 期内（0 次 DB 查询），但当前时间已过 expires_at -> 401 api_key_expired
    _FakeDatetime.current = base_dt + timedelta(seconds=2, milliseconds=100)
    with pytest.raises(AuthenticationError) as exc_info:
        await auth.authenticate(raw)
    assert exc_info.value.code == "api_key_expired"
    assert auth.db_calls == 1
    assert cache.stats.l1_hit == 1


async def test_mysql_unavailable_raises_503_when_cold_but_serves_from_cache_when_warm() -> None:
    warm_raw, _, warm_h = generate_api_key()
    cold_raw, _, _ = generate_api_key()
    stub = _StubRedis()
    cache = make_cache(redis=stub)
    auth = _StubAuthenticator(
        cache,
        {warm_h: (KeyFact(1, 2, 60, 1000, None, True), TenantFact("active", 5))},
    )
    await auth.authenticate(warm_raw)
    cache.clear_l1()  # 只留 L2

    auth.db_down = True
    # 已缓存的 Key 走 L2 正常鉴权
    ctx = await auth.authenticate(warm_raw)
    assert ctx.api_key_id == 1
    # 未缓存的 Key 遇 MySQL 故障返回 503，且不写 __NULL__
    with pytest.raises(ServiceUnavailableError):
        await auth.authenticate(cold_raw)
    assert f"auth:apikey:{hash_api_key(cold_raw)}" not in stub.kv


async def test_authenticator_maps_sqlalchemy_error_to_503_without_leaking_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    raw, _, _ = generate_api_key()

    class _BrokenSession:
        async def __aenter__(self) -> Any:
            raise OperationalError("SELECT 1", {}, Exception("conn refused"))

        async def __aexit__(self, *_args: Any) -> None:
            return None

    auth = KeyAuthenticator(session_factory=lambda: _BrokenSession())  # type: ignore[arg-type]
    caplog.set_level(logging.ERROR)
    with pytest.raises(ServiceUnavailableError):
        await auth.authenticate(raw)
    assert raw not in caplog.text and hash_api_key(raw) not in caplog.text


async def test_error_semantics_match_between_cached_and_uncached_authenticator() -> None:
    unknown_raw, _, _ = generate_api_key()
    revoked_raw, _, revoked_h = generate_api_key()
    suspended_raw, _, suspended_h = generate_api_key()
    rows: dict[str, tuple[KeyFact | None, TenantFact | None]] = {
        revoked_h: (KeyFact(2, 1, 60, 1000, None, False), TenantFact("active", 5)),
        suspended_h: (KeyFact(3, 9, 60, 1000, None, True), TenantFact("suspended", 5)),
    }
    direct = _StubAuthenticator(None, rows)
    cached = _StubAuthenticator(make_cache(redis=_StubRedis()), rows)

    for raw, expected_cls, expected_code in (
        ("not-fg-key", AuthenticationError, "invalid_api_key"),
        (unknown_raw, AuthenticationError, "invalid_api_key"),
        (revoked_raw, AuthenticationError, "invalid_api_key"),
        (suspended_raw, PermissionDeniedError, "tenant_suspended"),
    ):
        with pytest.raises(expected_cls) as e_direct:
            await direct.authenticate(raw)
        for _ in range(2):  # 第 1 次冷查，第 2 次命中 L1
            with pytest.raises(expected_cls) as e_cached:
                await cached.authenticate(raw)
            assert e_cached.value.status_code == e_direct.value.status_code
            assert e_cached.value.to_payload() == e_direct.value.to_payload()
            assert e_cached.value.code == expected_code


# ------------------------------------------------------------ 管理端 cache_invalidation 单测


async def test_best_effort_invalidation_clears_local_l1_and_warns_safely_on_redis_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    raw, _, kh = generate_api_key()
    stub = _StubRedis()
    stub.fail_ops = {"inval"}
    app = FastAPI()
    cache = make_cache()

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    await cache.get_key_fact(kh, loader)
    app.state.auth_cache = cache
    app.state.redis = stub
    req = Request({"type": "http", "app": app, "headers": [], "state": {}})

    caplog.set_level(logging.WARNING)
    await best_effort_invalidate_api_key(req, api_key_id=1, key_hash=kh)
    await best_effort_invalidate_tenant(req, tenant_id=2)

    # 即使 Redis 故障，本实例 L1 也已同步淘汰（保障本实例 read-your-own-writes）
    assert kh not in cache._keys.l1
    assert "2" not in cache._tenants.l1
    assert caplog.text.count("cache invalidation failed") == 2
    assert raw not in caplog.text and kh not in caplog.text


# ------------------------------------ M3 收尾：半开单协程探测门闩、注入时钟锁超时与管理端细节


async def test_auth_cache_half_open_probe_latch_allows_only_one_probe_on_backoff_expiry() -> None:
    clock = FakeClock()
    probe_entered = asyncio.Event()
    probe_gate = asyncio.Event()
    probe_should_succeed = False

    class _ProbeRedis(_StubRedis):
        def __init__(self) -> None:
            super().__init__()
            self.get_calls = 0

        async def get(self, key: str) -> str | None:
            self.get_calls += 1
            if self.get_calls == 1:
                raise ConnectionError("initial outage")
            if not probe_should_succeed:
                probe_entered.set()
                await probe_gate.wait()
                raise TimeoutError("blackhole timeout")
            probe_entered.set()
            await probe_gate.wait()
            return self.kv.get(key)

    stub = _ProbeRedis()
    cache = AuthCache(
        Settings(_env_file=None),
        stub,
        timer=clock,
        redis_retry_backoff_seconds=1.0,
    )

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    # 1. 首次触发降级退避
    assert await cache.get_key_fact("init" * 16, loader) == KEY
    assert stub.get_calls == 1
    assert cache.stats.redis_degraded == 1

    # 2. 退避到期瞬间：25 个不同冷 Key 并发进入，仅放行 1 个协程探测 Redis，其余 24 个零等待直查回源
    clock.now += 1.1
    tasks = [asyncio.create_task(cache.get_key_fact(f"{i:064x}", loader)) for i in range(1, 26)]
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    await asyncio.sleep(0.01)
    done_fast = [t for t in tasks if t.done()]
    assert len(done_fast) == 24
    assert all(t.result() == KEY for t in done_fast)
    assert stub.get_calls == 2  # 仅增加 1 次探测 get

    # 探测失败 -> 续期退避
    probe_gate.set()
    assert await asyncio.gather(*tasks) == [KEY] * 25
    assert cache.stats.redis_degraded == 2

    # 3. 下一轮退避到期探测成功 -> 恢复 L2 读写
    probe_entered.clear()
    probe_gate.clear()
    probe_should_succeed = True
    clock.now += 1.1
    recover_key = "a" * 64
    recover_task = asyncio.create_task(cache.get_key_fact(recover_key, loader))
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    # 探测在途时并发冷 Key 仍快速降级
    assert await cache.get_key_fact("b" * 64, loader) == KEY
    assert stub.get_calls == 3
    probe_gate.set()
    assert await recover_task == KEY
    assert f"auth:apikey:{recover_key}" in stub.kv


async def test_lock_wait_deadline_uses_injected_timer() -> None:
    clock = FakeClock()
    stub = _StubRedis()
    h = "9" * 64
    stub.kv[f"auth:lock:{h}"] = "stuck-holder"

    orig_get = stub.get

    async def advancing_get(key: str) -> str | None:
        # 第 1 次为初检 L2 miss；后续每次轮询推进虚拟时钟 0.4s，无需真实等待 1.0s
        if stub.events.count(f"redis.get:{key}") >= 1:
            clock.now += 0.4
        return await orig_get(key)

    stub.get = advancing_get  # type: ignore[method-assign]
    cache = AuthCache(
        Settings(_env_file=None),
        stub,
        timer=clock,
        poll_interval=0.001,
        lock_wait_seconds=1.0,
    )

    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    assert await asyncio.wait_for(cache.get_key_fact(h, loader), timeout=0.3) == KEY
    assert cache.stats.lock_wait_fallback == 1


async def test_revoke_already_inactive_key_skips_redis_broadcast_and_recharge_uses_override() -> (
    None
):
    from datetime import UTC, datetime

    from starlette.responses import Response

    from fluxgate.api.admin.api_keys import revoke_api_key
    from fluxgate.api.admin.schemas.tenants import RechargeRequest
    from fluxgate.api.admin.tenants import recharge_tenant
    from fluxgate.api.deps import get_redis
    from fluxgate.storage.mysql.models import ApiKey
    from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository, RechargeResult

    kh = "7" * 64
    stub = _StubRedis()
    app = FastAPI()
    cache = make_cache(redis=stub)
    cache._keys.l1[kh] = KeyFact(5, 2, 60, 1000, None, False)
    stub.kv[f"auth:apikey:{kh}"] = encode_key_fact(KeyFact(5, 2, 60, 1000, None, False))
    app.state.auth_cache = cache
    app.state.redis = stub
    req = Request({"type": "http", "app": app, "headers": [], "state": {}})

    inactive_row = ApiKey(
        id=5,
        tenant_id=2,
        name="revoked",
        key_prefix="fg-12345",
        key_hash=kh,
        rpm_limit=60,
        tpm_limit=1000,
        expires_at=None,
        is_active=False,
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )

    class _FakeKeySession:
        def __init__(self) -> None:
            self.committed = False

        async def get(self, _model: Any, _ident: Any) -> ApiKey:
            return inactive_row

        async def flush(self) -> None:
            raise AssertionError("inactive key should not flush")

        async def commit(self) -> None:
            self.committed = True

    key_session = _FakeKeySession()
    res = await revoke_api_key(5, req, key_session)  # type: ignore[arg-type]
    assert res.is_active is False and key_session.committed
    assert kh not in cache._keys.l1  # 本地 L1 已淘汰
    assert stub.published == []  # 跳过冗余的 Redis 墓碑广播
    assert f"auth:apikey:{kh}" in stub.kv  # 保留 L2 中拦截废 Key 的负向事实缓存

    # 验证 recharge_tenant 通过 resolve_redis_client 兼容 dependency_overrides[get_redis] 协议桩
    incr_calls: list[tuple[tuple[Any, ...], tuple[Any, ...]]] = []

    class _RechargeStub:
        async def evalsha(self, _sha: str, numkeys: int, *keys_and_args: Any) -> int:
            incr_calls.append((keys_and_args[:numkeys], keys_and_args[numkeys:]))
            return 1500

        async def script_load(self, _script: str) -> str:
            return "0" * 40

    app.state.redis = None
    app.dependency_overrides[get_redis] = lambda: _RechargeStub()

    async def fake_recharge(
        self: LedgerRepository, *, tenant_id: int, amount_micros: int, idempotency_key: str
    ) -> RechargeResult:
        return RechargeResult(
            ledger_id=1,
            tenant_id=tenant_id,
            request_id=f"recharge:{tenant_id}:{idempotency_key}",
            amount_micros=amount_micros,
            balance_after_micros=1500,
            created_at=datetime.now(UTC),
            replayed=False,
        )

    orig_recharge = LedgerRepository.recharge
    LedgerRepository.recharge = fake_recharge  # type: ignore[method-assign]
    try:
        out = await recharge_tenant(
            2,
            RechargeRequest(amount_micros=500),
            "idem-1",
            object(),  # type: ignore[arg-type]
            req,
            Response(),
        )
        assert out.balance_after_micros == 1500
        assert incr_calls == [
            (
                ("quota:balance:2", "quota:recharge_watermark:2", "quota:recharge_applied:1"),
                (500, 1, 600),
            )
        ]
    finally:
        LedgerRepository.recharge = orig_recharge  # type: ignore[method-assign]
