"""M3 任务 A 集成测试（真实 MySQL 8 + Redis 7）：多级缓存鉴权的穿透/击穿/雪崩/一致性/降级。

多实例 = 同进程内多份 ``create_app()``（各自 lifespan：独立 MySQL 池、Redis 池、AuthCache、
监听任务），共享同一套 MySQL/Redis；“实例间”的缓存只能经 Redis（L2/锁/墓碑/Pub/Sub）通信。
"""

import asyncio
import secrets
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy.ext.asyncio import create_async_engine

from auth_cache_support import (
    Instance,
    capture_logs,
    count_sql,
    eventually,
    provision,
    run_instances,
)
from dataplane_support import seed_api_key, seed_tenant
from fluxgate.config import get_settings
from fluxgate.core.auth.auth_cache import (
    CACHE_INVALIDATE_CHANNEL,
    NULL_SENTINEL,
    AuthCache,
    KeyFact,
    encode_key_fact,
    invalidate_api_key,
    invalidate_tenant,
)
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.core.auth.key_hasher import hash_api_key
from fluxgate.errors import AuthenticationError, PermissionDeniedError, ServiceUnavailableError
from fluxgate.storage.mysql.session import create_sessionmaker
from fluxgate.storage.redis.lua_registry import get_lua_registry

pytestmark = pytest.mark.integration


def _akey(raw: str) -> str:
    return f"auth:apikey:{hash_api_key(raw)}"


def _random_key() -> str:
    return "fg-" + secrets.token_urlsafe(32)


async def _redis_now_ms(redis: Redis) -> int:
    seconds, micros = await redis.time()
    return int(seconds) * 1000 + int(micros) // 1000


# ============================================================================ Lua 脚本


async def test_auth_cache_fill_lua_enforces_tombstone_rule() -> None:
    redis = Redis.from_url(get_settings().redis_url, decode_responses=True)
    registry = get_lua_registry(redis)
    ck, tk = "auth:apikey:lua-case", "auth:inval:lua-case"
    try:
        await redis.delete(ck, tk)
        assert await registry.run("auth_cache_fill", [ck, tk], ["v1", 30, 1000]) == 1  # 无墓碑
        assert 0 < await redis.ttl(ck) <= 30
        for tombstone, t0, expected in [
            ("999", 1000, 1),  # 墓碑早于 t0：允许
            ("1000", 1000, 0),  # 同毫秒：保守拒绝
            ("1001", 1000, 0),  # 墓碑晚于 t0：拒绝
            ("garbage", 1000, 0),  # 畸形墓碑：fail-safe 拒绝
        ]:
            await redis.delete(ck)
            await redis.set(tk, tombstone)
            result = await registry.run("auth_cache_fill", [ck, tk], ["v2", 30, t0])
            assert result == expected, (tombstone, t0)
            assert (await redis.get(ck) == "v2") is bool(expected)

        with pytest.raises(ResponseError):
            await registry.run("auth_cache_fill", [ck, tk], ["v2", 0, 1000])
        with pytest.raises(ResponseError):
            await registry.run("auth_cache_fill", [ck, tk], ["v2", 30, "not-a-number"])
    finally:
        await redis.delete(ck, tk)
        await redis.aclose()


async def test_auth_invalidate_lua_is_one_call_del_tombstone_publish() -> None:
    redis = Redis.from_url(get_settings().redis_url, decode_responses=True)
    sub = Redis.from_url(get_settings().redis_url, decode_responses=True)
    pubsub = sub.pubsub()
    ck, tk = "auth:apikey:lua-inval", "auth:inval:lua-inval"
    try:
        await pubsub.subscribe("test:chan")
        ack = await pubsub.get_message(timeout=2.0)
        assert ack is not None and ack["type"] == "subscribe"
        await redis.set(ck, "old", ex=100)
        before = await _redis_now_ms(redis)
        receivers = await get_lua_registry(redis).run(
            "auth_invalidate", [ck, tk], ["test:chan", '{"x":1}', 45]
        )
        after = await _redis_now_ms(redis)
        assert receivers == 1
        assert await redis.exists(ck) == 0
        tomb_str = await redis.get(tk)
        assert tomb_str is not None and tomb_str.isdigit()
        assert before <= int(tomb_str) <= after  # 墓碑值 = Redis TIME 毫秒
        assert 0 < await redis.ttl(tk) <= 45
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
        assert message is not None and message["data"] == '{"x":1}'
    finally:
        await redis.delete(ck, tk)
        await pubsub.aclose()
        await sub.aclose()
        await redis.aclose()


# ============================================================================ 防击穿


async def test_stampede_200_concurrent_cold_requests_hit_mysql_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        with count_sql(a.engine, "api_keys") as statements:
            responses = await asyncio.gather(*(a.models(prov.raw) for _ in range(200)))
        assert [r.status_code for r in responses] == [200] * 200
        assert len(statements) == 1  # 200 并发 -> 回源恰为 1 次（Singleflight）
        stats = a.cache.stats
        assert stats.mysql_lookup == 1
        assert stats.singleflight_joined + stats.l1_hit == 199
        # 之后全部命中 L1，不再回源
        with count_sql(a.engine, "api_keys") as statements:
            await asyncio.gather(*(a.models(prov.raw) for _ in range(50)))
        assert statements == []


async def test_two_instances_cold_start_share_one_origin_lookup_via_redis_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """依据：每进程各有 Singleflight，所以“两个实例各回源 1 次”上限为 2 次；Redis 互斥锁让后到者
    轮询 L2 拿到先到者的回填，因此全局回源恰为 1（断言 <=2 是契约上限，== 1 是锁起作用的证明）。"""
    async with run_instances(monkeypatch, count=2) as (a, b):
        prov = await provision(a)
        with count_sql(a.engine) as sql_a, count_sql(b.engine) as sql_b:
            requests = []
            for _ in range(100):
                requests.append(a.models(prov.raw))
                requests.append(b.models(prov.raw))
            responses = await asyncio.gather(*requests)
        assert all(r.status_code == 200 for r in responses)
        total = len(sql_a) + len(sql_b)
        assert total <= 2
        assert total == 1, (len(sql_a), len(sql_b))
        sa, sb = a.cache.stats, b.cache.stats
        assert sa.mysql_lookup + sb.mysql_lookup == 1
        # 另一实例没有回源：要么轮询 L2 命中，要么抢到锁后双检命中
        assert sa.l2_hit + sb.l2_hit == 1
        assert sa.lock_wait_fallback + sb.lock_wait_fallback == 0


async def test_waiter_polls_l2_while_lock_is_held_then_uses_the_fill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        key_hash = hash_api_key(prov.raw)
        await a.redis.set(f"auth:lock:{key_hash}", "someone-else", px=5000)
        task = asyncio.create_task(a.authenticator.authenticate(prov.raw))
        await asyncio.sleep(0.3)
        assert not task.done()  # 在轮询 L2 等待，没有自己去查 MySQL
        assert a.cache.stats.mysql_lookup == 0
        fact = KeyFact(prov.key_id, prov.tenant_id, 60, 100_000, None, True)
        filled = await get_lua_registry(a.redis).run(
            "auth_cache_fill",
            [_akey(prov.raw), f"auth:inval:{key_hash}"],
            [encode_key_fact(fact), 60, await _redis_now_ms(a.redis)],
        )
        assert filled == 1
        ctx = await asyncio.wait_for(task, timeout=2)
        assert (ctx.tenant_id, ctx.api_key_id) == (prov.tenant_id, prov.key_id)
        assert a.cache.stats.mysql_lookup == 0  # Key 事实来自对方的回填
        assert a.cache.stats.lock_wait_hit == 1
        assert a.cache.stats.lock_wait_fallback == 0


async def test_lock_wait_gives_up_after_about_one_second_and_queries_mysql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        # 持锁者“崩溃”了：锁还在，但永远不会回填
        await a.redis.set(f"auth:lock:{hash_api_key(prov.raw)}", "dead-owner", px=5000)
        started = time.monotonic()
        ctx = await a.authenticator.authenticate(prov.raw)
        elapsed = time.monotonic() - started
        assert ctx.api_key_id == prov.key_id
        assert 0.9 <= elapsed < 3.0  # 约 1s 后退回直查，绝不死等
        assert a.cache.stats.lock_wait_fallback == 1
        assert a.cache.stats.mysql_lookup == 1
        # 持锁者的锁没有被我们误删（safe_unlock 语义：没抢到锁就不释放）
        assert await a.redis.get(f"auth:lock:{hash_api_key(prov.raw)}") == "dead-owner"


async def test_lock_is_released_after_fill(monkeypatch: pytest.MonkeyPatch) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        await a.authenticator.authenticate(prov.raw)
        assert await a.redis.exists(f"auth:lock:{hash_api_key(prov.raw)}") == 0
        assert a.cache.stats.lock_acquired == 1


# ============================================================================ 防穿透 / 防雪崩


async def test_penetration_same_unknown_key_1000_times_queries_mysql_at_most_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=2) as (a, b):
        raw = _random_key()
        with count_sql(a.engine) as sql_a:
            for _ in range(1000):
                with pytest.raises(AuthenticationError) as info:
                    await a.authenticator.authenticate(raw)
                assert info.value.code == "invalid_api_key"
        assert len(sql_a) <= 1
        assert a.cache.stats.mysql_lookup == 1
        assert a.cache.stats.null_hit == 999
        # 哨兵写进了 L2，TTL ≈ auth_null_ttl_seconds(60)
        assert await a.redis.get(_akey(raw)) == NULL_SENTINEL
        ttl = await a.redis.ttl(_akey(raw))
        assert 55 <= ttl <= get_settings().auth_null_ttl_seconds
        # 另一实例走 L2 哨兵，同样不回源
        with count_sql(b.engine) as sql_b:
            with pytest.raises(AuthenticationError):
                await b.authenticator.authenticate(raw)
        assert sql_b == [] and b.cache.stats.null_hit == 1


async def test_penetration_distinct_random_unknown_keys_each_hit_mysql_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        keys = [_random_key() for _ in range(30)]
        with count_sql(a.engine) as statements:
            for _round in range(3):
                for raw in keys:
                    with pytest.raises(AuthenticationError):
                        await a.authenticator.authenticate(raw)
        assert len(statements) == 30  # 每个不同的不存在 Key 恰回源一次


async def test_avalanche_l2_ttls_are_jittered_within_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        settings = get_settings()
        tenant = await seed_tenant(settings)
        raws = [(await seed_api_key(settings, tenant)).raw for _ in range(40)]
        for raw in raws:
            await a.authenticator.authenticate(raw)
        base, jitter = settings.auth_l2_ttl_seconds, settings.auth_l2_jitter_seconds
        ttls = [await a.redis.ttl(_akey(raw)) for raw in raws]
        assert all(base - 5 <= ttl <= base + jitter for ttl in ttls), ttls
        assert len(set(ttls)) > 1  # 不是同一时刻集体过期
        tenant_ttl = await a.redis.ttl(f"auth:tenant:{tenant}")
        assert base - 5 <= tenant_ttl <= base + jitter


# ============================================================================ 一致性承诺

SCENARIOS = ["revoke", "suspend", "rpm", "tpm", "concurrency", "expires_at"]


async def _mutate(a: Instance, prov: Any, scenario: str) -> datetime | None:
    target_exp: datetime | None = None
    if scenario == "revoke":
        resp = await a.admin.post(f"/admin/api-keys/{prov.key_id}/revoke")
    elif scenario == "suspend":
        resp = await a.admin.patch(
            f"/admin/tenants/{prov.tenant_id}",
            json={"version": prov.tenant_version, "status": "suspended"},
        )
    elif scenario == "concurrency":
        resp = await a.admin.patch(
            f"/admin/tenants/{prov.tenant_id}",
            json={"version": prov.tenant_version, "concurrency_limit": 77},
        )
    elif scenario == "expires_at":
        target_exp = (datetime.now(UTC) + timedelta(hours=2)).replace(microsecond=0)
        resp = await a.admin.patch(
            f"/admin/api-keys/{prov.key_id}",
            json={"expires_at": target_exp.isoformat()},
        )
    else:
        field = "rpm_limit" if scenario == "rpm" else "tpm_limit"
        resp = await a.admin.patch(f"/admin/api-keys/{prov.key_id}", json={field: 4321})
    assert resp.status_code == 200, resp.text
    return target_exp


async def _observed_new_state(
    inst: Instance, raw: str, scenario: str, target_exp: datetime | None = None
) -> bool:
    if scenario == "expires_at":
        key_hash = hash_api_key(raw)
        loaded_fact = await inst.cache.get_key_fact(
            key_hash, lambda: inst.authenticator._query_key(key_hash)
        )
        return (
            loaded_fact is not None
            and loaded_fact.expires_at is not None
            and target_exp is not None
            and abs(loaded_fact.expires_at - target_exp.timestamp()) < 1.0
        )
    try:
        ctx = await inst.authenticator.authenticate(raw)
    except AuthenticationError:
        return scenario == "revoke"
    except PermissionDeniedError:
        return scenario == "suspend"
    return (
        (scenario == "rpm" and ctx.rpm_limit == 4321)
        or (scenario == "tpm" and ctx.tpm_limit == 4321)
        or (scenario == "concurrency" and ctx.concurrency_limit == 77)
    )


@pytest.mark.parametrize("pubsub_alive", [True, False], ids=["pubsub_ok", "pubsub_lost"])
@pytest.mark.parametrize("scenario", SCENARIOS)
async def test_changes_take_effect_on_other_instances_within_l1_ttl(
    monkeypatch: pytest.MonkeyPatch, scenario: str, pubsub_alive: bool
) -> None:
    l1_ttl = 3
    async with run_instances(monkeypatch, count=2, l1_ttl=l1_ttl) as (a, b):
        prov = await provision(a)
        assert (await a.models(prov.raw)).status_code == 200  # 预热 A 的 L1
        t_warm_b = time.monotonic()
        assert (await b.models(prov.raw)).status_code == 200  # 预热 B 的 L1
        if not pubsub_alive:
            await a.listener.stop()
            await b.listener.stop()  # 模拟 Pub/Sub 消息全部丢失
        target_exp = await _mutate(a, prov, scenario)

        # 发起变更的实例本身立即生效（同步本地 L1 淘汰，不依赖 Pub/Sub 环回）
        assert await _observed_new_state(a, prov.raw, scenario, target_exp)

        async def converged() -> bool:
            return await _observed_new_state(b, prov.raw, scenario, target_exp)

        if not pubsub_alive and time.monotonic() - t_warm_b < l1_ttl - 0.3:
            # 对照：没有广播且未超 L1 TTL 时 B 的 L1 仍在服务旧状态（避免慢 CI 偶发越界误判）
            assert not await converged()
        elapsed = await eventually(converged, timeout=l1_ttl + 0.8)
        if pubsub_alive:
            assert elapsed < 0.8  # 广播正常：远小于 L1 TTL
        else:
            assert elapsed <= l1_ttl + 0.8  # 广播全丢：L1 TTL 兜底
        if scenario == "revoke":
            assert (await b.models(prov.raw)).status_code == 401
        if scenario == "suspend":
            resp = await b.models(prov.raw)
            assert resp.status_code == 403 and resp.json()["error"]["code"] == "tenant_suspended"


async def test_patch_api_key_expires_at_clear_and_reset_invalidates_across_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PATCH /admin/api-keys/{id} 清除与重设 expires_at 后跨实例立即失效并按新时间判定。"""
    async with run_instances(monkeypatch, count=2, l1_ttl=30) as (a, b):
        tenant_resp = await a.admin.post("/admin/tenants", json={"name": "exp-patch-tenant"})
        assert tenant_resp.status_code == 201
        tid = int(tenant_resp.json()["id"])

        short_exp = (datetime.now(UTC) + timedelta(seconds=1.0)).isoformat()
        create_resp = await a.admin.post(
            f"/admin/tenants/{tid}/api-keys",
            json={
                "name": "exp-key",
                "rpm_limit": 60,
                "tpm_limit": 100_000,
                "expires_at": short_exp,
            },
        )
        assert create_resp.status_code == 201
        key_id = int(create_resp.json()["id"])
        raw_key = str(create_resp.json()["key"])

        # 预热 A、B 的 L1（30s）与 L2（1800s+），随后自然过期为 401 api_key_expired
        assert (await a.models(raw_key)).status_code == 200
        assert (await b.models(raw_key)).status_code == 200
        await asyncio.sleep(1.2)
        assert (await b.models(raw_key)).status_code == 401
        assert (await b.models(raw_key)).json()["error"]["code"] == "api_key_expired"

        # 1. 管理端 PATCH 清除 expires_at=None -> 跨实例 B 在远小于 30s L1 TTL 内恢复 200
        clear_resp = await a.admin.patch(f"/admin/api-keys/{key_id}", json={"expires_at": None})
        assert clear_resp.status_code == 200
        assert (await a.models(raw_key)).status_code == 200
        assert await eventually(lambda: _status_is(b, raw_key, 200), timeout=2.0) < 1.0

        # 2. 再次 PATCH 设置新的短 expires_at -> B 刷新事实并在新时间点后返回 401 api_key_expired
        new_exp = (datetime.now(UTC) + timedelta(seconds=1.0)).isoformat()
        set_resp = await a.admin.patch(f"/admin/api-keys/{key_id}", json={"expires_at": new_exp})
        assert set_resp.status_code == 200
        await asyncio.sleep(1.2)
        expired_again = await b.models(raw_key)
        assert expired_again.status_code == 401
        assert expired_again.json()["error"]["code"] == "api_key_expired"


async def _status_is(inst: Instance, raw_key: str, expected_status: int) -> bool:
    return (await inst.models(raw_key)).status_code == expected_status


# ============================================================================ 回填竞态（墓碑）


async def _naive_fill(self: AuthCache, space: Any, ident: str, value: Any, t0: int | None) -> Any:
    """“去掉墓碑检查”的回填（仅用于对照实验）：无条件 SET。"""
    redis = self._usable_redis()
    if redis is None or t0 is None:
        return None
    payload = NULL_SENTINEL if value is None else space.encode(value)
    await redis.set(f"{space.cache_prefix}{ident}", payload, ex=1800)
    return True


async def _run_race(monkeypatch: pytest.MonkeyPatch, *, mutate: str, tombstone: bool) -> Any:
    """确定性交错：回源协程读到旧行后暂停 -> 管理端更新并失效 -> 恢复回源协程写 L2。"""
    if not tombstone:
        monkeypatch.setattr(AuthCache, "_l2_fill", _naive_fill)
    async with run_instances(monkeypatch, count=1, l1_ttl=5) as (a,):
        prov = await provision(a, rpm=60, concurrency=10)
        read_done, resume = asyncio.Event(), asyncio.Event()
        original = a.authenticator._query_key

        async def paused(key_hash: str) -> Any:
            result = await original(key_hash)  # 已读到旧行
            read_done.set()
            await resume.wait()
            return result

        monkeypatch.setattr(a.authenticator, "_query_key", paused)
        task = asyncio.create_task(a.authenticator.authenticate(prov.raw))
        await read_done.wait()
        monkeypatch.setattr(a.authenticator, "_query_key", original)

        applied_before = a.listener.messages_applied
        if mutate == "key":
            resp = await a.admin.patch(f"/admin/api-keys/{prov.key_id}", json={"rpm_limit": 999})
        else:
            resp = await a.admin.patch(
                f"/admin/tenants/{prov.tenant_id}",
                json={"version": prov.tenant_version, "concurrency_limit": 77},
            )
        assert resp.status_code == 200, resp.text
        # 等失效广播送达本进程（回源方在 L1 里留下“收到过失效”的标记）
        await eventually(lambda: _async(a.listener.messages_applied > applied_before), timeout=3)
        resume.set()
        stale = await task
        after = await a.authenticator.authenticate(prov.raw)
        l2_key = await a.redis.get(_akey(prov.raw))
        return stale, after, a.cache.stats, l2_key


async def _async(value: bool) -> bool:
    return value


async def test_tombstone_rejects_stale_key_refill_and_next_request_sees_new_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stale, after, stats, l2_key = await _run_race(monkeypatch, mutate="key", tombstone=True)
    assert stale.rpm_limit == 60  # 更早发起的请求拿到旧结果可以接受
    assert stats.fill_rejected_by_tombstone == 1
    assert after.rpm_limit == 999  # 旧值没有被写回缓存：后续请求读到新状态
    assert stats.mysql_lookup == 2
    assert l2_key is not None and '"rpm_limit":999' in l2_key  # L2 里是第二次回源的新值


async def test_tombstone_rejects_stale_tenant_refill_on_both_join_and_standalone_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stale, after, stats, _ = await _run_race(monkeypatch, mutate="tenant", tombstone=True)
    assert stats.fill_rejected_by_tombstone == 1
    assert stale.concurrency_limit in (10, 77)
    assert after.concurrency_limit == 77

    # 独立租户回源路径（Key 已在 L1/L2，仅租户缓存未命中回源）：
    async with run_instances(monkeypatch, count=1, l1_ttl=5) as (a,):
        prov = await provision(a, concurrency=10)
        await a.authenticator.authenticate(prov.raw)
        await a.redis.delete(f"auth:tenant:{prov.tenant_id}")
        a.cache.invalidate_tenant_l1(prov.tenant_id)

        read_done, resume = asyncio.Event(), asyncio.Event()
        orig_tenant = a.authenticator._query_tenant

        async def paused_tenant(tid: int) -> Any:
            res = await orig_tenant(tid)
            read_done.set()
            await resume.wait()
            return res

        monkeypatch.setattr(a.authenticator, "_query_tenant", paused_tenant)
        task = asyncio.create_task(a.authenticator.authenticate(prov.raw))
        await read_done.wait()
        monkeypatch.setattr(a.authenticator, "_query_tenant", orig_tenant)

        resp = await a.admin.patch(
            f"/admin/tenants/{prov.tenant_id}",
            json={"version": prov.tenant_version, "concurrency_limit": 88},
        )
        assert resp.status_code == 200
        resume.set()
        await task
        assert a.cache.stats.fill_rejected_by_tombstone == 1
        assert (await a.authenticator.authenticate(prov.raw)).concurrency_limit == 88


async def test_control_without_tombstone_check_the_same_race_serves_stale_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """对照：把墓碑检查去掉（monkeypatch 成无条件 SET）后，同一交错下旧值被写回并持续存在，
    即上面两个测试的断言在没有墓碑机制时会失败 —— 证明测试确实在检验墓碑。"""
    _, after, stats, l2_key = await _run_race(monkeypatch, mutate="key", tombstone=False)
    assert stats.fill_rejected_by_tombstone == 0
    assert l2_key is not None and '"rpm_limit":60' in l2_key  # 旧行被写回 L2
    assert after.rpm_limit == 60  # 管理端已改成 999，但后续请求仍读到旧值（本应 999）
    _, after_t, _, _ = await _run_race(monkeypatch, mutate="tenant", tombstone=False)
    assert after_t.concurrency_limit == 10  # 租户同理（本应 77）


# ============================================================================ 缓存事实（动态过期）


async def test_cached_key_dynamically_expires_without_re_querying_mysql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=2, l1_ttl=30) as (a, b):
        settings = get_settings()
        tenant = await seed_tenant(settings)
        short_lived = await seed_api_key(
            settings, tenant, expires_at=datetime.now(UTC) + timedelta(seconds=1.2)
        )
        assert (await a.models(short_lived.raw)).status_code == 200  # 预热 L1 + L2
        await asyncio.sleep(1.4)
        # L1 与 L2 都尚未过期（L1=30s, L2>=1800s），无回源 SQL，但每次按当前时间判定为已过期
        with count_sql(a.engine) as sql_a, count_sql(b.engine) as sql_b:
            r_l1 = await a.models(short_lived.raw)
            r_l2 = await b.models(short_lived.raw)
        assert sql_a == [] and sql_b == []
        assert r_l1.status_code == 401 and r_l1.json()["error"]["code"] == "api_key_expired"
        assert r_l2.status_code == 401 and r_l2.json()["error"]["code"] == "api_key_expired"


# ============================================================================ Pub/Sub 重连


async def test_pubsub_reconnects_after_client_kill_clears_l1_and_still_accelerates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=2, l1_ttl=5) as (a, b):
        prov = await provision(a)
        assert (await b.models(prov.raw)).status_code == 200  # B 的 L1 已预热
        assert len(b.cache._keys.l1) == 1
        connects = (a.listener.connect_count, b.listener.connect_count)
        cleared = b.cache.stats.l1_cleared

        killed = await a.redis.client_kill_filter(_type="pubsub")
        assert int(killed) >= 2  # 两个实例的订阅连接都被杀掉

        async def reconnected() -> bool:
            return (
                a.listener.connect_count > connects[0]
                and b.listener.connect_count > connects[1]
                and a.listener.connected.is_set()
                and b.listener.connected.is_set()
            )

        await eventually(reconnected, timeout=8, interval=0.05)
        assert b.cache.stats.l1_cleared == cleared + 1  # 每次重连成功后清空整个 L1
        assert len(b.cache._keys.l1) == 0 and len(b.cache._tenants.l1) == 0

        # 重连后广播仍然有效：L1 TTL 为 5s，B 在远小于它的时间内拒绝
        assert (await b.models(prov.raw)).status_code == 200
        resp = await a.admin.post(f"/admin/api-keys/{prov.key_id}/revoke")
        assert resp.status_code == 200

        async def rejected() -> bool:
            return (await b.models(prov.raw)).status_code == 401

        assert await eventually(rejected, timeout=2.0) < 1.0


# ============================================================================ 降级


async def test_redis_outage_degrades_to_l1_and_mysql_without_5xx_then_recovers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1, l1_ttl=2) as (a,):
        good = a.redis
        bad = Redis.from_url(
            "redis://127.0.0.1:1/0",
            decode_responses=True,
            socket_connect_timeout=0.3,
            socket_timeout=0.3,
        )
        try:
            prov = await provision(a)
            a.cache.redis = bad  # Redis 不可用
            with count_sql(a.engine) as statements:
                started = time.monotonic()
                first = await a.models(prov.raw)
                assert first.status_code == 200  # 绝不 5xx
                assert time.monotonic() - started < 3.0
                assert a.cache.stats.redis_degraded >= 1
                assert len(statements) == 1
                for _ in range(20):  # 仍有 L1：不再回源
                    assert (await a.models(prov.raw)).status_code == 200
                assert len(statements) == 1
            # 未知 Key 在 Redis 故障时依旧是正常的 401（不是 5xx）
            assert (await a.models(_random_key())).status_code == 401
            assert await good.exists(_akey(prov.raw)) == 0  # 故障期间没有写 L2

            a.cache.redis = good  # 恢复
            prov2 = await provision(a)
            assert (await a.models(prov2.raw)).status_code == 200
            assert await good.exists(_akey(prov2.raw)) == 1  # 恢复后重新写 L2
            ttl = await good.ttl(_akey(prov2.raw))
            assert ttl > get_settings().auth_l2_ttl_seconds - 5
        finally:
            a.cache.redis = good
            await bad.aclose()


async def test_mysql_outage_without_cache_is_503_but_cached_keys_still_authenticate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        warmed = await provision(a)
        cold = await provision(a)
        assert (await a.models(warmed.raw)).status_code == 200  # 只预热第一把 Key 的 L2

        bad_engine = create_async_engine(
            "mysql+asyncmy://nobody:nopass@127.0.0.1:1/none", pool_timeout=1
        )
        try:
            cache = AuthCache(get_settings(), a.redis)
            broken = KeyAuthenticator(create_sessionmaker(bad_engine), cache)
            with capture_logs() as logs:
                with pytest.raises(ServiceUnavailableError):
                    await broken.authenticate(cold.raw)  # 无缓存 + MySQL 不可用 -> 503
                ctx = await broken.authenticate(warmed.raw)  # L2 命中：不需要 MySQL
            assert ctx.api_key_id == warmed.key_id
            assert cache.stats.mysql_lookup == 1
            assert await a.redis.exists(_akey(cold.raw)) == 0  # 故障不会被缓存成“不存在”
            assert cold.raw not in logs.joined and hash_api_key(cold.raw) not in logs.joined

            # HTTP 层同样是 503（OpenAI 兼容错误体）
            a.app.state.key_authenticator = broken
            resp = await a.models(cold.raw)
            assert resp.status_code == 503
            assert set(resp.json()["error"]) == {"message", "type", "code", "param"}
        finally:
            await bad_engine.dispose()


# ======================================================================= 错误响应一致性/不泄露


async def test_error_responses_are_identical_on_cached_and_direct_paths_and_never_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=2) as (a, b):
        settings = get_settings()
        tenant = await seed_tenant(settings)
        suspended = await seed_tenant(settings, status="suspended")
        cases: dict[str, tuple[str, int, str]] = {
            "unknown": (_random_key(), 401, "invalid_api_key"),
            "revoked": (
                (await seed_api_key(settings, tenant, is_active=False)).raw,
                401,
                "invalid_api_key",
            ),
            "expired": (
                (
                    await seed_api_key(
                        settings, tenant, expires_at=datetime.now(UTC) - timedelta(seconds=5)
                    )
                ).raw,
                401,
                "api_key_expired",
            ),
            "suspended": ((await seed_api_key(settings, suspended)).raw, 403, "tenant_suspended"),
        }
        direct = KeyAuthenticator(a.app.state.mysql_sessionmaker)  # 无缓存：M2 直查
        cached = a.app.state.key_authenticator

        async def observe(inst: Instance, raw: str) -> tuple[int, Any, str | None]:
            resp = await inst.models(raw)
            return resp.status_code, resp.json(), resp.headers.get("www-authenticate")

        with capture_logs() as logs:
            for name, (raw, status, code) in cases.items():
                observed: dict[str, tuple[int, Any, str | None]] = {}
                observed["cold(mysql)"] = await observe(a, raw)
                observed["l1"] = await observe(a, raw)
                a.cache.clear_l1()
                observed["l2"] = await observe(a, raw)
                observed["other_instance(l2)"] = await observe(b, raw)
                a.app.state.key_authenticator = direct
                observed["direct"] = await observe(a, raw)
                a.app.state.key_authenticator = cached
                baseline = observed["direct"]
                assert baseline[0] == status and baseline[1]["error"]["code"] == code, name
                for path, value in observed.items():
                    assert value == baseline, (name, path)
            # 命中缓存确实发生过（否则对比没有意义）
            assert a.cache.stats.l1_hit > 0 and a.cache.stats.l2_hit > 0
            assert b.cache.stats.l2_hit > 0
            # 格式错误的头与未知 Key 响应一致
            malformed = await a.api.get("/v1/models", headers={"Authorization": "Bearer sk-nope"})
            unknown = await observe(a, _random_key())
            assert (malformed.status_code, malformed.json()) == (unknown[0], unknown[1])
        joined = logs.joined
        for raw, _, _ in cases.values():
            assert raw not in joined and hash_api_key(raw) not in joined


# ============================================================================ 管理端失效


async def test_admin_invalidation_deletes_l2_sets_tombstone_and_publishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        key_hash = hash_api_key(prov.raw)
        await a.authenticator.authenticate(prov.raw)
        assert await a.redis.exists(_akey(prov.raw), f"auth:tenant:{prov.tenant_id}") == 2

        sub = Redis.from_url(get_settings().redis_url, decode_responses=True)
        pubsub = sub.pubsub()
        try:
            await pubsub.subscribe(CACHE_INVALIDATE_CHANNEL)
            await pubsub.get_message(timeout=2.0)
            before = await _redis_now_ms(a.redis)
            assert (await a.admin.post(f"/admin/api-keys/{prov.key_id}/revoke")).status_code == 200
            assert await a.redis.exists(_akey(prov.raw)) == 0
            tomb = await a.redis.get(f"auth:inval:{key_hash}")
            assert tomb is not None and before <= int(tomb) <= await _redis_now_ms(a.redis)
            assert 0 < await a.redis.ttl(f"auth:inval:{key_hash}") <= 60
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
            assert msg is not None
            assert msg["data"] == f'{{"type":"api_key","key_hash":"{key_hash}"}}'

            resp = await a.admin.patch(
                f"/admin/tenants/{prov.tenant_id}",
                json={"version": prov.tenant_version, "name": "renamed"},
            )
            assert resp.status_code == 200
            assert await a.redis.exists(f"auth:tenant:{prov.tenant_id}") == 0
            assert await a.redis.exists(f"auth:inval:tenant:{prov.tenant_id}") == 1
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
            assert msg is not None
            assert msg["data"] == f'{{"type":"tenant","tenant_id":{prov.tenant_id}}}'
        finally:
            await pubsub.aclose()
            await sub.aclose()


class _FailingRedis:
    async def evalsha(self, *_a: Any, **_k: Any) -> Any:
        raise ConnectionError("simulated redis outage")

    async def script_load(self, *_a: Any, **_k: Any) -> Any:
        raise ConnectionError("simulated redis outage")


@pytest.mark.parametrize("target", ["revoke", "patch_key", "patch_tenant"])
async def test_admin_invalidation_failure_only_warns_and_http_still_succeeds(
    monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        a.app.state.redis = _FailingRedis()
        with capture_logs() as logs:
            if target == "revoke":
                resp = await a.admin.post(f"/admin/api-keys/{prov.key_id}/revoke")
            elif target == "patch_key":
                resp = await a.admin.patch(f"/admin/api-keys/{prov.key_id}", json={"name": "n2"})
            else:
                resp = await a.admin.patch(
                    f"/admin/tenants/{prov.tenant_id}",
                    json={"version": prov.tenant_version, "name": "n2"},
                )
        assert resp.status_code == 200, resp.text
        assert "cache invalidation failed" in logs.joined
        assert prov.raw not in logs.joined and hash_api_key(prov.raw) not in logs.joined
        pool: Any = a.engine.pool
        assert pool.checkedout() == 0


async def test_tenant_invalidation_runs_without_holding_a_mysql_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BlockingRedis:
        def __init__(self) -> None:
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def evalsha(self, *_a: Any, **_k: Any) -> int:
            self.entered.set()
            await self.release.wait()
            return 0

    async with run_instances(monkeypatch, count=1) as (a,):
        prov = await provision(a)
        blocking = BlockingRedis()
        a.app.state.redis = blocking
        pool: Any = a.engine.pool
        pending = asyncio.create_task(
            a.admin.patch(
                f"/admin/tenants/{prov.tenant_id}",
                json={"version": prov.tenant_version, "concurrency_limit": 33},
            )
        )
        await asyncio.wait_for(blocking.entered.wait(), timeout=10)
        assert pool.checkedout() == 0  # Redis I/O 进行中：不占 MySQL 连接
        blocking.release.set()
        resp: httpx.Response = await asyncio.wait_for(pending, timeout=10)
        assert resp.status_code == 200 and pool.checkedout() == 0


async def test_invalidate_helpers_return_subscriber_count() -> None:
    redis = Redis.from_url(get_settings().redis_url, decode_responses=True)
    try:
        assert await invalidate_api_key(redis, "c" * 64, tombstone_ttl_seconds=5) == 0
        assert await invalidate_tenant(redis, 99, tombstone_ttl_seconds=5) == 0
        assert 0 < await redis.ttl(f"auth:inval:{'c' * 64}") <= 5
        assert 0 < await redis.ttl("auth:inval:tenant:99") <= 5
    finally:
        await redis.aclose()
