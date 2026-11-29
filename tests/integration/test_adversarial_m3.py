"""M3 跨实例限额、TPM 结算、流式故障收尾与 Redis 恢复的集成测试。"""

import asyncio
import json
import random
import time
from contextlib import AsyncExitStack
from dataclasses import replace

import httpx
import pytest
from dp_gateway import Gateway, chat_body, run_gateway
from dp_gateway import gateway as gateway

from auth_cache_support import bearer, eventually, provision, run_instances
from dataplane_support import (
    Behavior,
    make_chunk,
    seed_api_key,
    seed_channel,
    seed_tenant,
    sse_event,
)
from fluxgate.core.auth.key_authenticator import AuthContext
from fluxgate.core.ratelimit.limiter import Lease, Limiter

pytestmark = pytest.mark.integration


class StoredBalanceAboveCapacity(AssertionError):
    """Redis 桶已按新容量填满，又被旧请求的正常退款抬高。"""


@pytest.mark.xfail(
    strict=True,
    raises=StoredBalanceAboveCapacity,
    reason="BUG-M3-1: 旧租约回补时使用准入时的容量，可能使已满的桶超过新容量",
)
async def test_full_tpm_bucket_stays_full_after_capacity_change(gateway: Gateway) -> None:
    old = AuthContext(tenant_id=1, api_key_id=1, rpm_limit=10, tpm_limit=600, concurrency_limit=2)
    current = replace(old, tpm_limit=100)
    limiter: Limiter = gateway.app.state.limiter
    earlier = await limiter.acquire(old, "earlier", 100)
    try:
        later = await limiter.acquire(current, "later", 10)
        await later.release(refund_tokens=10)
        redis = gateway.app.state.redis
        assert float(await redis.hget("rl:tpm:1", "tokens")) == current.tpm_limit
    finally:
        await earlier.release(refund_tokens=100)
    assert await redis.zcard("conc:tenant:1") == 0
    balance = float(await redis.hget("rl:tpm:1", "tokens"))
    if balance > current.tpm_limit:
        raise StoredBalanceAboveCapacity(f"{balance=} > {current.tpm_limit=}")
    assert balance == current.tpm_limit


async def _wait_for_release(gateway: Gateway, tenant_id: int) -> None:
    async def released() -> bool:
        return int(await gateway.app.state.redis.zcard(f"conc:tenant:{tenant_id}")) == 0

    await eventually(released, timeout=2)


@pytest.mark.parametrize("revoke", [False, True], ids=["suspended", "revoked"])
async def test_two_gateways_observe_final_admin_state(
    monkeypatch: pytest.MonkeyPatch, revoke: bool
) -> None:
    async with run_instances(monkeypatch, l1_ttl=1) as (a, b):
        key = await provision(a)
        version = key.tenant_version
        for status in ["suspended", "active"] * 3 + ["active" if revoke else "suspended"]:
            update, first, second = await asyncio.gather(
                a.admin.patch(
                    f"/admin/tenants/{key.tenant_id}", json={"version": version, "status": status}
                ),
                a.models(key.raw),
                b.models(key.raw),
            )
            assert update.status_code == 200
            version = update.json()["version"]
            assert {first.status_code, second.status_code} <= {200, 403}
        if revoke:
            response = await a.admin.post(f"/admin/api-keys/{key.key_id}/revoke")
            assert response.status_code == 200
        expected = 401 if revoke else 403

        async def converged() -> bool:
            replies = await asyncio.gather(a.models(key.raw), b.models(key.raw))
            return all(reply.status_code == expected for reply in replies)

        assert await eventually(converged, timeout=1.5) <= 1.5
        await asyncio.sleep(1.1)
        assert await converged()


async def test_keys_share_only_the_tenant_stream_limit(gateway: Gateway) -> None:
    tenant = await seed_tenant(gateway.settings, concurrency_limit=2)
    other = await seed_tenant(gateway.settings, name="other", concurrency_limit=1)
    first = await seed_api_key(gateway.settings, tenant, rpm_limit=1)
    second = await seed_api_key(gateway.settings, tenant)
    outside = await seed_api_key(gateway.settings, other)
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)
    gateway.upstream.behavior = Behavior(
        endless_event=sse_event(make_chunk("token")), chunk_interval=0.05
    )
    path = "/v1/chat/completions"
    body = chat_body(stream=True, max_tokens=8)
    redis = gateway.app.state.redis
    async with AsyncExitStack() as streams:
        for key in (first, second, outside):
            response = await streams.enter_async_context(
                gateway.client.stream("POST", path, headers=bearer(key.raw), json=body)
            )
            assert response.status_code == 200
        assert await redis.zcard(f"conc:tenant:{tenant}") == 2
        assert await redis.zcard(f"conc:tenant:{other}") == 1
        for key, dimension in [(first, "requests"), (second, "concurrency")]:
            rpm = f"rl:rpm:{key.key_id}"
            tpm = f"rl:tpm:{key.key_id}"
            members = await redis.zrange(rpm, 0, -1, withscores=True)
            tokens = await redis.hgetall(tpm)
            for _ in range(20):
                denied = await gateway.client.post(path, headers=bearer(key.raw), json=body)
                assert denied.status_code == 429
                assert denied.json()["error"]["param"] == dimension
            assert await redis.zrange(rpm, 0, -1, withscores=True) == members
            assert await redis.hgetall(tpm) == tokens
            assert await redis.zcard(f"conc:tenant:{tenant}") == 2


@pytest.mark.parametrize("listen", [True, False], ids=["pubsub", "ttl"])
async def test_remote_rpm_patch_limits_warm_gateway(
    monkeypatch: pytest.MonkeyPatch, listen: bool
) -> None:
    async with run_instances(monkeypatch, l1_ttl=2) as (admin, peer):
        key = await provision(admin, rpm=100)
        headers = bearer(key.raw)
        path = "/v1/chat/completions"
        body = chat_body(max_tokens=4)
        # 无渠道的请求通过准入后返回 404，释放并发槽但保留 RPM 记录。
        for _ in range(2):
            assert (await peer.api.post(path, headers=headers, json=body)).status_code == 404
        if not listen:
            await peer.listener.stop()
        response = await admin.admin.patch(f"/admin/api-keys/{key.key_id}", json={"rpm_limit": 2})
        started = time.monotonic()
        assert response.status_code == 200
        deadline = 1.0 if listen else 2.5
        rpm = f"rl:rpm:{key.key_id}"
        tpm = f"rl:tpm:{key.key_id}"
        while True:
            probe = await peer.api.post(path, headers=headers, json=body)
            assert time.monotonic() - started <= deadline
            if probe.status_code == 429:
                assert probe.json()["error"]["param"] == "requests"
                break
            assert probe.status_code == 404
            await asyncio.sleep(0.05)
        before = await peer.redis.zrange(rpm, 0, -1, withscores=True)
        bucket = await peer.redis.hgetall(tpm)
        for _ in range(20):
            denied = await peer.api.post(path, headers=headers, json=body)
            assert denied.status_code == 429
            assert denied.json()["error"]["param"] == "requests"
        assert await peer.redis.zrange(rpm, 0, -1, withscores=True) == before
        assert await peer.redis.hgetall(tpm) == bucket
        assert await peer.redis.zcard(f"conc:tenant:{key.tenant_id}") == 0


async def test_tpm_rejections_preserve_sibling_key_capacity(gateway: Gateway) -> None:
    tenant = await seed_tenant(gateway.settings)
    first = await seed_api_key(gateway.settings, tenant, tpm_limit=300)
    second = await seed_api_key(gateway.settings, tenant, tpm_limit=300)
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)
    gateway.upstream.behavior = Behavior(
        body=b'{"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":280,"total_tokens":300}}'
    )
    path = "/v1/chat/completions"
    body = chat_body(max_tokens=275)
    headers = bearer(first.raw)
    accepted = await gateway.client.post(path, json=body, headers=headers)
    assert accepted.status_code == 200
    await _wait_for_release(gateway, tenant)
    redis = gateway.app.state.redis
    rpm = f"rl:rpm:{first.key_id}"
    tpm = f"rl:tpm:{first.key_id}"
    members = await redis.zrange(rpm, 0, -1, withscores=True)
    bucket = await redis.hgetall(tpm)
    for _ in range(20):
        response = await gateway.client.post(path, json=body, headers=headers)
        assert response.status_code == 429
        assert response.json()["error"]["param"] == "tokens"
    assert await redis.zrange(rpm, 0, -1, withscores=True) == members
    assert await redis.hgetall(tpm) == bucket
    assert await redis.zcard(f"conc:tenant:{tenant}") == 0
    assert (
        await gateway.client.post(path, json=body, headers=bearer(second.raw))
    ).status_code == 200


@pytest.mark.parametrize("total", [-1, 0.5, "7", None, 10**12, 0])
async def test_upstream_usage_preserves_bucket_and_lease(gateway: Gateway, total: object) -> None:
    capacity = 2048
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant, tpm_limit=capacity)
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url, api_key="test-secret")
    reply = {
        "choices": [{"message": {"role": "assistant", "content": "ok"}}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": total},
    }
    gateway.upstream.behavior = Behavior(body=json.dumps(reply).encode())
    redis = gateway.app.state.redis
    for count in (1, 2):
        response = await gateway.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=8), headers=bearer(key.raw)
        )
        assert response.status_code == 200
        await _wait_for_release(gateway, tenant)
        assert await redis.zcard(f"rl:rpm:{key.key_id}") == count
        assert 0 <= float(await redis.hget(f"rl:tpm:{key.key_id}", "tokens")) <= capacity


@pytest.mark.parametrize(("maximum", "status"), [(0, 422), (1, 429), (None, 429), (10**6, 429)])
async def test_complex_input_rejection_has_no_side_effects(
    gateway: Gateway, maximum: int | None, status: int
) -> None:
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant, tpm_limit=100)
    body = chat_body(
        max_tokens=maximum,
        messages=[
            {"role": "system", "content": ""},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "long input " * 2100},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64,AQ=="}},
                ],
            },
        ],
        tools=[{"type": "function", "function": {"name": "weather", "parameters": {}}}],
    )
    response = await gateway.client.post("/v1/chat/completions", headers=bearer(key.raw), json=body)
    assert response.status_code == status
    if status == 429:
        assert response.json()["error"]["code"] == "request_too_large"
    assert "retry-after" not in response.headers
    assert not gateway.upstream.requests
    assert not await gateway.app.state.redis.exists(
        f"rl:rpm:{key.key_id}", f"rl:tpm:{key.key_id}", f"conc:tenant:{tenant}"
    )


async def test_mixed_termination_releases_every_lease(gateway: Gateway) -> None:
    tenant = await seed_tenant(gateway.settings, concurrency_limit=1)
    key = await seed_api_key(gateway.settings, tenant, rpm_limit=200)
    for model, cipher in [("valid", None), ("broken", "invalid-cipher")]:
        await seed_channel(
            gateway.settings,
            base_url=gateway.upstream.base_url,
            name=model,
            mappings=[(model, model)],
            api_key_enc=cipher,
            timeout_ms=400,
        )
    headers = bearer(key.raw)
    redis = gateway.app.state.redis
    chunk = sse_event(make_chunk("token", role=True))
    scenarios = ["missing", "broken", "500", "429", "timeout", "truncated", "early", "mid"]
    order = (scenarios * 13)[:100]
    random.Random(963).shuffle(order)
    behaviors = {
        "500": Behavior(status=500, body=b"{}"),
        "429": Behavior(status=429, body=b"{}"),
        "timeout": Behavior(hang_before_headers=True),
        "early": Behavior(hang_before_headers=True),
        "mid": Behavior(pieces=[chunk], hang_after_pieces=True),
        "truncated": Behavior(pieces=[chunk], close_after_pieces=1),
    }
    expected = {
        "missing": 404,
        "broken": 503,
        "500": 502,
        "429": 429,
        "timeout": 504,
        "truncated": 200,
    }
    path = "/v1/chat/completions"

    async def released() -> bool:
        return await redis.zcard(f"conc:tenant:{tenant}") == 0 and not any(
            getattr(task.get_coro(), "cr_code", None) is Lease.renew_loop.__code__
            for task in asyncio.all_tasks()
        )

    for index, scenario in enumerate(order, 1):
        gateway.upstream.behavior = behaviors.get(scenario, Behavior())
        model = scenario if scenario in {"missing", "broken"} else "valid"
        body = chat_body(model=model, stream=True, max_tokens=12)
        if scenario == "early":
            with pytest.raises(httpx.ReadTimeout):
                await gateway.client.post(path, headers=headers, json=body, timeout=0.15)
        elif scenario == "mid":
            async with gateway.client.stream("POST", path, headers=headers, json=body) as response:
                assert response.status_code == 200
                assert b"data:" in await anext(response.aiter_bytes())
        else:
            result = await gateway.client.post(path, headers=headers, json=body)
            assert result.status_code == expected[scenario], (index, scenario)
        await eventually(released, timeout=2)
        assert await redis.zcard(f"rl:rpm:{key.key_id}") == index


async def test_stream_renews_across_redis_maintenance(monkeypatch: pytest.MonkeyPatch) -> None:
    env = {"CONCURRENCY_LEASE_TTL_SECONDS": "3", "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS": "1"}
    async with run_gateway(monkeypatch, env=env) as gw:
        tenant = await seed_tenant(gw.settings)
        key = await seed_api_key(gw.settings, tenant)
        await seed_channel(gw.settings, base_url=gw.upstream.base_url)
        chunk = sse_event(make_chunk("token", role=True))
        gw.upstream.behavior = Behavior(endless_event=chunk, chunk_interval=0.05)
        redis = gw.app.state.redis
        listener = gw.app.state.invalidation_listener
        cache = gw.app.state.auth_cache
        headers = bearer(key.raw)
        lease_key = f"conc:tenant:{tenant}"
        async with gw.client.stream(
            "POST",
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=8),
            headers=headers,
        ) as stream:
            assert stream.status_code == 200
            chunks = stream.aiter_bytes()
            assert b"data:" in await anext(chunks)
            [(member, initial)] = await redis.zrange(lease_key, 0, -1, withscores=True)

            async def renewed() -> bool:
                score = await redis.zscore(lease_key, member)
                return score is not None and score > initial

            await eventually(renewed, timeout=2)
            initial = await redis.zscore(lease_key, member)
            cleared = cache.stats.l1_cleared
            connects = listener.connect_count
            await redis.script_flush()
            assert await redis.client_kill_filter(_type="pubsub") >= 1

            async def recovered() -> bool:
                assert (await gw.client.get("/v1/models", headers=headers)).status_code == 200
                return (
                    await renewed()
                    and listener.connect_count > connects
                    and cache.stats.l1_cleared > cleared
                )

            await eventually(recovered, timeout=3, interval=0.05)
            assert b"data:" in await anext(chunks)
