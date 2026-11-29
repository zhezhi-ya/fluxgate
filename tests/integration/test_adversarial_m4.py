"""通过真实 HTTP、Redis 和 MySQL 验证 M4 的跨模块账务契约。"""

import asyncio
from typing import Any
from uuid import UUID

import pytest
from dp_gateway import ADMIN_TOKEN, Gateway, chat_body
from dp_gateway import gateway as gateway

from dataplane_support import Behavior, RecordedRequest, make_chunk, make_sse_stream, sse_event
from fluxgate.core.billing.tokenizer import estimate_prompt_tokens, estimate_text_tokens
from fluxgate.workers.billing_consumer import BillingConsumer
from fluxgate.workers.reconciler import Reconciler

pytestmark = pytest.mark.integration
ADMIN = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
MODEL = "gpt-x"
CHAT = "/v1/chat/completions"
CHANNEL_SECRET = "upstream-contract-fixture-key"
SSE = make_sse_stream(["word"], prompt_tokens=3)


async def pricing(gw: Gateway, multiplier: int) -> None:
    response = await gw.client.put(
        f"/admin/pricings/{MODEL}",
        headers=ADMIN,
        json={
            "input_micros_per_1m": multiplier * 1_000_000,
            "output_micros_per_1m": multiplier * 1_000_000,
            "default_max_tokens": 100,
        },
    )
    response.raise_for_status()


async def recharge(gw: Gateway, tid: int, amount: int, key: str) -> None:
    response = await gw.client.post(
        f"/admin/tenants/{tid}/recharges",
        headers={**ADMIN, "Idempotency-Key": key},
        json={"amount_micros": amount},
    )
    response.raise_for_status()


async def account(gw: Gateway, amount: int) -> tuple[int, dict[str, str]]:
    async def create(path: str, body: dict[str, Any]) -> dict[str, Any]:
        response = await gw.client.post(path, json=body, headers=ADMIN)
        response.raise_for_status()
        return dict(response.json())

    tenant = await create("/admin/tenants", {"name": "contract", "concurrency_limit": 100})
    tid = int(tenant["id"])
    key = await create(
        f"/admin/tenants/{tid}/api-keys",
        {
            "name": "contract",
            "rpm_limit": 10000,
            "tpm_limit": 1000000,
        },
    )
    channel = await create(
        "/admin/channels",
        {
            "name": "local",
            "provider_type": "openai_compat",
            "base_url": gw.upstream.base_url,
            "api_key": CHANNEL_SECRET,
        },
    )
    response = await gw.client.put(
        f"/admin/channels/{channel['id']}/models",
        headers=ADMIN,
        json=[{"logical_model": MODEL, "upstream_model": MODEL}],
    )
    response.raise_for_status()
    await pricing(gw, 1)
    await recharge(gw, tid, amount, "initial")
    return tid, {"Authorization": f"Bearer {key['key']}"}


def consumer(gw: Gateway, name: str = "reader") -> BillingConsumer:
    return BillingConsumer(
        gw.app.state.mysql_sessionmaker,
        gw.app.state.redis,
        gw.settings.model_copy(update={"billing_claim_idle_ms": 0}),
        consumer_name=name,
    )


async def check_books(
    gw: Gateway, tid: int, credit: int, costs: list[int], limit: int, recharge_count: int = 1
) -> None:
    redis = gw.app.state.redis
    path = f"/admin/tenants/{tid}"
    balance = credit - sum(costs)
    assert int(await redis.get(f"quota:balance:{tid}")) == balance >= 0
    tenant = (await gw.client.get(path, headers=ADMIN)).raise_for_status().json()
    assert tenant["balance_micros"] == balance
    assert tenant["total_recharged_micros"] == credit
    assert await redis.zcard("quota:inflight_zset") == await redis.zcard(f"conc:tenant:{tid}") == 0
    assert await redis.xlen("stream:billing_dlq") == 0
    stats = await Reconciler(gw.app.state.mysql_sessionmaker, redis, gw.settings).run_once()
    assert stats.lock_acquired and stats.tenants_checked == 1
    assert stats.tenants_repaired == stats.cas_aborts == 0
    params = {"limit": limit}
    rows: list[dict[str, Any]] = []
    while True:
        page = (
            (await gw.client.get(path + "/ledgers", params=params, headers=ADMIN))
            .raise_for_status()
            .json()
        )
        for row in page["items"]:
            assert not rows or rows[-1]["id"] > row["id"]
            rows.append(row)
        if not page["has_more"]:
            assert page["next_cursor"] is None
            break
        assert len(page["items"]) == limit and page["next_cursor"] == rows[-1]["id"]
        params["cursor"] = page["next_cursor"]
    charges = [r for r in rows if r["change_type"] == "CONSUME"]
    assert sorted(r["amount_micros"] for r in charges) == sorted(costs)
    assert len({UUID(r["request_id"].removeprefix("consume:")) for r in charges}) == len(costs)
    assert all(r["request_id"].startswith("consume:") for r in charges)
    credits = [r for r in rows if r["change_type"] == "RECHARGE"]
    assert sum(r["amount_micros"] for r in credits) == credit
    assert len(credits) == recharge_count
    for row in rows:
        assert row["balance_after_micros"] == balance
        assert row["change_type"] in {"CONSUME", "RECHARGE"}
        balance += row["amount_micros"] * (1 if row["change_type"] == "CONSUME" else -1)
    assert balance == 0


async def wait_inflight(gw: Gateway) -> str:
    async with asyncio.timeout(5):
        while True:
            members = await gw.app.state.redis.zrange("quota:inflight_zset", 0, -1)
            if members:
                return str(members[0])
            await asyncio.sleep(0.005)


async def test_one_funded_stream_full_accounting(gateway: Gateway) -> None:
    body = chat_body(stream=True, max_tokens=100)
    credit = 100 + await estimate_prompt_tokens([{"role": "user", "content": "hello"}])
    tid, headers = await account(gateway, credit)
    gateway.upstream.behavior = Behavior(pieces=[SSE], first_chunk_delay=0.8)
    requests = asyncio.gather(
        *(gateway.client.post(CHAT, headers=headers, json=body) for _ in range(50))
    )
    redis = gateway.app.state.redis
    try:
        rid = await wait_inflight(gateway)
        observed_frozen = False
        while not requests.done():
            async with redis.pipeline(transaction=True) as pipe:
                pipe.get(f"quota:balance:{tid}").hget(f"quota:reservation:{rid}", "max_freeze")
                pipe.xrange("stream:billing_ledger")
                available, frozen, entries = await pipe.execute()
            observed_frozen |= frozen is not None
            pending_cost = sum(int(fields["amount_micros"]) for _, fields in entries)
            assert int(available) >= 0
            assert credit - pending_cost == int(available) + int(frozen or 0)
            await asyncio.sleep(0.005)
        assert observed_frozen
    finally:
        replies = await requests
    assert [r.content for r in replies if r.status_code == 200] == [SSE]
    assert (
        sum(
            r.status_code == 402 and r.json()["error"]["code"] == "insufficient_quota"
            for r in replies
        )
        == 49
    )
    worker = consumer(gateway)
    await worker.ensure_group()
    assert (await worker.read_and_process_once(block_ms=100)).persisted == 1
    await check_books(gateway, tid, credit, [4], 1)


async def test_trace_reuse_preserves_independent_ledger_rows(gateway: Gateway) -> None:
    tid, headers = await account(gateway, 1000)
    gateway.upstream.behavior = Behavior(pieces=[SSE])
    for _ in range(3):
        response = await gateway.client.post(
            CHAT,
            json=chat_body(stream=True, max_tokens=100),
            headers={**headers, "X-Request-ID": f"recharge:{tid}:initial"},
        )
        assert response.status_code == 200 and response.content == SSE
    worker = consumer(gateway)
    await worker.ensure_group()
    assert (await worker.read_and_process_once(block_ms=100)).persisted == 3
    await check_books(gateway, tid, 1000, [4, 4, 4], 1)


async def test_price_update_during_stream(gateway: Gateway) -> None:
    tid, headers = await account(gateway, 1000)
    gateway.upstream.behavior = Behavior(pieces=[SSE], first_chunk_delay=0.8)
    body = chat_body(stream=True, max_tokens=100)
    request = asyncio.create_task(gateway.client.post(CHAT, headers=headers, json=body))
    try:
        rid = await wait_inflight(gateway)
        await pricing(gateway, 100)
        assert await gateway.app.state.redis.exists(f"quota:reservation:{rid}")
    finally:
        first = await request
    assert first.status_code == 200 and first.content == SSE
    second = await gateway.client.post(CHAT, headers=headers, json=body)
    assert second.status_code == 402
    worker = consumer(gateway)
    await worker.ensure_group()
    assert (await worker.read_and_process_once(block_ms=100)).persisted == 1
    await check_books(gateway, tid, 1000, [4], 1)


@pytest.mark.parametrize("first", ["settle", "reclaim"])
async def test_settlement_and_recovery_once(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    tid, headers = await account(gateway, 1000)
    redis = gateway.app.state.redis
    registry = gateway.app.state.quota_manager.registry
    run = registry.run
    barrier = asyncio.Barrier(2)
    finished = asyncio.Event()
    arrived = asyncio.Event()
    gateway.upstream.behavior = Behavior(pieces=[SSE])

    async def schedule(name: str, keys: Any = (), args: Any = ()) -> Any:
        operation = next((op for op in ("settle", "reclaim") if f"quota_{op}" in name), None)
        if operation is None:
            return await run(name, keys=keys, args=args)
        arrived.set()
        async with asyncio.timeout(8):
            await barrier.wait()
            if operation != first:
                await finished.wait()
            result = await run(name, keys=keys, args=args)
            if operation == first:
                finished.set()
            return result

    monkeypatch.setattr(registry, "run", schedule)
    request = asyncio.create_task(
        gateway.client.post(CHAT, headers=headers, json=chat_body(stream=True, max_tokens=100))
    )
    try:
        await asyncio.wait_for(arrived.wait(), 6)
        rid = await wait_inflight(gateway)
        reservation = await redis.hgetall(f"quota:reservation:{rid}")
        bucket = f"rl:tpm:{reservation['api_key_id']}"
        # 预留足够桶空间，让重复回补可观测。
        await redis.hset(bucket, "tokens", 0)
        await redis.zadd("quota:inflight_zset", {rid: 0})
        reconciler = Reconciler(gateway.app.state.mysql_sessionmaker, redis, gateway.settings)
        stats, resp = await asyncio.gather(reconciler.run_once(), request)
        assert resp.content == SSE
    finally:
        await asyncio.gather(request, return_exceptions=True)
    assert stats.reservations_reclaimed == int(first == "reclaim")
    assert stats.tenants_repaired == 0
    cost = 4 if first == "settle" else 0
    assert float(await redis.hget(bucket, "tokens")) == int(reservation["est_tokens"]) - cost
    assert not await redis.exists(f"quota:reservation:{rid}")
    assert await redis.xlen("stream:request_logs") == int(first == "settle")
    worker = consumer(gateway)
    await worker.ensure_group()
    assert (await worker.read_and_process_once(block_ms=10)).persisted == int(cost > 0)
    await check_books(gateway, tid, 1000, [cost] if cost else [], 1)


def behavior(mode: str) -> Behavior:
    partial = sse_event(make_chunk("word"))
    return {
        "normal": Behavior(pieces=[SSE]),
        "disconnect": Behavior(pieces=[partial], hang_after_pieces=True),
        "aborted": Behavior(pieces=[partial], close_after_pieces=1),
        "limited": Behavior(status=429, body=b"busy"),
        "error": Behavior(status=500, body=b"error"),
        "json": Behavior(
            content_type="application/json",
            body=b'{"choices":[{"index":0,"message":{"role":"assistant","content":"word"}}]}',
        ),
    }[mode]


async def invoke(gw: Gateway, headers: dict[str, str], mode: str) -> None:
    body = chat_body(
        stream=mode != "json",
        max_tokens=100,
        messages=[{"role": "user", "content": "private-contract-message-" + mode}],
    )
    async with gw.client.stream(
        "POST", CHAT, json=body, headers={**headers, "X-Request-ID": mode}
    ) as resp:
        assert resp.status_code == {"limited": 429, "error": 502}.get(mode, 200)
        if mode == "disconnect":
            async for piece in resp.aiter_bytes():
                if b"word" in piece:
                    return
            pytest.fail("未收到首个内容块")
        await resp.aread()


async def audit_entries(gw: Gateway, count: int) -> list[dict[str, str]]:
    async with asyncio.timeout(5):
        while True:
            entries = await gw.app.state.redis.xrange("stream:request_logs")
            if len(entries) >= count:
                assert len(entries) == count
                return [dict(fields) for _, fields in entries]
            await asyncio.sleep(0.01)


@pytest.mark.parametrize(
    "mode,source,outcome",
    [
        ("normal", "upstream", "completed"),
        ("disconnect", "estimated", "client_disconnected"),
        ("error", "none", "upstream_error"),
    ],
)
async def test_audit_contract(gateway: Gateway, mode: str, source: str, outcome: str) -> None:
    tid, headers = await account(gateway, 1000)
    gateway.upstream.behavior = behavior(mode)
    await invoke(gateway, headers, mode)
    (entry,) = await audit_entries(gateway, 1)
    assert set(entry) == set(
        "request_id internal_request_id tenant_id api_key_id model channel_id prompt_tokens "
        "completion_tokens usage_source cost_micros ttft_ms latency_ms is_stream fallback_count "
        "status_code outcome created_at_ms".split()
    )
    assert entry["request_id"] == mode and UUID(entry["internal_request_id"]).version == 4
    assert int(entry["tenant_id"]) == tid and entry["model"] == MODEL
    assert entry["usage_source"] == source and entry["outcome"] == outcome
    assert entry["is_stream"] == "1" and entry["fallback_count"] == "0"
    for field in ("api_key_id", "channel_id", "created_at_ms"):
        assert int(entry[field]) > 0
    for field in ("latency_ms", "prompt_tokens", "completion_tokens", "cost_micros"):
        assert int(entry[field]) >= 0
    assert entry["ttft_ms"].isdigit() if mode != "error" else entry["ttft_ms"] == ""
    assert (
        int(entry["status_code"])
        in ({"error": {502}, "normal": {200}, "disconnect": {200, 499}}[mode])
    )
    for secret in (
        headers["Authorization"].split()[-1],
        CHANNEL_SECRET,
        "private-contract-message",
    ):
        assert secret not in str(entry)


async def test_mixed_traffic_consumer_takeover(gateway: Gateway) -> None:
    tid, headers = await account(gateway, 10000)
    redis = gateway.app.state.redis

    def select_behavior(req: RecordedRequest) -> Behavior:
        return behavior(req.json()["messages"][0]["content"].rsplit("-", 1)[1])

    gateway.upstream.behavior_factory = select_behavior
    await invoke(gateway, headers, "normal")
    await audit_entries(gateway, 1)

    async def stop_after_read(stream_id: str, fields: dict[str, str]) -> None:
        raise InterruptedError("worker stopped before ACK")

    worker = BillingConsumer(
        gateway.app.state.mysql_sessionmaker,
        redis,
        gateway.settings,
        consumer_name="old",
        on_after_read_hook=stop_after_read,
    )
    await worker.ensure_group()
    # 模拟消费者在读取后、处理前退出，保留真实 PEL。
    with pytest.raises(InterruptedError, match="before ACK"):
        await worker.read_and_process_once(block_ms=100)
    assert (await redis.xpending("stream:billing_ledger", "fluxgate_billing"))["pending"] == 1
    assert await redis.delete(f"quota:balance:{tid}") == 1
    await invoke(gateway, headers, "json")
    replacement = consumer(gateway, "replacement")
    modes = ["normal", "aborted", "disconnect", "limited", "error"]
    claim, *_ = await asyncio.gather(
        replacement.reclaim_pending(),
        *(invoke(gateway, headers, mode) for mode in modes),
        *(recharge(gateway, tid, 50, key) for key in ("one", "two", "one")),
    )
    assert claim is not None and claim.persisted == 1
    logs = await audit_entries(gateway, 7)
    assert sorted(entry["request_id"] for entry in logs) == sorted(["normal", "json", *modes])
    costs = []
    for entry in logs:
        mode = entry["request_id"]
        if mode in {"limited", "error"}:
            assert entry["usage_source"] == "none" and int(entry["cost_micros"]) == 0
            continue
        if mode == "normal":
            assert entry["usage_source"] == "upstream"
            cost = 4
        else:
            assert entry["usage_source"] == "estimated"
            messages = [{"role": "user", "content": "private-contract-message-" + mode}]
            cost = await estimate_prompt_tokens(messages) + await estimate_text_tokens("word")
        assert int(entry["cost_micros"]) == cost
        costs.append(cost)
    assert (await replacement.read_and_process_once(block_ms=50)).persisted == 4
    assert (await redis.xpending("stream:billing_ledger", "fluxgate_billing"))["pending"] == 0
    assert await replacement.trim_stream() == len(costs)
    assert await redis.xlen("stream:billing_ledger") == 0
    await check_books(gateway, tid, 10100, costs, 3, recharge_count=3)
