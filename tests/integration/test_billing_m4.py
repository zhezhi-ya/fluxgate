"""M4 任务 A 真实 MySQL 8.0 + Redis 7 + 真实网关端到端集成测试（资金零超扣门禁）。

覆盖验收门禁：
1. **核心门禁：余额仅够 1 次调用时并发 50 个流式请求**：
   - 恰好 1 个 HTTP 200、49 个 HTTP 402 ``insufficient_quota``；
   - 上游仅收到 1 次请求；
   - 并发执行全过程采样及结束后 ``Redis.balance >= 0``；
   - ``conc:tenant:{tid}`` 归零、``quota:inflight_zset`` 归零、``quota:reservation:*`` 清空；
   - ``stream:billing_ledger`` 恰好 1 条（9 个字段逐一对齐 6.10.3 第 5 条）、
     ``stream:request_logs`` 恰好 1 条（17 个字段逐一对齐 6.10.3 第 6 条）；
   - ``Redis.balance == init_balance - actual_cost``，第 1.3 节核心不变式精确成立！
2. **三类异常结算覆盖**：
   - ① 客户端流中途主动断连（``usage_source="estimated"``，退差价，释放并发槽，写双 Stream）；
   - ② 结算协程遭遇二次 ``CancelledError``（``asyncio.shield`` 保证结算不丢 + 重复调用幂等）；
   - ③ 上游首包前 500/429/超时（``actual_cost=0`` 全额退回，不写 ``stream:billing_ledger``，
     写 ``stream:request_logs``）与首包后中途断流（按已透传文本结算）。
3. **冷启动带锁懒加载 + 并发充值水位去重竞态（强约束 3）**：
   - ① 200 并发冷启动请求仅触发单次 MySQL RR 懒加载（含扣除未落库 Stream 消费与在途预占）；
   - ② 确定性交错：充值先提交 MySQL → 懒加载读取已含该充值的余额与水位写入 Redis →
     充值协程恢复执行 ``incrby_if_exists.lua`` 被水位精准拦截，绝不双倍加款；
   - ③ 乱序新充值：``ledger_id=high`` 先于 ``ledger_id=low`` 到达 Redis，两笔均成功入账不漏加，
     且同 ``ledger_id`` 重复调用被 ``quota:recharge_applied:{id}`` 拦截。
4. **未配置定价 fail-closed 503 + 动态修改定价跨实例即时生效 + 长流续租**。
5. **管理端账单游标分页（``/admin/tenants/{id}/ledgers`` 与 ``/admin/ledgers``）**：
   - 多页遍历无重无漏、按 ``change_type`` / ``tenant_id`` 过滤、未知租户 404、未鉴权 401。
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from dp_gateway import ADMIN_TOKEN, Gateway, chat_body, run_gateway
from dp_gateway import gateway as gateway
from redis.asyncio import Redis
from sqlalchemy import insert

from auth_cache_support import eventually, run_instances
from dataplane_support import (
    Behavior,
    make_chunk,
    make_sse_stream,
    seed_api_key,
    seed_channel,
    seed_pricing,
    seed_tenant,
    split_every,
    sse_event,
    wait_until,
)
from fluxgate.core.auth.key_authenticator import AuthContext
from fluxgate.core.billing.pricing import PricingFact, calc_token_cost_micros
from fluxgate.core.billing.quota_manager import (
    BILLING_LEDGER_STREAM_KEY,
    QUOTA_INFLIGHT_ZSET_KEY,
    QUOTA_RESERVATION_KEY_PREFIX,
    REQUEST_LOGS_STREAM_KEY,
    QuotaManager,
    quota_reservation_key,
)
from fluxgate.core.billing.tokenizer import estimate_prompt_tokens
from fluxgate.core.proxy.sse import Usage
from fluxgate.core.proxy.stream_proxy import Outcome, ResultUsageSource, StreamResult
from fluxgate.core.ratelimit.limiter import Lease
from fluxgate.storage.mysql.models import LedgerChangeType, QuotaLedger
from fluxgate.storage.redis import close_redis, create_redis_client
from fluxgate.storage.redis.balance_sync import (
    incr_balance_if_exists,
    quota_balance_key,
    quota_recharge_applied_key,
    quota_recharge_watermark_key,
    sync_recharge_to_redis,
)

pytestmark = pytest.mark.integration

ADMIN_AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}


@pytest.fixture
async def redis_inspector() -> AsyncIterator[Redis]:
    client = create_redis_client()
    try:
        yield client
    finally:
        await close_redis(client)


async def _wait_settled(redis: Redis, tenant_id: int, timeout: float = 3.0) -> None:
    async def _done() -> bool:
        conc = await redis.zcard(f"conc:tenant:{tenant_id}")
        inflight = await redis.zcard(QUOTA_INFLIGHT_ZSET_KEY)
        return int(conc) == 0 and int(inflight) == 0

    await eventually(_done, timeout=timeout)


async def _xrange_str(redis: Redis, key: str) -> list[tuple[str, dict[str, str]]]:
    raw: Any = await redis.xrange(key, min="-", max="+")
    out: list[tuple[str, dict[str, str]]] = []
    for entry_id, fields in raw or []:
        out.append((str(entry_id), {str(k): str(v) for k, v in (fields or {}).items()}))
    return out


async def _assert_invariant_1_3(
    gw: Gateway,
    redis: Redis,
    tenant_id: int,
    expected_mysql_balance: int,
) -> None:
    """断言 DEV_SPEC 1.3 核心不变式：
    MySQL.balance - sum(Stream 未落库消费) == Redis.balance + sum(在途 reservation 冻结额)。
    """
    _ = gw
    raw_redis_bal = await redis.get(quota_balance_key(tenant_id))
    assert raw_redis_bal is not None
    redis_balance = int(raw_redis_bal)
    assert redis_balance >= 0

    inflight_sum = 0
    async for key in redis.scan_iter(match=f"{QUOTA_RESERVATION_KEY_PREFIX}*"):
        vals: Any = await redis.hmget(key, "tenant_id", "max_freeze")
        tid, mf = vals[0], vals[1]
        if tid == str(tenant_id) and mf is not None:
            inflight_sum += int(mf)

    stream_entries = await _xrange_str(redis, BILLING_LEDGER_STREAM_KEY)
    stream_sum = sum(
        int(fields["amount_micros"])
        for _, fields in stream_entries
        if fields.get("tenant_id") == str(tenant_id)
    )
    assert expected_mysql_balance - stream_sum == redis_balance + inflight_sum


# =================================== 1. 核心门禁：余额仅够 1 次调用时 50 并发流式请求零超扣


async def test_50_concurrent_streams_single_call_balance_zero_overdraft(
    gateway: Gateway,
    redis_inspector: Redis,
) -> None:
    """余额仅够预冻结 1 次请求时并发发起 50 条 SSE 流：仅 1 条 200、49 条 402，全程余额 >= 0。"""
    in_price = 1_000_000  # 1 微元 / Token
    out_price = 2_000_000  # 2 微元 / Token
    max_tokens = 25
    messages = [{"role": "user", "content": "zero overdraft gate test"}]
    prompt_est = await estimate_prompt_tokens(messages)
    max_freeze = calc_token_cost_micros(prompt_est, max_tokens, in_price, out_price)
    # 初始余额大于 1 次 max_freeze、严格小于 2 次 max_freeze
    init_balance = max_freeze + (max_freeze // 2)
    assert max_freeze <= init_balance < 2 * max_freeze

    tenant_id = await seed_tenant(
        gateway.settings,
        concurrency_limit=500,
        balance_micros=init_balance,
    )
    key = await seed_api_key(
        gateway.settings,
        tenant_id,
        rpm_limit=10_000,
        tpm_limit=10_000_000,
    )
    await seed_pricing(
        gateway.settings,
        model_name="gpt-x",
        input_micros_per_1m=in_price,
        output_micros_per_1m=out_price,
        default_max_tokens=100,
    )
    channel_id = await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)

    tokens = ["tok1", " ", "tok2", "!"]
    sse_payload = make_sse_stream(tokens, prompt_tokens=6, include_usage=True)
    gateway.upstream.behavior = Behavior(
        pieces=split_every(sse_payload, 32),
        first_chunk_delay=0.05,
        chunk_interval=0.01,
    )

    # 后台高频采样器：验证整个并发窗口内 Redis 余额永远 >= 0
    stop_sampling = asyncio.Event()
    observed_balances: list[int] = []

    async def _sample_balance() -> None:
        while not stop_sampling.is_set():
            raw = await redis_inspector.get(quota_balance_key(tenant_id))
            if raw is not None:
                val = int(raw)
                observed_balances.append(val)
                assert val >= 0, f"Negative Redis balance observed: {val}"
            await asyncio.sleep(0.002)

    sampler = asyncio.create_task(_sample_balance())
    barrier = asyncio.Barrier(50)
    headers = {"Authorization": f"Bearer {key.raw}"}
    req_body = {"model": "gpt-x", "messages": messages, "stream": True, "max_tokens": max_tokens}

    async def _one_stream(idx: int) -> tuple[int, bytes]:
        await barrier.wait()
        async with gateway.client.stream(
            "POST",
            "/v1/chat/completions",
            json=req_body,
            headers={**headers, "X-Request-ID": f"m4-gate-{idx}"},
        ) as resp:
            data = await resp.aread()
            return resp.status_code, data

    try:
        outcomes = await asyncio.gather(*(_one_stream(i) for i in range(50)))
    finally:
        stop_sampling.set()
        await sampler

    ok_list = [(code, body) for code, body in outcomes if code == 200]
    quota_list = [(code, body) for code, body in outcomes if code == 402]
    assert len(ok_list) == 1, [c for c, _ in outcomes]
    assert len(quota_list) == 49
    assert ok_list[0][1] == sse_payload

    for _, err_bytes in quota_list:
        err_json = httpx.Response(402, content=err_bytes).json()
        assert err_json["error"]["type"] == "insufficient_quota"
        assert err_json["error"]["code"] == "insufficient_quota"

    # 上游仅收到恰好 1 次请求
    assert len(gateway.upstream.requests) == 1
    assert all(b >= 0 for b in observed_balances)

    # 等待异步 shield 收尾完成，验证并发槽、在途索引、预占 Hash 全部归零
    await _wait_settled(redis_inspector, tenant_id)
    leftover_res = [
        k async for k in redis_inspector.scan_iter(match=f"{QUOTA_RESERVATION_KEY_PREFIX}*")
    ]
    assert leftover_res == []

    # 校验实际扣费：upstream usage prompt=6, completion=4 -> actual_cost = 6*1 + 4*2 = 14 微元
    expected_actual_cost = calc_token_cost_micros(6, len(tokens), in_price, out_price)
    assert expected_actual_cost == 14
    final_redis_bal = int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1)
    assert final_redis_bal == init_balance - expected_actual_cost

    # 严格校验 stream:billing_ledger 9 个字段与 stream:request_logs 17 个字段
    billing_msgs = await _xrange_str(redis_inspector, BILLING_LEDGER_STREAM_KEY)
    assert len(billing_msgs) == 1
    _, b_fields = billing_msgs[0]
    assert set(b_fields.keys()) == {
        "request_id",
        "tenant_id",
        "api_key_id",
        "model",
        "amount_micros",
        "prompt_tokens",
        "completion_tokens",
        "usage_source",
        "created_at_ms",
    }
    assert b_fields["request_id"].startswith("consume:")
    internal_id = b_fields["request_id"].removeprefix("consume:")
    assert b_fields["tenant_id"] == str(tenant_id)
    assert b_fields["api_key_id"] == str(key.key_id)
    assert b_fields["model"] == "gpt-x"
    assert b_fields["amount_micros"] == str(expected_actual_cost)
    assert b_fields["prompt_tokens"] == "6"
    assert b_fields["completion_tokens"] == str(len(tokens))
    assert b_fields["usage_source"] == "upstream"
    assert b_fields["created_at_ms"].isdigit()

    log_msgs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
    assert len(log_msgs) == 1
    _, l_fields = log_msgs[0]
    assert set(l_fields.keys()) == {
        "request_id",
        "internal_request_id",
        "tenant_id",
        "api_key_id",
        "model",
        "channel_id",
        "prompt_tokens",
        "completion_tokens",
        "usage_source",
        "cost_micros",
        "ttft_ms",
        "latency_ms",
        "is_stream",
        "fallback_count",
        "status_code",
        "outcome",
        "created_at_ms",
    }
    assert l_fields["internal_request_id"] == internal_id
    assert l_fields["request_id"].startswith("m4-gate-")
    assert l_fields["channel_id"] == str(channel_id)
    assert l_fields["cost_micros"] == str(expected_actual_cost)
    assert l_fields["is_stream"] == "1"
    assert l_fields["fallback_count"] == "0"
    assert l_fields["status_code"] == "200"
    assert l_fields["outcome"] == "completed"
    assert l_fields["ttft_ms"].isdigit()

    await _assert_invariant_1_3(gateway, redis_inspector, tenant_id, init_balance)


# ========================================= 2. 三类异常结算门禁（断连 / 二次取消 / 上游故障）


async def test_three_abnormal_settlement_paths_preserve_invariant(
    gateway: Gateway,
    redis_inspector: Redis,
) -> None:
    init_balance = 1_000_000
    in_price = 1_000_000
    out_price = 2_000_000
    tenant_id = await seed_tenant(
        gateway.settings, concurrency_limit=10, balance_micros=init_balance
    )
    key = await seed_api_key(gateway.settings, tenant_id, rpm_limit=500, tpm_limit=500_000)
    await seed_pricing(
        gateway.settings,
        model_name="gpt-x",
        input_micros_per_1m=in_price,
        output_micros_per_1m=out_price,
        default_max_tokens=200,
    )
    channel_id = await seed_channel(
        gateway.settings, base_url=gateway.upstream.base_url, timeout_ms=300
    )
    headers = {"Authorization": f"Bearer {key.raw}"}

    # --- ③a 首包前 500/429/超时：actual_cost=0 全退，不写 billing_ledger，写 request_logs ---
    for fault_behavior, expected_http in [
        (Behavior(status=500, body=b'{"error":"err"}'), 502),
        (Behavior(status=429, headers={"Retry-After": "1"}, body=b'{"error":"rl"}'), 429),
        (Behavior(hang_before_headers=True), 504),
    ]:
        gateway.upstream.behavior = fault_behavior
        resp = await gateway.client.post(
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=100),
            headers=headers,
        )
        assert resp.status_code == expected_http
        await _wait_settled(redis_inspector, tenant_id)

    assert int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1) == init_balance
    assert await redis_inspector.xlen(BILLING_LEDGER_STREAM_KEY) == 0
    assert await redis_inspector.xlen(REQUEST_LOGS_STREAM_KEY) == 3
    pre_logs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
    assert [f["status_code"] for _, f in pre_logs] == ["502", "429", "504"]
    assert all(
        f["cost_micros"] == "0" and f["usage_source"] == "none" and f["ttft_ms"] == ""
        for _, f in pre_logs
    )

    # --- ① 客户端流式中途主动断连：usage_source="estimated"，退还多余冻结额，写双 Stream ---
    partial_chunks = (
        sse_event(make_chunk(None, role=True))
        + sse_event(make_chunk("hello "))
        + sse_event(make_chunk("stream"))
    )
    gateway.upstream.behavior = Behavior(pieces=[partial_chunks], hang_after_pieces=True)
    async with gateway.client.stream(
        "POST",
        "/v1/chat/completions",
        json=chat_body(stream=True, max_tokens=200),
        headers=headers,
    ) as stream_resp:
        assert stream_resp.status_code == 200
        async for chunk in stream_resp.aiter_bytes():
            if b"stream" in chunk:
                break

    await _wait_settled(redis_inspector, tenant_id)
    billing_after_disc = await _xrange_str(redis_inspector, BILLING_LEDGER_STREAM_KEY)
    assert len(billing_after_disc) == 1
    disc_entry = billing_after_disc[0][1]
    assert disc_entry["usage_source"] == "estimated"
    disc_cost = int(disc_entry["amount_micros"])
    assert 0 < disc_cost < 200 * 2  # 远小于 max_tokens=200 的冻结额，差价已退回
    await _assert_invariant_1_3(gateway, redis_inspector, tenant_id, init_balance)

    # --- ③b 上游首包后中途异常断流（无 usage、无 [DONE]）：按已透传文本 estimated 结算 ---
    gateway.upstream.behavior = Behavior(
        pieces=[sse_event(make_chunk(None, role=True)), sse_event(make_chunk("aborted text"))],
        close_after_pieces=2,
    )
    abort_resp = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(stream=True, max_tokens=200),
        headers=headers,
    )
    assert abort_resp.status_code == 200
    await _wait_settled(redis_inspector, tenant_id)
    billing_after_abort = await _xrange_str(redis_inspector, BILLING_LEDGER_STREAM_KEY)
    assert len(billing_after_abort) == 2
    assert billing_after_abort[1][1]["usage_source"] == "estimated"
    logs_after_abort = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
    assert logs_after_abort[-1][1]["outcome"] == "upstream_aborted"
    await _assert_invariant_1_3(gateway, redis_inspector, tenant_id, init_balance)

    # --- ② 真实 Redis 上结算协程遭遇二次 CancelledError + 重复调用幂等 ---
    qm: QuotaManager = gateway.app.state.quota_manager
    auth_ctx = AuthContext(
        tenant_id=tenant_id,
        api_key_id=key.key_id,
        rpm_limit=500,
        tpm_limit=500_000,
        concurrency_limit=10,
    )
    pricing_fact = PricingFact("gpt-x", in_price, out_price, 200)
    res = await qm.prefreeze(
        auth=auth_ctx,
        internal_request_id="double-cancel-it-1",
        request_id="trace-dc-1",
        model="gpt-x",
        pricing=pricing_fact,
        prompt_tokens_est=8,
        effective_max_tokens=100,
        est_tokens=108,
        lease=Lease.noop(108),
        channel_id=channel_id,
        is_stream=True,
    )

    entered_eval = asyncio.Event()
    release_eval = asyncio.Event()
    orig_run = qm.registry.run

    async def delayed_run(name: str, keys: Any = (), args: Any = ()) -> Any:
        if "settle" in name:
            entered_eval.set()
            await release_eval.wait()
        return await orig_run(name, keys=keys, args=args)

    qm.registry.run = delayed_run  # type: ignore[method-assign]
    try:
        fake_res = StreamResult(
            outcome=Outcome.COMPLETED,
            status=200,
            usage=Usage(8, 12, 20),
            usage_source=ResultUsageSource.UPSTREAM,
            output_text_len=10,
            ttft_ms=10,
            latency_ms=30,
        )
        t1 = asyncio.create_task(qm.settle_for_result(res, fake_res))
        await asyncio.wait_for(entered_eval.wait(), timeout=2.0)
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1

        t2 = asyncio.create_task(qm.settle_for_result(res, fake_res))
        await asyncio.sleep(0)
        t2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t2

        release_eval.set()
        await qm.aclose()
    finally:
        qm.registry.run = orig_run  # type: ignore[method-assign]

    # 再次重复调用 quota_settle.lua：返回 applied=False，绝不二次退款或写重复账单
    bal_before_dup = int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1)
    stream_len_before_dup = await redis_inspector.xlen(BILLING_LEDGER_STREAM_KEY)
    dup_outcome = await qm.settle_for_result(res, fake_res)
    assert dup_outcome.applied is False
    assert dup_outcome.actual_cost == 0
    assert int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1) == bal_before_dup
    assert await redis_inspector.xlen(BILLING_LEDGER_STREAM_KEY) == stream_len_before_dup
    await _assert_invariant_1_3(gateway, redis_inspector, tenant_id, init_balance)


# ======================================= 3. 冷启动懒加载 + 并发充值水位防双倍加款与乱序入账


async def test_cold_start_200_concurrent_lazy_init_deducts_unpersisted_and_inflight(
    gateway: Gateway,
    redis_inspector: Redis,
) -> None:
    """200 并发冷启动仅执行 1 次 MySQL 懒加载，且精确扣除未落库 Stream 消费与在途预占。"""
    mysql_balance = 10_000_000
    tenant_id = await seed_tenant(
        gateway.settings, concurrency_limit=1000, balance_micros=mysql_balance
    )
    key = await seed_api_key(gateway.settings, tenant_id, rpm_limit=100_000, tpm_limit=100_000_000)
    await seed_pricing(
        gateway.settings,
        model_name="gpt-x",
        input_micros_per_1m=100_000,
        output_micros_per_1m=200_000,
        default_max_tokens=64,
    )
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)

    # 构造冷启动（如 Redis 驱逐了 quota:balance:{tid}）时仍残留在 Redis 中的：
    # 1) 1 条已落库消费（500 微元，不应重复扣）+ 1 条未落库消费（700 微元，应扣除）；
    # 2) 1 个在途 reservation（300 微元，应扣除）。
    async with gateway.app.state.mysql_sessionmaker() as session:
        session.add(
            QuotaLedger(
                request_id="consume:already-persisted",
                tenant_id=tenant_id,
                change_type=LedgerChangeType.CONSUME.value,
                amount_micros=500,
                balance_after_micros=mysql_balance,
                created_at=datetime.now(UTC),
            )
        )
        await session.commit()

    await redis_inspector.xadd(
        BILLING_LEDGER_STREAM_KEY,
        {
            "request_id": "consume:already-persisted",
            "tenant_id": str(tenant_id),
            "api_key_id": str(key.key_id),
            "model": "gpt-x",
            "amount_micros": "500",
            "prompt_tokens": "1",
            "completion_tokens": "1",
            "usage_source": "upstream",
            "created_at_ms": "1700000000000",
        },
    )
    await redis_inspector.xadd(
        BILLING_LEDGER_STREAM_KEY,
        {
            "request_id": "consume:unpersisted-1",
            "tenant_id": str(tenant_id),
            "api_key_id": str(key.key_id),
            "model": "gpt-x",
            "amount_micros": "700",
            "prompt_tokens": "1",
            "completion_tokens": "1",
            "usage_source": "upstream",
            "created_at_ms": "1700000000001",
        },
    )
    await redis_inspector.hset(
        quota_reservation_key("existing-inflight-1"),
        mapping={
            "tenant_id": str(tenant_id),
            "api_key_id": str(key.key_id),
            "model": "gpt-x",
            "max_freeze": "300",
            "est_tokens": "10",
            "tpm_limit": "100000",
            "created_at_ms": "1700000000002",
        },
    )
    await redis_inspector.zadd(QUOTA_INFLIGHT_ZSET_KEY, {"existing-inflight-1": 4_102_444_800_000})
    await redis_inspector.delete(quota_balance_key(tenant_id))

    gateway.upstream.behavior = Behavior(
        body=b'{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}'
    )
    qm: QuotaManager = gateway.app.state.quota_manager
    lookups_before = qm.stats.mysql_init_lookup
    headers = {"Authorization": f"Bearer {key.raw}"}

    resps = await asyncio.gather(
        *(
            gateway.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=False, max_tokens=32),
                headers=headers,
            )
            for _ in range(200)
        )
    )
    assert [r.status_code for r in resps] == [200] * 200
    assert qm.stats.mysql_init_lookup - lookups_before == 1

    await wait_until(
        lambda: len(gateway.logs.records) >= 200,
        timeout=5.0,
    )
    # 清理手工注入的在途预占前先验证 1.3 不变式（注意已落库的 500 不属于未落库消费）
    raw_bal = int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1)
    stream_entries = await _xrange_str(redis_inspector, BILLING_LEDGER_STREAM_KEY)
    unpersisted_sum = sum(
        int(f["amount_micros"])
        for _, f in stream_entries
        if f.get("tenant_id") == str(tenant_id)
        and f.get("request_id") != "consume:already-persisted"
    )
    assert mysql_balance - unpersisted_sum == raw_bal + 300


async def test_recharge_watermark_blocks_double_credit_and_allows_out_of_order_recharges(
    gateway: Gateway,
    redis_inspector: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """强约束 3 确定性验证：
    1) 充值先提交 MySQL → 懒加载读新余额写入水位 → 充值恢复调 Lua 被水位拦截不双倍加款；
    2) 两笔新充值 ledger_id=high 先于 ledger_id=low 乱序到达 Redis，两笔均成功入账且去重。
    """
    from fluxgate.api.admin import tenants as admin_tenants_module

    # 通过管理端创建租户（初始余额 0）
    create_resp = await gateway.client.post(
        "/admin/tenants",
        json={"name": "watermark-race-tenant", "concurrency_limit": 20},
        headers=ADMIN_AUTH,
    )
    assert create_resp.status_code == 201
    tenant_id = int(create_resp.json()["id"])
    key = await seed_api_key(gateway.settings, tenant_id)
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)

    # --- 场景 ②：确定性交错（MySQL 已提交充值 -> 懒加载先初始化 -> 充值同步后到） ---
    recharge_committed = asyncio.Event()
    allow_redis_sync = asyncio.Event()

    async def intercept_sync(
        redis_client: Redis | None,
        tid: int,
        amount_micros: int,
        *,
        ledger_id: int = 0,
        applied_ttl_seconds: int = 600,
    ) -> bool:
        recharge_committed.set()
        await allow_redis_sync.wait()
        return await sync_recharge_to_redis(
            redis_client,
            tid,
            amount_micros,
            ledger_id=ledger_id,
            applied_ttl_seconds=applied_ttl_seconds,
        )

    monkeypatch.setattr(admin_tenants_module, "sync_recharge_to_redis", intercept_sync)

    recharge_task = asyncio.create_task(
        gateway.client.post(
            f"/admin/tenants/{tenant_id}/recharges",
            json={"amount_micros": 5_000_000},
            headers={**ADMIN_AUTH, "Idempotency-Key": "race-wm-1"},
        )
    )
    await asyncio.wait_for(recharge_committed.wait(), timeout=3.0)
    # 此时 MySQL 已提交 balance=5_000_000，但 Redis 尚未写入 quota:balance:{tid}
    assert await redis_inspector.exists(quota_balance_key(tenant_id)) == 0

    # 触发 QuotaManager 冷启动懒加载（读取到 5_000_000 与 watermark = ledger_id_1）
    qm: QuotaManager = gateway.app.state.quota_manager
    await qm._ensure_balance_initialized(tenant_id)
    assert await redis_inspector.get(quota_balance_key(tenant_id)) == "5000000"
    wm_after_init = int(await redis_inspector.get(quota_recharge_watermark_key(tenant_id)) or 0)
    assert wm_after_init >= 1

    # 放行充值协程调用 incrby_if_exists.lua -> 被 watermark 拦截，余额保持 5_000_000
    allow_redis_sync.set()
    r1_resp = await recharge_task
    assert r1_resp.status_code == 201
    assert int(r1_resp.json()["ledger_id"]) == wm_after_init
    assert await redis_inspector.get(quota_balance_key(tenant_id)) == "5000000"

    # --- 场景 ③：两笔新充值乱序到达 Redis（ledger_id 较大者先到，较小者后到） ---
    captured_syncs: list[tuple[int, int]] = []

    async def capture_only_sync(
        _redis_client: Redis | None,
        _tid: int,
        amount_micros: int,
        *,
        ledger_id: int = 0,
        applied_ttl_seconds: int = 600,
    ) -> bool:
        _ = applied_ttl_seconds
        captured_syncs.append((ledger_id, amount_micros))
        return True

    monkeypatch.setattr(admin_tenants_module, "sync_recharge_to_redis", capture_only_sync)

    r_low = await gateway.client.post(
        f"/admin/tenants/{tenant_id}/recharges",
        json={"amount_micros": 1_200_000},
        headers={**ADMIN_AUTH, "Idempotency-Key": "ooo-low"},
    )
    r_high = await gateway.client.post(
        f"/admin/tenants/{tenant_id}/recharges",
        json={"amount_micros": 2_300_000},
        headers={**ADMIN_AUTH, "Idempotency-Key": "ooo-high"},
    )
    assert r_low.status_code == 201 and r_high.status_code == 201
    (lid_low, amt_low), (lid_high, amt_high) = captured_syncs
    assert lid_high > lid_low > wm_after_init

    # 故意先将 lid_high 同步到 Redis，再同步 lid_low
    bal_after_high = await incr_balance_if_exists(
        redis_inspector, tenant_id, amt_high, ledger_id=lid_high
    )
    assert bal_after_high == 5_000_000 + 2_300_000
    assert await redis_inspector.ttl(quota_recharge_applied_key(lid_high)) > 0

    bal_after_low = await incr_balance_if_exists(
        redis_inspector, tenant_id, amt_low, ledger_id=lid_low
    )
    assert bal_after_low == 5_000_000 + 2_300_000 + 1_200_000

    # 重复投递 lid_high / lid_low 均被 quota:recharge_applied:{id} 拦截，不重复加款
    assert (
        await incr_balance_if_exists(redis_inspector, tenant_id, amt_high, ledger_id=lid_high)
        == 8_500_000
    )
    assert (
        await incr_balance_if_exists(redis_inspector, tenant_id, amt_low, ledger_id=lid_low)
        == 8_500_000
    )

    detail = (await gateway.client.get(f"/admin/tenants/{tenant_id}", headers=ADMIN_AUTH)).json()
    assert detail["balance_micros"] == 8_500_000
    _ = key


# ===================== 4. 未配置定价 fail-closed 503 + 动态修改定价即时生效 + 长流续租


async def test_unconfigured_pricing_503_and_dynamic_pricing_pubsub_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """跨两实例验证：未配定价 503 → PUT 定价立即 200 → 改价后跨实例即时按新价扣费。"""
    from dataplane_support import FakeUpstream

    upstream = FakeUpstream()
    await upstream.start()
    try:
        upstream.behavior = Behavior(
            body=b'{"id":"p1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}'
        )
        async with run_instances(monkeypatch, count=2, l1_ttl=30) as (inst_a, inst_b):
            tenant_id = await seed_tenant(
                inst_a.app.state.limiter.settings,
                balance_micros=10_000_000,
            )
            key = await seed_api_key(inst_a.app.state.limiter.settings, tenant_id)
            # 显式关闭默认测试定价播种：渠道存在但无定价
            await seed_channel(
                inst_a.app.state.limiter.settings,
                base_url=upstream.base_url,
                mappings=[("dyn-model", "mock-dyn")],
                seed_default_pricing=False,
            )
            auth_hdr = {"Authorization": f"Bearer {key.raw}"}

            # 1) 实例 B 访问未定价模型 -> 503 pricing_not_configured（写入 B 的负缓存）
            r_503 = await inst_b.api.post(
                "/v1/chat/completions",
                json=chat_body("dyn-model", max_tokens=20),
                headers=auth_hdr,
            )
            assert r_503.status_code == 503
            assert r_503.json()["error"]["code"] == "pricing_not_configured"
            assert upstream.requests == []
            assert await inst_a.redis.zcard(f"conc:tenant:{tenant_id}") == 0

            # 2) 在实例 A 执行 PUT /admin/pricings/dyn-model -> Pub/Sub 广播清 B 的 L1 负缓存
            put_v1 = await inst_a.admin.put(
                "/admin/pricings/dyn-model",
                json={
                    "input_micros_per_1m": 1_000_000,
                    "output_micros_per_1m": 2_000_000,
                    "default_max_tokens": 100,
                },
            )
            assert put_v1.status_code == 200

            async def _b_now_200() -> bool:
                r = await inst_b.api.post(
                    "/v1/chat/completions",
                    json=chat_body("dyn-model", max_tokens=50),
                    headers=auth_hdr,
                )
                return r.status_code == 200

            assert await eventually(_b_now_200, timeout=5.5) < 5.0
            await _wait_settled(inst_a.redis, tenant_id)
            # max_tokens=50 -> max_freeze=108 >= raw_cost(50)；usage=(10, 20) -> cost_v1 = 50 微元
            bal_after_v1 = int(await inst_a.redis.get(quota_balance_key(tenant_id)) or -1)
            assert bal_after_v1 == 10_000_000 - 50

            # 3) 在实例 A 动态上调单价 10 倍 -> B 远在 30s L1 TTL 之前立即按新单价 500 微元扣费
            applied_before = inst_b.listener.messages_applied
            put_v2 = await inst_a.admin.put(
                "/admin/pricings/dyn-model",
                json={
                    "input_micros_per_1m": 10_000_000,
                    "output_micros_per_1m": 20_000_000,
                    "default_max_tokens": 100,
                },
            )
            assert put_v2.status_code == 200
            await eventually(
                lambda: _async_bool(inst_b.listener.messages_applied > applied_before),
                timeout=2.0,
            )

            r_v2 = await inst_b.api.post(
                "/v1/chat/completions",
                json=chat_body("dyn-model", max_tokens=50),
                headers=auth_hdr,
            )
            assert r_v2.status_code == 200
            await _wait_settled(inst_a.redis, tenant_id)
            bal_after_v2 = int(await inst_a.redis.get(quota_balance_key(tenant_id)) or -1)
            assert bal_after_v2 == bal_after_v1 - 500
    finally:
        await upstream.stop()


async def _async_bool(val: bool) -> bool:
    return val


async def test_long_stream_renews_inflight_zset_score_via_quota_renew_lua(
    monkeypatch: pytest.MonkeyPatch,
    redis_inspector: Redis,
    _schema: None,
) -> None:
    """流式期间伴随任务同时调用 quota_renew.lua 推进 quota:inflight_zset 过期分数。"""
    async with run_gateway(
        monkeypatch,
        env={
            "CONCURRENCY_LEASE_TTL_SECONDS": "3",
            "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS": "1",
            "QUOTA_RESERVATION_TTL_SECONDS": "4",
        },
    ) as gw:
        tenant_id = await seed_tenant(gw.settings)
        key = await seed_api_key(gw.settings, tenant_id)
        await seed_channel(gw.settings, base_url=gw.upstream.base_url)
        gw.upstream.behavior = Behavior(
            endless_event=sse_event(make_chunk("tok", role=True)),
            chunk_interval=0.05,
        )

        async with gw.client.stream(
            "POST",
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=16),
            headers={"Authorization": f"Bearer {key.raw}"},
        ) as resp:
            assert resp.status_code == 200
            aiter = resp.aiter_bytes()
            await anext(aiter)
            zset_items: Any = await redis_inspector.zrange(
                QUOTA_INFLIGHT_ZSET_KEY, 0, -1, withscores=True
            )
            member, initial_score = str(zset_items[0][0]), float(zset_items[0][1])

            async def _score_advanced() -> bool:
                cur = await redis_inspector.zscore(QUOTA_INFLIGHT_ZSET_KEY, member)
                return cur is not None and float(cur) > initial_score

            await eventually(_score_advanced, timeout=2.5)

        await _wait_settled(redis_inspector, tenant_id)


# ============================================ 5. 管理端账单流水游标分页与过滤/鉴权校验


async def test_admin_ledgers_cursor_pagination_filters_404_and_401(
    gateway: Gateway,
) -> None:
    t1 = await seed_tenant(gateway.settings, name="ledger-t1", balance_micros=0)
    t2 = await seed_tenant(gateway.settings, name="ledger-t2", balance_micros=0)

    # 写入 7 条混合租户、混合类型（RECHARGE / CONSUME / ADJUST）的账单流水
    now = datetime.now(UTC)
    specs = [
        (t1, LedgerChangeType.RECHARGE.value, 1_000, 1_000, "recharge:t1:1"),
        (t1, LedgerChangeType.CONSUME.value, 200, 800, "consume:req-1"),
        (t2, LedgerChangeType.RECHARGE.value, 5_000, 5_000, "recharge:t2:1"),
        (t1, LedgerChangeType.CONSUME.value, 300, 500, "consume:req-2"),
        (t1, LedgerChangeType.ADJUST.value, 100, 600, "adjust:t1:1"),
        (t2, LedgerChangeType.CONSUME.value, 400, 4_600, "consume:req-3"),
        (t1, LedgerChangeType.RECHARGE.value, 2_000, 2_600, "recharge:t1:2"),
    ]
    inserted_ids: list[int] = []
    async with gateway.app.state.mysql_sessionmaker() as session:
        for tid, ctype, amt, bal_after, req_id in specs:
            res = await session.execute(
                insert(QuotaLedger).values(
                    request_id=req_id,
                    tenant_id=tid,
                    change_type=ctype,
                    amount_micros=amt,
                    balance_after_micros=bal_after,
                    created_at=now,
                )
            )
            pk = res.inserted_primary_key
            assert pk is not None
            inserted_ids.append(int(pk[0]))
        await session.commit()

    # 1) 全局 GET /admin/ledgers 多页游标遍历（limit=3 -> 3 + 3 + 1 共 7 条，严格降序无重无漏）
    all_seen: list[int] = []
    cursor: int | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 3}
        if cursor is not None:
            params["cursor"] = cursor
        r = await gateway.client.get("/admin/ledgers", params=params, headers=ADMIN_AUTH)
        assert r.status_code == 200, r.text
        body = r.json()
        pages += 1
        all_seen.extend(item["id"] for item in body["items"])
        cursor = body["next_cursor"]
        if not body["has_more"]:
            assert cursor is None
            break
        assert cursor == body["items"][-1]["id"]

    assert pages == 3
    assert all_seen == sorted(inserted_ids, reverse=True)

    # 2) 指定租户 GET /admin/tenants/{t1}/ledgers + change_type 过滤
    t1_expected = sorted(
        [lid for lid, (tid, *_) in zip(inserted_ids, specs, strict=True) if tid == t1],
        reverse=True,
    )
    t1_seen: list[int] = []
    cursor = None
    while True:
        params = {"limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        r = await gateway.client.get(
            f"/admin/tenants/{t1}/ledgers", params=params, headers=ADMIN_AUTH
        )
        assert r.status_code == 200
        body = r.json()
        t1_seen.extend(item["id"] for item in body["items"])
        cursor = body["next_cursor"]
        if not body["has_more"]:
            break
    assert t1_seen == t1_expected

    t1_consumes = (
        await gateway.client.get(
            f"/admin/tenants/{t1}/ledgers",
            params={"change_type": "CONSUME"},
            headers=ADMIN_AUTH,
        )
    ).json()
    assert [i["request_id"] for i in t1_consumes["items"]] == ["consume:req-2", "consume:req-1"]

    global_t2_recharges = (
        await gateway.client.get(
            "/admin/ledgers",
            params={"tenant_id": t2, "change_type": "RECHARGE"},
            headers=ADMIN_AUTH,
        )
    ).json()
    assert [i["request_id"] for i in global_t2_recharges["items"]] == ["recharge:t2:1"]

    # 3) 未知租户返回 404
    r_404 = await gateway.client.get("/admin/tenants/999999/ledgers", headers=ADMIN_AUTH)
    assert r_404.status_code == 404
    assert r_404.json()["error"]["code"] == "not_found"

    # 4) 未携带或错误管理员凭据返回 401
    for path in (f"/admin/tenants/{t1}/ledgers", "/admin/ledgers"):
        r_unauth = await gateway.client.get(path)
        assert r_unauth.status_code == 401
        r_wrong = await gateway.client.get(path, headers={"Authorization": "Bearer wrong"})
        assert r_wrong.status_code == 401

    # 5) 非法查询参数返回 422
    for bad_params in (
        {"limit": 0},
        {"limit": 101},
        {"cursor": 0},
        {"change_type": "REFUND"},
    ):
        assert (
            await gateway.client.get("/admin/ledgers", params=bad_params, headers=ADMIN_AUTH)
        ).status_code == 422
        assert (
            await gateway.client.get(
                f"/admin/tenants/{t1}/ledgers", params=bad_params, headers=ADMIN_AUTH
            )
        ).status_code == 422


# ==================================== 6. Lua 脚本参数边界、幂等门控与整机 Redis 故障 503


async def test_lua_scripts_argv_validation_and_whole_gateway_redis_down_503(
    monkeypatch: pytest.MonkeyPatch,
    redis_inspector: Redis,
    _schema: None,
) -> None:
    from redis.exceptions import ResponseError

    from fluxgate.storage.redis.lua_registry import get_lua_registry

    registry = get_lua_registry(redis_inspector)

    # 1) quota_init_balance.lua：仅首次写入，第二次返回 0；水位单调不减；非法参数报 ResponseError
    bal_k = quota_balance_key(888_001)
    wm_k = quota_recharge_watermark_key(888_001)
    await redis_inspector.delete(bal_k, wm_k)
    await redis_inspector.set(wm_k, "15")
    # 即使传入较旧的 max_recharge_id=3，已有更高水位 15 绝不被回退
    assert await registry.run("quota_init_balance", keys=[bal_k, wm_k], args=[500, 3]) == 1
    assert await redis_inspector.get(bal_k) == "500"
    assert await redis_inspector.get(wm_k) == "15"
    # 再次删除余额并传入更高水位 28 -> 正常推进至 28
    await redis_inspector.delete(bal_k)
    assert await registry.run("quota_init_balance", keys=[bal_k, wm_k], args=[500, 28]) == 1
    assert await registry.run("quota_init_balance", keys=[bal_k, wm_k], args=[999, 99]) == 0
    assert await redis_inspector.get(bal_k) == "500"
    assert await redis_inspector.get(wm_k) == "28"
    # quota_repair_balance.lua 同样保证充值水位单调不减
    assert (
        await registry.run(
            "quota_repair_balance",
            keys=[bal_k, wm_k, QUOTA_INFLIGHT_ZSET_KEY, BILLING_LEDGER_STREAM_KEY],
            args=["888001", "1", "500", "0", "0", "0-0", "500", "10"],
        )
        == 1
    )
    assert await redis_inspector.get(wm_k) == "28"
    with pytest.raises(ResponseError):
        await registry.run("quota_init_balance", keys=[bal_k, wm_k], args=[-1, 0])

    # 2) quota_prefreeze.lua 重复同 req_id 幂等不二次扣款；quota_renew 在 settle 后返回 0 不复活
    res_k = quota_reservation_key("idem-req-1")
    r1 = await registry.run(
        "quota_prefreeze",
        keys=[bal_k, res_k, QUOTA_INFLIGHT_ZSET_KEY],
        args=["idem-req-1", 888_001, 1, "gpt-x", 200, 50, 1000, 60_000, 86_400_000],
    )
    r2 = await registry.run(
        "quota_prefreeze",
        keys=[bal_k, res_k, QUOTA_INFLIGHT_ZSET_KEY],
        args=["idem-req-1", 888_001, 1, "gpt-x", 200, 50, 1000, 60_000, 86_400_000],
    )
    assert r1 == [1, 300] and r2 == [1, 300]
    assert await redis_inspector.pttl(res_k) >= 86_000_000

    settled = await registry.run(
        "quota_settle",
        keys=[
            res_k,
            bal_k,
            QUOTA_INFLIGHT_ZSET_KEY,
            "conc:tenant:888001",
            "rl:tpm:1",
            BILLING_LEDGER_STREAM_KEY,
            REQUEST_LOGS_STREAM_KEY,
        ],
        args=[
            "idem-req-1",
            "trace-idem",
            120,
            10,
            20,
            "upstream",
            0,
            "1",
            "5",
            20,
            "1",
            0,
            200,
            "completed",
        ],
    )
    assert settled == [1, 120]
    assert await redis_inspector.get(bal_k) == "380"
    assert (
        await registry.run(
            "quota_renew",
            keys=[res_k, QUOTA_INFLIGHT_ZSET_KEY],
            args=["idem-req-1", 60_000],
        )
        == 0
    )
    assert await redis_inspector.zscore(QUOTA_INFLIGHT_ZSET_KEY, "idem-req-1") is None

    # 3) 整机 Redis 故障且 RATE_LIMIT_FAIL_OPEN=true 时，网关严格 fail-closed 503 绝不白送调用
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        dead_port = int(s.getsockname()[1])

    async with run_gateway(
        monkeypatch,
        env={
            "REDIS_URL": f"redis://127.0.0.1:{dead_port}/0",
            "REDIS_SOCKET_CONNECT_TIMEOUT": "0.2",
            "REDIS_SOCKET_TIMEOUT": "0.2",
            "RATE_LIMIT_FAIL_OPEN": "true",
        },
    ) as dead_gw:
        tid = await seed_tenant(dead_gw.settings)
        key = await seed_api_key(dead_gw.settings, tid)
        await seed_channel(dead_gw.settings, base_url=dead_gw.upstream.base_url)
        dead_gw.upstream.behavior = Behavior(body=b'{"id":"x","choices":[]}')
        resp = await dead_gw.client.post(
            "/v1/chat/completions",
            json=chat_body(max_tokens=16),
            headers={"Authorization": f"Bearer {key.raw}"},
        )
        assert resp.status_code == 503
        assert resp.json()["error"]["code"] == "service_unavailable"
        assert dead_gw.upstream.requests == []
