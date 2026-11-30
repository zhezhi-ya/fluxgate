"""M5 任务 A 端到端集成测试：真实网关 + 多 FakeUpstream + 真实 MySQL 8.0 & Redis 7。

核心验收门禁：
1. **首包前无感跨渠道故障转移 + 自动熔断 + 冷却单探测自愈闭环**：
   - 主渠道（priority 0）注入 500 / 429 / 首包超时 → 客户端无感切换备用渠道（priority 1），
     流式与非流式均返回 200；
   - **单次预冻结铁律**：每次请求仅预冻结 1 次、仅扣费结算 1 次，第 1.3 节资金不变式精确成立；
   - ``stream:request_logs`` 记录 ``channel_id == str(backup_id)`` 且 ``fallback_count == "1"``；
   - 达到阈值后主渠道自动 ``OPEN``，后续请求零延迟跳过主渠道直达备用（``fallback_count == "0"``）；
   - 冷却期过后主渠道经 ``HALF_OPEN`` 唯一探测恢复 ``CLOSED``，重新承接流量；
   - 实时 ``GET /metrics`` 暴露准确的故障转移、熔断转移、拦截与代理请求指标。
2. **首包发出后中途断流绝不重试**：
   - 主渠道发出首包后断流 → 备用渠道 0 请求，客户端收到脱敏中断帧，按已生成内容结算 1 次。
3. **全部候选渠道 ``OPEN``**：
   - 返回 ``503 upstream_circuit_open`` + ``Retry-After``，预冻结全额退回（``actual_cost == 0``），
     ``stream:request_logs`` 中 ``channel_id == ""``。
4. **多渠道个别密文损坏容错**：
   - 主渠道密文损坏被剔除并打脱敏告警，请求经健康备用渠道正常返回 200。
"""

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
from dp_gateway import Gateway, chat_body, run_gateway
from dp_gateway import gateway as gateway
from redis.asyncio import Redis

from auth_cache_support import eventually
from dataplane_support import (
    Behavior,
    FakeUpstream,
    make_chunk,
    make_sse_stream,
    parse_sse_data,
    seed_api_key,
    seed_channel,
    seed_pricing,
    seed_tenant,
    split_every,
    sse_event,
)
from fluxgate.core.billing.quota_manager import (
    BILLING_LEDGER_STREAM_KEY,
    QUOTA_INFLIGHT_ZSET_KEY,
    QUOTA_RESERVATION_KEY_PREFIX,
    REQUEST_LOGS_STREAM_KEY,
    QuotaManager,
)
from fluxgate.core.proxy.stream_proxy import UPSTREAM_INTERRUPTED_EVENT
from fluxgate.core.router.circuit_breaker import cb_channel_key
from fluxgate.storage.redis import close_redis, create_redis_client
from fluxgate.storage.redis.balance_sync import quota_balance_key

pytestmark = pytest.mark.integration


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
    redis: Redis,
    tenant_id: int,
    expected_mysql_balance: int,
) -> None:
    raw_bal = await redis.get(quota_balance_key(tenant_id))
    assert raw_bal is not None
    redis_balance = int(raw_bal)
    assert redis_balance >= 0

    inflight_sum = 0
    async for key in redis.scan_iter(match=f"{QUOTA_RESERVATION_KEY_PREFIX}*"):
        vals: Any = await redis.hmget(key, "tenant_id", "max_freeze")
        if vals[0] == str(tenant_id) and vals[1] is not None:
            inflight_sum += int(vals[1])

    stream_entries = await _xrange_str(redis, BILLING_LEDGER_STREAM_KEY)
    stream_sum = sum(
        int(fields["amount_micros"])
        for _, fields in stream_entries
        if fields.get("tenant_id") == str(tenant_id)
    )
    assert expected_mysql_balance - stream_sum == redis_balance + inflight_sum


async def test_failover_single_prefreeze_auto_circuit_open_and_half_open_recovery(
    monkeypatch: pytest.MonkeyPatch,
    _schema: None,
    redis_inspector: Redis,
) -> None:
    env = {
        "CB_FAILURE_THRESHOLD": "3",
        "CB_OPEN_COOLDOWN_SECONDS": "1",
        "CB_WINDOW_SECONDS": "60",
        "ROUTER_MAX_RETRIES": "2",
        "ROUTER_FAILOVER_TIMEOUT_SECONDS": "10.0",
    }
    backup_upstream = FakeUpstream()
    await backup_upstream.start()
    try:
        async with run_gateway(monkeypatch, env=env) as gw:
            init_balance = 5_000_000
            tenant_id = await seed_tenant(
                gw.settings, concurrency_limit=50, balance_micros=init_balance
            )
            key = await seed_api_key(gw.settings, tenant_id, rpm_limit=1000, tpm_limit=1_000_000)
            await seed_pricing(
                gw.settings,
                model_name="gpt-x",
                input_micros_per_1m=1_000_000,
                output_micros_per_1m=2_000_000,
                default_max_tokens=128,
            )
            primary_id = await seed_channel(
                gw.settings,
                base_url=gw.upstream.base_url,
                priority=0,
                weight=100,
                timeout_ms=250,
                name="primary",
            )
            backup_id = await seed_channel(
                gw.settings,
                base_url=backup_upstream.base_url,
                priority=1,
                weight=100,
                timeout_ms=3000,
                name="backup",
            )
            headers = {"Authorization": f"Bearer {key.raw}"}
            qm: QuotaManager = gw.app.state.quota_manager

            sse_ok = make_sse_stream(["backup", "-ok"], prompt_tokens=5, include_usage=True)
            json_ok = json.dumps(
                {
                    "id": "chatcmpl-backup",
                    "object": "chat.completion",
                    "model": "mock-gpt-x",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
                }
            ).encode()

            # 1) 连续 3 次主渠道故障（500 流式、429 非流式、超时流式）-> 全部无感切备用返回 200！
            faults = [
                (Behavior(status=500, body=b'{"error":"boom"}'), True),
                (Behavior(status=429, headers={"Retry-After": "1"}, body=b'{"error":"rl"}'), False),
                (Behavior(hang_before_headers=True), True),
            ]
            for idx, (primary_fault, is_stream) in enumerate(faults, start=1):
                gw.upstream.behavior = primary_fault
                backup_upstream.behavior = (
                    Behavior(pieces=split_every(sse_ok, 24))
                    if is_stream
                    else Behavior(body=json_ok)
                )
                prefreeze_before = qm.stats.prefreeze_ok
                settle_before = qm.stats.settle_applied

                resp = await gw.client.post(
                    "/v1/chat/completions",
                    json=chat_body(stream=is_stream, max_tokens=64),
                    headers=headers,
                )
                assert resp.status_code == 200
                if is_stream:
                    assert parse_sse_data(resp.content)[-1] == "[DONE]"
                else:
                    assert resp.json()["id"] == "chatcmpl-backup"

                await _wait_settled(redis_inspector, tenant_id)
                # 单次预冻结、单次结算铁律断言！
                assert qm.stats.prefreeze_ok - prefreeze_before == 1
                assert qm.stats.settle_applied - settle_before == 1
                assert await redis_inspector.xlen(BILLING_LEDGER_STREAM_KEY) == idx
                await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)

            log_entries = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            assert len(log_entries) == 3
            for _, l_fields in log_entries:
                assert l_fields["channel_id"] == str(backup_id)
                assert l_fields["fallback_count"] == "1"
                assert l_fields["status_code"] == "200"

            # 第 3 次失败后主渠道已自动进入 OPEN 态！
            assert await redis_inspector.hget(cb_channel_key(primary_id), "state") == "open"

            # 2) 第 4 次请求：主渠道被熔断零延迟跳过（请求数不增加），fallback_count == "0"
            primary_reqs_before = len(gw.upstream.requests)
            backup_upstream.behavior = Behavior(body=json_ok)
            resp_skip = await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=False, max_tokens=64),
                headers=headers,
            )
            assert resp_skip.status_code == 200
            assert len(gw.upstream.requests) == primary_reqs_before  # 主渠道完全未被触碰！
            await _wait_settled(redis_inspector, tenant_id)
            logs_after_skip = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            assert logs_after_skip[-1][1]["channel_id"] == str(backup_id)
            assert logs_after_skip[-1][1]["fallback_count"] == "0"

            # 3) 冷却期 1s 过后：恢复主渠道健康，单探测请求使主渠道恢复 CLOSED 并重新承接流量
            await asyncio.sleep(1.15)
            primary_json_ok = json.dumps(
                {
                    "id": "chatcmpl-primary-recovered",
                    "object": "chat.completion",
                    "model": "mock-gpt-x",
                    "choices": [
                        {"index": 0, "message": {"role": "assistant", "content": "healed"}}
                    ],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6},
                }
            ).encode()
            gw.upstream.behavior = Behavior(body=primary_json_ok)
            backup_reqs_before_heal = len(backup_upstream.requests)

            resp_heal = await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=False, max_tokens=64),
                headers=headers,
            )
            assert resp_heal.status_code == 200
            assert resp_heal.json()["id"] == "chatcmpl-primary-recovered"
            assert len(backup_upstream.requests) == backup_reqs_before_heal
            assert await redis_inspector.hget(cb_channel_key(primary_id), "state") == "closed"

            await _wait_settled(redis_inspector, tenant_id)
            logs_after_heal = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            assert logs_after_heal[-1][1]["channel_id"] == str(primary_id)
            assert logs_after_heal[-1][1]["fallback_count"] == "0"
            await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)

            # 4) 验证 /metrics 实时抓取到全部指标且 scrape_up == 1
            metrics_resp = await gw.client.get("/metrics")
            assert metrics_resp.status_code == 200
            assert "fluxgate_redis_scrape_up 1.0" in metrics_resp.text
            assert "fluxgate_router_failover_total" in metrics_resp.text
            assert "fluxgate_circuit_breaker_transitions_total" in metrics_resp.text
            assert "fluxgate_circuit_breaker_rejected_total" in metrics_resp.text
    finally:
        await backup_upstream.stop()


async def test_midstream_abort_never_fails_over_and_all_open_returns_503_full_refund(
    monkeypatch: pytest.MonkeyPatch,
    _schema: None,
    redis_inspector: Redis,
) -> None:
    env = {
        "CB_FAILURE_THRESHOLD": "2",
        "CB_OPEN_COOLDOWN_SECONDS": "30",
        "ROUTER_MAX_RETRIES": "2",
    }
    backup_upstream = FakeUpstream()
    await backup_upstream.start()
    try:
        async with run_gateway(monkeypatch, env=env) as gw:
            init_balance = 2_000_000
            tenant_id = await seed_tenant(
                gw.settings, concurrency_limit=20, balance_micros=init_balance
            )
            key = await seed_api_key(gw.settings, tenant_id, rpm_limit=500, tpm_limit=500_000)
            await seed_pricing(
                gw.settings,
                model_name="gpt-x",
                input_micros_per_1m=1_000_000,
                output_micros_per_1m=2_000_000,
                default_max_tokens=100,
            )
            primary_id = await seed_channel(
                gw.settings, base_url=gw.upstream.base_url, priority=0, name="primary"
            )
            backup_id = await seed_channel(
                gw.settings, base_url=backup_upstream.base_url, priority=1, name="backup"
            )
            headers = {"Authorization": f"Bearer {key.raw}"}

            # 1) 首包后中途断流 -> 绝不切换备用渠道，发脱敏中断事件并按已生成文本结算
            gw.upstream.behavior = Behavior(
                pieces=[
                    sse_event(make_chunk(None, role=True)),
                    sse_event(make_chunk("partial output")),
                ],
                close_after_pieces=2,
            )
            backup_upstream.behavior = Behavior(pieces=[make_sse_stream(["backup"])])

            r_mid = await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=True, max_tokens=100),
                headers=headers,
            )
            assert r_mid.status_code == 200
            assert UPSTREAM_INTERRUPTED_EVENT in r_mid.content
            assert backup_upstream.requests == []

            await _wait_settled(redis_inspector, tenant_id)
            mid_logs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            assert mid_logs[-1][1]["outcome"] == "upstream_aborted"
            assert mid_logs[-1][1]["channel_id"] == str(primary_id)
            assert mid_logs[-1][1]["fallback_count"] == "0"
            await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)

            # 2) 让主备两个渠道连续 2 次 500 全部进入 OPEN 态
            gw.upstream.behavior = Behavior(status=500, body=b'{"error":"down1"}')
            backup_upstream.behavior = Behavior(status=500, body=b'{"error":"down2"}')
            for _ in range(2):
                r_fail = await gw.client.post(
                    "/v1/chat/completions",
                    json=chat_body(stream=False, max_tokens=100),
                    headers=headers,
                )
                assert r_fail.status_code == 502
                await _wait_settled(redis_inspector, tenant_id)

            assert await redis_inspector.hget(cb_channel_key(primary_id), "state") == "open"
            assert await redis_inspector.hget(cb_channel_key(backup_id), "state") == "open"

            # 3) 全部渠道 OPEN：0 上游请求，返 503 upstream_circuit_open + Retry-After，预冻结全退！
            bal_before_open = int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1)
            gw.upstream.requests.clear()
            backup_upstream.requests.clear()

            r_open = await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=True, max_tokens=100),
                headers=headers,
            )
            assert r_open.status_code == 503
            err = r_open.json()["error"]
            assert err["type"] == "service_unavailable"
            assert err["code"] == "upstream_circuit_open"
            assert int(r_open.headers["retry-after"]) >= 1
            assert gw.upstream.requests == [] and backup_upstream.requests == []

            await _wait_settled(redis_inspector, tenant_id)
            bal_after_open = int(await redis_inspector.get(quota_balance_key(tenant_id)) or -1)
            assert bal_after_open == bal_before_open  # actual_cost == 0 全额退回！

            open_logs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            last_log = open_logs[-1][1]
            assert last_log["channel_id"] == ""
            assert last_log["cost_micros"] == "0"
            assert last_log["fallback_count"] == "0"
            assert last_log["status_code"] == "503"
            await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)
    finally:
        await backup_upstream.stop()


async def test_corrupted_primary_channel_is_skipped_when_healthy_backup_exists(
    gateway: Gateway,
    redis_inspector: Redis,
) -> None:
    tenant_id = await seed_tenant(gateway.settings, balance_micros=1_000_000)
    key = await seed_api_key(gateway.settings, tenant_id)
    await seed_pricing(gateway.settings, model_name="gpt-x")

    # 主渠道密文损坏，备用渠道密钥正常
    await seed_channel(
        gateway.settings,
        base_url="http://127.0.0.1:9",
        api_key_enc="CORRUPTED-CIPHER-DO-NOT-LEAK",
        priority=0,
        name="broken-primary",
    )
    healthy_id = await seed_channel(
        gateway.settings,
        base_url=gateway.upstream.base_url,
        priority=1,
        name="healthy-backup",
    )
    gateway.upstream.behavior = Behavior(
        body=b'{"id":"ok-1","object":"chat.completion","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}'
    )

    resp = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(stream=False),
        headers={"Authorization": f"Bearer {key.raw}"},
    )
    assert resp.status_code == 200
    assert "CORRUPTED-CIPHER-DO-NOT-LEAK" not in resp.text
    await _wait_settled(redis_inspector, tenant_id)
    logs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
    assert logs[-1][1]["channel_id"] == str(healthy_id)


async def test_half_open_400_and_client_disconnect_abort_probe_for_immediate_relay(
    monkeypatch: pytest.MonkeyPatch,
    _schema: None,
    redis_inspector: Redis,
) -> None:
    env = {
        "CB_FAILURE_THRESHOLD": "1",
        "CB_OPEN_COOLDOWN_SECONDS": "1",
        "ROUTER_MAX_RETRIES": "1",
    }
    async with run_gateway(monkeypatch, env=env) as gw:
        init_balance = 1_000_000
        tenant_id = await seed_tenant(
            gw.settings, concurrency_limit=10, balance_micros=init_balance
        )
        key = await seed_api_key(gw.settings, tenant_id, rpm_limit=500, tpm_limit=500_000)
        await seed_pricing(gw.settings, model_name="gpt-x")
        cid = await seed_channel(gw.settings, base_url=gw.upstream.base_url, timeout_ms=5000)
        headers = {"Authorization": f"Bearer {key.raw}"}

        # 1) 1 次 500 触发 OPEN
        gw.upstream.behavior = Behavior(status=500, body=b'{"error":"trip"}')
        assert (
            await gw.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
        ).status_code == 502
        assert await redis_inspector.hget(cb_channel_key(cid), "state") == "open"

        # 2) 冷却期满进入 HALF_OPEN，探测遇上游 400 -> abort_probe 释放探测槽，保持 half_open！
        await asyncio.sleep(1.15)
        gw.upstream.behavior = Behavior(status=400, body=b'{"error":"bad client input"}')
        r_400 = await gw.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
        assert r_400.status_code == 400
        await _wait_settled(redis_inspector, tenant_id)
        assert await redis_inspector.hget(cb_channel_key(cid), "state") == "half_open"
        assert await redis_inspector.hget(cb_channel_key(cid), "probe_id") == ""

        # 3) 无需等租约，下一请求抢到探测但首包前断连 -> shield 内再次 abort_probe！
        gw.upstream.disconnect_event.clear()
        gw.upstream.behavior = Behavior(hang_before_headers=True)
        import httpx as _httpx

        with pytest.raises(_httpx.ReadTimeout):
            await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=True),
                headers=headers,
                timeout=0.15,
            )
        assert await gw.upstream.wait_disconnect(1.0)
        await _wait_settled(redis_inspector, tenant_id)
        assert await redis_inspector.hget(cb_channel_key(cid), "state") == "half_open"
        assert await redis_inspector.hget(cb_channel_key(cid), "probe_id") == ""

        # 4) 第三个请求立即接力探测并成功 -> 恢复 CLOSED！
        gw.upstream.behavior = Behavior(
            body=b'{"id":"ok","object":"chat.completion","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}'
        )
        r_ok = await gw.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
        assert r_ok.status_code == 200
        await _wait_settled(redis_inspector, tenant_id)
        assert await redis_inspector.hget(cb_channel_key(cid), "state") == "closed"
        await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)


async def test_30_concurrent_failover_streams_preserve_invariant_under_auto_circuit_break(
    monkeypatch: pytest.MonkeyPatch,
    _schema: None,
    redis_inspector: Redis,
) -> None:
    env = {
        "CB_FAILURE_THRESHOLD": "5",
        "CB_OPEN_COOLDOWN_SECONDS": "30",
        "ROUTER_MAX_RETRIES": "2",
    }
    backup_upstream = FakeUpstream()
    await backup_upstream.start()
    try:
        async with run_gateway(monkeypatch, env=env) as gw:
            init_balance = 10_000_000
            tenant_id = await seed_tenant(
                gw.settings, concurrency_limit=100, balance_micros=init_balance
            )
            key = await seed_api_key(gw.settings, tenant_id, rpm_limit=5000, tpm_limit=5_000_000)
            await seed_pricing(
                gw.settings,
                model_name="gpt-x",
                input_micros_per_1m=1_000_000,
                output_micros_per_1m=2_000_000,
                default_max_tokens=64,
            )
            primary_id = await seed_channel(
                gw.settings, base_url=gw.upstream.base_url, priority=0, name="primary"
            )
            backup_id = await seed_channel(
                gw.settings, base_url=backup_upstream.base_url, priority=1, name="backup"
            )
            gw.upstream.behavior = Behavior(status=500, body=b'{"error":"overload"}')
            sse_payload = make_sse_stream(["tok1", "tok2"], prompt_tokens=4, include_usage=True)
            backup_upstream.behavior = Behavior(
                pieces=split_every(sse_payload, 20),
                chunk_interval=0.002,
            )
            headers = {"Authorization": f"Bearer {key.raw}"}
            qm: QuotaManager = gw.app.state.quota_manager

            async def _one_stream() -> int:
                async with gw.client.stream(
                    "POST",
                    "/v1/chat/completions",
                    json=chat_body(stream=True, max_tokens=32),
                    headers=headers,
                ) as r:
                    data = b"".join([c async for c in r.aiter_raw()])
                    assert parse_sse_data(data)[-1] == "[DONE]"
                    return r.status_code

            statuses = await asyncio.gather(*(_one_stream() for _ in range(30)))
            assert statuses == [200] * 30
            await _wait_settled(redis_inspector, tenant_id)

            assert qm.stats.prefreeze_ok == 30
            assert qm.stats.settle_applied == 30
            assert await redis_inspector.xlen(BILLING_LEDGER_STREAM_KEY) == 30
            assert await redis_inspector.xlen(REQUEST_LOGS_STREAM_KEY) == 30
            assert await redis_inspector.hget(cb_channel_key(primary_id), "state") == "open"
            logs = await _xrange_str(redis_inspector, REQUEST_LOGS_STREAM_KEY)
            assert all(f["channel_id"] == str(backup_id) for _, f in logs)
            await _assert_invariant_1_3(redis_inspector, tenant_id, init_balance)
    finally:
        await backup_upstream.stop()
