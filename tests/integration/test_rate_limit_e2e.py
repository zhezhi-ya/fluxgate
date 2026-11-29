"""真实网关多维限流端到端与子进程强杀自愈集成测试（DEV_SPEC 6.9.2 / 第 9 章）。

覆盖：
1. RPM / TPM / 并发 429 OpenAI 错误体与整数秒 ``Retry-After >= 1``，限流拒绝绝不打上游；
2. ``request_too_large``（code=4）返回 429 且**不带** ``Retry-After``，零 Redis 副作用；
3. ``GET /v1/models`` 不限流（RPM / TPM / 并发耗尽时仍正常 200）；
4. 对抗测试：并发流携带相同的客户端 ``X-Request-ID`` 不能合并覆盖并发租约成员（强约束 1）；
5. 真实网关下所有异常/结束路径均可靠释放并发租约并按规则回补 TPM（RPM 不回补）：
   - ``ProxyResponse`` 接管前：404 ``model_not_found``、503 渠道密钥解密失败（全额回补）；
   - 首包前上游失败：500→502、429、超时→504（``actual=0`` 全额回补）；
   - 客户端首包前断连（``actual=0`` 全额回补）与流式中途断连（无 usage 按估算部分回补）；
   - 上游流式中途断流（RST / 缺 ``[DONE]``，按已输出文本估算回补）；
   - 正常完成（同步 JSON 与 SSE 流式，按 ``est - usage.total_tokens`` 精确回补）；
6. Redis 故障策略：``fail_open=true`` 降级放行 200；``fail_open=false`` 返 503 且不打上游；
7. 长流续租保活（流耗时 > 初始租约 TTL 期间并发槽不误过期，流结束后立即释放）；
8. 真实独立子进程网关 ``taskkill /F`` 强杀：遗留租约先阻塞并发槽，并在 <= TTL 内自动自愈。
"""

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from dp_gateway import ADMIN_TOKEN, Gateway, chat_body, run_gateway
from dp_gateway import gateway as gateway
from redis.asyncio import Redis

from dataplane_support import (
    Behavior,
    SeededKey,
    make_chunk,
    make_sse_stream,
    seed_api_key,
    seed_channel,
    seed_tenant,
    sse_event,
    wait_until,
)
from fluxgate.storage.redis import close_redis, create_redis_client

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
CHANNEL_SECRET = "sk-rl-e2e-secret-8888"


@pytest.fixture
async def redis_inspector() -> AsyncIterator[Redis]:
    client = create_redis_client()
    try:
        yield client
    finally:
        await close_redis(client)


async def _seed(
    gw: Gateway,
    *,
    concurrency_limit: int = 10,
    rpm_limit: int = 60,
    tpm_limit: int = 100_000,
    timeout_ms: int = 5000,
    api_key_enc: str | None = None,
    with_channel: bool = True,
) -> tuple[dict[str, str], int, SeededKey]:
    tenant_id = await seed_tenant(gw.settings, concurrency_limit=concurrency_limit)
    key = await seed_api_key(gw.settings, tenant_id, rpm_limit=rpm_limit, tpm_limit=tpm_limit)
    if with_channel:
        await seed_channel(
            gw.settings,
            base_url=gw.upstream.base_url,
            api_key=CHANNEL_SECRET,
            timeout_ms=timeout_ms,
            api_key_enc=api_key_enc,
        )
    return {"Authorization": f"Bearer {key.raw}"}, tenant_id, key


def _ok_json_body(prompt_tokens: int = 5, completion_tokens: int = 3) -> bytes:
    return json.dumps(
        {
            "id": "chatcmpl-rl-1",
            "object": "chat.completion",
            "model": "mock-gpt-x",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }
    ).encode()


async def _wait_conc_zero(redis: Redis, tenant_id: int, timeout: float = 3.0) -> None:
    key = f"conc:tenant:{tenant_id}"

    async def _poll() -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if await redis.zcard(key) == 0:
                return
            await asyncio.sleep(0.02)
        assert await redis.zcard(key) == 0

    await _poll()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _force_kill_process(proc: subprocess.Popen[str]) -> None:
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            capture_output=True,
            text=True,
            check=True,
        )
    else:
        proc.kill()
    proc.wait(timeout=10)


# --------------------------------------------------------------------------- 429 维度映射与不打上游


async def test_rpm_429_does_not_hit_upstream_and_models_endpoint_is_unthrottled(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    headers, tenant_id, key = await _seed(gateway, rpm_limit=2, tpm_limit=100_000)
    gateway.upstream.behavior = Behavior(body=_ok_json_body())

    for _ in range(2):
        r = await gateway.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
        )
        assert r.status_code == 200

    rejected = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
    )
    assert rejected.status_code == 429
    assert int(rejected.headers["retry-after"]) >= 1
    err = rejected.json()["error"]
    assert err["type"] == "rate_limit_error"
    assert err["code"] == "rate_limit_exceeded"
    assert err["param"] == "requests"

    # 被限流拦截的请求绝未转发至上游
    assert len(gateway.upstream.requests) == 2
    await _wait_conc_zero(redis_inspector, tenant_id)
    assert await redis_inspector.zcard(f"rl:rpm:{key.key_id}") == 2

    # /v1/models 在 RPM 已满时仍不限流
    for _ in range(3):
        m = await gateway.client.get("/v1/models", headers=headers)
        assert m.status_code == 200
        assert m.json()["data"][0]["id"] == "gpt-x"


async def test_tpm_429_and_request_too_large_429(gateway: Gateway, redis_inspector: Redis) -> None:
    headers, tenant_id, key = await _seed(gateway, rpm_limit=100, tpm_limit=200)
    gateway.upstream.behavior = Behavior(
        body=_ok_json_body(prompt_tokens=10, completion_tokens=190)
    )

    # 1. 单请求预估超过桶容量（max_tokens=201 + prompt_est > 200）-> 429 无 Retry-After
    too_large = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(max_tokens=201), headers=headers
    )
    assert too_large.status_code == 429
    assert "retry-after" not in too_large.headers
    err_large = too_large.json()["error"]
    assert err_large["type"] == "rate_limit_error"
    assert err_large["code"] == "request_too_large"
    assert err_large["param"] == "tokens"
    assert len(gateway.upstream.requests) == 0
    assert (
        await redis_inspector.exists(
            f"rl:rpm:{key.key_id}", f"rl:tpm:{key.key_id}", f"conc:tenant:{tenant_id}"
        )
        == 0
    )

    # 2. 第一个请求真实消耗 200 Token 耗尽桶；紧接着第二个请求触发 TPM 429（带 Retry-After）
    ok = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(max_tokens=180), headers=headers
    )
    assert ok.status_code == 200
    await _wait_conc_zero(redis_inspector, tenant_id)

    tpm_429 = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(max_tokens=150), headers=headers
    )
    assert tpm_429.status_code == 429
    assert int(tpm_429.headers["retry-after"]) >= 1
    err_tpm = tpm_429.json()["error"]
    assert err_tpm["code"] == "rate_limit_exceeded" and err_tpm["param"] == "tokens"
    assert len(gateway.upstream.requests) == 1  # 第二次未打上游


async def test_concurrency_429_and_client_x_request_id_cannot_spoof_member(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    """并发上限 2：两条长流即使故意传相同的 X-Request-ID 也会占满 2 个槽，第 3 条流返回 429。"""
    headers, tenant_id, _ = await _seed(gateway, concurrency_limit=2, rpm_limit=1000)
    gateway.upstream.behavior = Behavior(
        endless_event=sse_event(make_chunk("tok", role=True)),
        chunk_interval=0.05,
    )

    spoofed_headers = {**headers, "X-Request-ID": "collision-id"}

    async def _hold_stream(stop_evt: asyncio.Event) -> None:
        async with gateway.client.stream(
            "POST",
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=32),
            headers=spoofed_headers,
        ) as resp:
            assert resp.status_code == 200
            aiter = resp.aiter_bytes()
            await anext(aiter)
            await stop_evt.wait()

    stop1, stop2 = asyncio.Event(), asyncio.Event()
    t1 = asyncio.create_task(_hold_stream(stop1))
    t2 = asyncio.create_task(_hold_stream(stop2))
    try:
        assert await wait_until(lambda: gateway.upstream.active_streams == 2, timeout=3.0)
        members = await redis_inspector.zrange(f"conc:tenant:{tenant_id}", 0, -1)
        assert len(members) == 2
        assert "collision-id" not in members  # 成员为服务端 UUID4

        # 并发已满时 /v1/models 仍可访问
        assert (await gateway.client.get("/v1/models", headers=headers)).status_code == 200

        # 第 3 个对话请求被并发限流拒绝且不打上游
        r3 = await gateway.client.post(
            "/v1/chat/completions",
            json=chat_body(max_tokens=32),
            headers=spoofed_headers,
        )
        assert r3.status_code == 429
        assert r3.json()["error"]["param"] == "concurrency"
        assert int(r3.headers["retry-after"]) >= 1
        assert len(gateway.upstream.requests) == 2

        # 释放其中 1 条流后，新请求立即恢复 200
        stop1.set()
        await t1
        await wait_until(lambda: gateway.upstream.active_streams == 1, timeout=2.0)
        gateway.upstream.behavior = Behavior(body=_ok_json_body())
        r4 = await gateway.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=32), headers=headers
        )
        assert r4.status_code == 200
    finally:
        stop1.set()
        stop2.set()
        await asyncio.gather(t1, t2, return_exceptions=True)

    await _wait_conc_zero(redis_inspector, tenant_id)


# ------------------------------------------------------------- 失败/断连/正常路径释放租约与回补


async def test_pre_proxy_404_and_503_release_lease_and_refund_full_tpm(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    # 桶容量 600，每次请求 max_tokens=500 -> 若不回补，第二次就会 429
    headers, tenant_id, key = await _seed(
        gateway, concurrency_limit=1, rpm_limit=100, tpm_limit=600, api_key_enc="corrupted-cipher"
    )

    # 1. 404 model_not_found（acquire 之后、ProxyResponse 构造之前抛错）
    r_404 = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(model="no-such-model", max_tokens=500),
        headers=headers,
    )
    assert r_404.status_code == 404
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_after_404 = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    assert tokens_after_404 >= 595.0  # actual=0 -> 全额回补
    assert await redis_inspector.zcard(f"rl:rpm:{key.key_id}") == 1  # RPM 不回补

    # 2. 503 渠道密钥解密失败（acquire + select_channel 之后、ProxyResponse 构造之前抛错）
    r_503 = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(model="gpt-x", max_tokens=500), headers=headers
    )
    assert r_503.status_code == 503
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_after_503 = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    assert tokens_after_503 >= 595.0
    assert await redis_inspector.zcard(f"rl:rpm:{key.key_id}") == 2


async def test_upstream_pre_first_byte_failures_release_lease_and_refund_full_tpm(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    headers, tenant_id, key = await _seed(
        gateway, concurrency_limit=1, rpm_limit=100, tpm_limit=600, timeout_ms=250
    )

    behaviors = [
        (Behavior(status=500, body=b'{"error":"boom"}'), 502),
        (Behavior(status=429, headers={"Retry-After": "2"}, body=b'{"error":"rl"}'), 429),
        (Behavior(hang_before_headers=True), 504),
    ]
    for behavior, expected_status in behaviors:
        gateway.upstream.behavior = behavior
        resp = await gateway.client.post(
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=500),
            headers=headers,
        )
        assert resp.status_code == expected_status
        await _wait_conc_zero(redis_inspector, tenant_id)
        tokens = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
        # 首包前失败 actual=0 -> 每次都全额回补，故连续 3 次 max_tokens=500 均不超 TPM
        assert tokens >= 590.0


async def test_disconnects_and_midstream_abort_release_lease_and_refund_appropriately(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    headers, tenant_id, key = await _seed(
        gateway, concurrency_limit=1, rpm_limit=100, tpm_limit=700
    )

    # 1. 首包前客户端主动断连：actual=0 -> 全额回补
    gateway.upstream.behavior = Behavior(hang_before_headers=True)
    with pytest.raises(httpx.ReadTimeout):
        await gateway.client.post(
            "/v1/chat/completions",
            json=chat_body(stream=True, max_tokens=550),
            headers=headers,
            timeout=0.15,
        )
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_1 = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    assert tokens_1 >= 690.0

    # 2. 流式中途客户端断开（已收到少量输出，无 usage）：释放租约 + 回补未用完的大头预估
    first_events = (
        sse_event(make_chunk(None, role=True))
        + sse_event(make_chunk("hello "))
        + sse_event(make_chunk("world"))
    )
    gateway.upstream.behavior = Behavior(pieces=[first_events], hang_after_pieces=True)
    async with gateway.client.stream(
        "POST",
        "/v1/chat/completions",
        json=chat_body(stream=True, max_tokens=550),
        headers=headers,
    ) as resp:
        assert resp.status_code == 200
        async for chunk in resp.aiter_bytes():
            if b"world" in chunk:
                break
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_2 = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    # 若未回补则剩余 < 150；回补后仅扣除 prompt + "hello world"（约十余个 Token），剩余 > 650
    assert tokens_2 >= 650.0

    # 3. 上游流式中途异常断流（缺 [DONE]）：同样释放租约并按已生成内容回补差额
    gateway.upstream.behavior = Behavior(
        pieces=[sse_event(make_chunk(None, role=True)), sse_event(make_chunk("short"))],
        close_after_pieces=2,
    )
    resp_abort = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(stream=True, max_tokens=550),
        headers=headers,
    )
    assert resp_abort.status_code == 200
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_3 = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    assert tokens_3 >= 620.0


async def test_tpm_refund_on_stream_and_non_stream_completion_enables_subsequent_calls(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    """桶容量 600：连续 5 次 max_tokens=500 请求（每次实际仅耗 12 Token），靠回补全部通过。"""
    headers, tenant_id, _ = await _seed(gateway, concurrency_limit=2, rpm_limit=100, tpm_limit=600)

    for idx in range(5):
        if idx % 2 == 0:
            gateway.upstream.behavior = Behavior(
                pieces=[make_sse_stream(["hi", "!"], prompt_tokens=10, include_usage=True)]
            )
            r = await gateway.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=True, max_tokens=500),
                headers=headers,
            )
        else:
            gateway.upstream.behavior = Behavior(
                body=_ok_json_body(prompt_tokens=9, completion_tokens=3)
            )
            r = await gateway.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=False, max_tokens=500),
                headers=headers,
            )
        assert r.status_code == 200
        await _wait_conc_zero(redis_inspector, tenant_id)


# ------------------------------------------------------------------- Redis 故障策略 fail_open


async def test_gateway_redis_failure_respects_rate_limit_fail_open(
    monkeypatch: pytest.MonkeyPatch, redis_inspector: Redis, _schema: None
) -> None:
    dead_port = _free_port()
    dead_redis_url = f"redis://127.0.0.1:{dead_port}/0"

    # 1. rate_limit_fail_open=true：
    #    - 整机 Redis 不可达时 M4 QuotaManager 仍严格 fail-closed 503（严禁免费放行）；
    #    - 仅限流/鉴权缓存 Redis 故障、计费 Redis 可用时，Limiter 按 fail_open=true 放行 200。
    async with run_gateway(
        monkeypatch,
        env={
            "REDIS_URL": dead_redis_url,
            "REDIS_SOCKET_CONNECT_TIMEOUT": "0.2",
            "REDIS_SOCKET_TIMEOUT": "0.2",
            "RATE_LIMIT_FAIL_OPEN": "true",
        },
    ) as gw_open:
        headers, _, _ = await _seed(gw_open)
        gw_open.upstream.behavior = Behavior(body=_ok_json_body())
        r_billing_closed = await gw_open.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=32), headers=headers
        )
        assert r_billing_closed.status_code == 503
        assert len(gw_open.upstream.requests) == 0

        gw_open.app.state.quota_manager.redis = redis_inspector
        r_ok = await gw_open.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=32), headers=headers
        )
        assert r_ok.status_code == 200

    # 2. rate_limit_fail_open=false -> 即使计费 Redis 正常，限流层本身也会返回 503 且不打上游
    async with run_gateway(
        monkeypatch,
        env={
            "REDIS_URL": dead_redis_url,
            "REDIS_SOCKET_CONNECT_TIMEOUT": "0.2",
            "REDIS_SOCKET_TIMEOUT": "0.2",
            "RATE_LIMIT_FAIL_OPEN": "false",
        },
    ) as gw_closed:
        gw_closed.app.state.quota_manager.redis = redis_inspector
        headers_c, _, _ = await _seed(gw_closed)
        gw_closed.upstream.behavior = Behavior(body=_ok_json_body())
        r_503 = await gw_closed.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=32), headers=headers_c
        )
        assert r_503.status_code == 503
        assert r_503.json()["error"]["code"] == "service_unavailable"
        assert len(gw_closed.upstream.requests) == 0


@asynccontextmanager
async def _blackhole_tcp_server() -> AsyncIterator[int]:
    """真实 TCP 黑洞服务端：完成三次握手 accept 连接后挂起不回任何字节，直至退出时统一关闭。"""
    hold = asyncio.Event()
    writers: list[asyncio.StreamWriter] = []

    async def _on_connect(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        try:
            await hold.wait()
        finally:
            writer.close()

    server = await asyncio.start_server(_on_connect, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port
    finally:
        hold.set()
        server.close()
        await server.wait_closed()
        for writer in writers:
            writer.close()


async def test_blackhole_redis_concurrent_requests_fast_fail_open_and_degrade_auth(
    monkeypatch: pytest.MonkeyPatch, redis_inspector: Redis, _schema: None
) -> None:
    """TCP 黑洞鉴权/限流 Redis 下：首请求触发断路后，数十并发毫秒级降级放行不卡池。"""
    async with _blackhole_tcp_server() as bh_port:
        async with run_gateway(
            monkeypatch,
            env={
                "REDIS_URL": f"redis://127.0.0.1:{bh_port}/0",
                "REDIS_MAX_CONNECTIONS": "5",
                "REDIS_SOCKET_CONNECT_TIMEOUT": "0.2",
                "REDIS_SOCKET_TIMEOUT": "0.2",
                "RATE_LIMIT_FAIL_OPEN": "true",
            },
        ) as gw:
            # 隔离黑洞故障至 AuthCache 与 Limiter；M4 计费保持健康 Redis
            gw.app.state.quota_manager.redis = redis_inspector
            tenant_id = await seed_tenant(gw.settings, concurrency_limit=100)
            keys = [
                await seed_api_key(gw.settings, tenant_id, rpm_limit=500, tpm_limit=500_000)
                for _ in range(10)
            ]
            await seed_channel(
                gw.settings,
                base_url=gw.upstream.base_url,
                api_key=CHANNEL_SECRET,
                timeout_ms=5000,
            )
            gw.upstream.behavior = Behavior(body=_ok_json_body())

            # 1. 首请求触发 AuthCache（0.2s）与 Limiter（0.2s）进入 1.0s 短退避窗口（剩余约 0.8s）
            trigger = await gw.client.post(
                "/v1/chat/completions",
                json=chat_body(max_tokens=16),
                headers={"Authorization": f"Bearer {keys[0].raw}"},
            )
            assert trigger.status_code == 200
            degraded_after_trigger = gw.app.state.auth_cache.stats.redis_degraded
            assert degraded_after_trigger >= 1

            # 2. 退避期内发起 40 个并发请求（覆盖 keys[1..9] 冷 Key 直查 MySQL + fail_open）：
            #    若无断路退避，max_connections=5 且 socket_timeout=0.2s 下 80 次调用至少阻塞 >3.2s；
            #    断路生效时零 Redis 调用（redis_degraded 不增），整批毫秒级全部返回 200。
            t0 = time.monotonic()
            burst_resps = await asyncio.gather(
                *(
                    gw.client.post(
                        "/v1/chat/completions",
                        json=chat_body(max_tokens=16),
                        headers={"Authorization": f"Bearer {keys[i % len(keys)].raw}"},
                    )
                    for i in range(40)
                )
            )
            burst_elapsed = time.monotonic() - t0
            assert [r.status_code for r in burst_resps] == [200] * 40
            assert gw.app.state.auth_cache.stats.redis_degraded == degraded_after_trigger
            assert burst_elapsed < 0.75, f"expected fast bypass <0.75s, took {burst_elapsed:.3f}s"

            # 3. 等待 1.05s 让退避到期进入半开态，再并发打 30 个全新/预热混合请求：
            #    单协程探测门闩仅放行 1 个协程探测（redis_degraded +1），其余请求快速返回！
            extra_cold_keys = [
                await seed_api_key(gw.settings, tenant_id, rpm_limit=500, tpm_limit=500_000)
                for _ in range(5)
            ]
            await asyncio.sleep(1.05)

            def _pick_key(idx: int) -> str:
                chosen = extra_cold_keys[idx] if idx < 5 else keys[idx % len(keys)]
                return chosen.raw

            t1 = time.monotonic()
            half_open_resps = await asyncio.gather(
                *(
                    gw.client.post(
                        "/v1/chat/completions",
                        json=chat_body(max_tokens=16),
                        headers={"Authorization": f"Bearer {_pick_key(i)}"},
                    )
                    for i in range(30)
                )
            )
            half_open_elapsed = time.monotonic() - t1
            assert [r.status_code for r in half_open_resps] == [200] * 30
            assert gw.app.state.auth_cache.stats.redis_degraded == degraded_after_trigger + 1
            assert half_open_elapsed < 0.9, (
                f"expected single-probe <0.9s, took {half_open_elapsed:.3f}s"
            )


async def test_multi_choice_n_scales_estimated_output_tokens_for_too_large_and_refund(
    gateway: Gateway, redis_inspector: Redis
) -> None:
    headers, tenant_id, key = await _seed(gateway, rpm_limit=100, tpm_limit=500)
    gateway.upstream.behavior = Behavior(body=_ok_json_body(prompt_tokens=10, completion_tokens=20))

    # 1. max_tokens=100 但 n=8 -> 预估输出 800 > tpm_limit(500) -> 429 request_too_large（无 Retry）
    too_large = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(max_tokens=100, n=8),
        headers=headers,
    )
    assert too_large.status_code == 429
    assert "retry-after" not in too_large.headers
    assert too_large.json()["error"]["code"] == "request_too_large"
    assert len(gateway.upstream.requests) == 0

    # 2. max_tokens=100 且 n=4 -> 预估 prompt + 400 <= 500 通过，完成后按实际 30 Token 精确回补差额
    ok = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(max_tokens=100, n=4),
        headers=headers,
    )
    assert ok.status_code == 200
    await _wait_conc_zero(redis_inspector, tenant_id)
    tokens_left = float(await redis_inspector.hget(f"rl:tpm:{key.key_id}", "tokens") or 0)
    assert 465.0 <= tokens_left <= 475.0


# ------------------------------------------------------------------- 长流续租保活 + 强杀自愈


async def test_long_stream_renewal_keeps_lease_alive_past_initial_ttl(
    monkeypatch: pytest.MonkeyPatch, redis_inspector: Redis, _schema: None
) -> None:
    """TTL=3s、续租=1s：持续 ~4.2s 的活跃流越过初始 TTL 后仍占住并发槽（429），结束后立即释放。"""
    async with run_gateway(
        monkeypatch,
        env={
            "CONCURRENCY_LEASE_TTL_SECONDS": "3",
            "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS": "1",
        },
    ) as gw:
        headers, tenant_id, _ = await _seed(gw, concurrency_limit=1, rpm_limit=1000)
        pieces = (
            [sse_event(make_chunk(None, role=True))]
            + [sse_event(make_chunk(f"t{i}")) for i in range(8)]
            + [sse_event(make_chunk(None, finish="stop")), b"data: [DONE]\n\n"]
        )
        gw.upstream.behavior = Behavior(pieces=pieces, chunk_interval=0.5)

        stream_task = asyncio.create_task(
            gw.client.post(
                "/v1/chat/completions",
                json=chat_body(stream=True, max_tokens=32),
                headers=headers,
            )
        )
        try:
            assert await wait_until(lambda: gw.upstream.active_streams == 1, timeout=2.0)
            # 等待 3.4s（已超过初始 3.0s TTL！），因后台每 1s 续租一次，租约依然有效
            await asyncio.sleep(3.4)
            assert not stream_task.done()

            contender = await gw.client.post(
                "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
            )
            assert contender.status_code == 429
            assert contender.json()["error"]["param"] == "concurrency"

            resp = await stream_task
            assert resp.status_code == 200
        finally:
            if not stream_task.done():
                stream_task.cancel()
                await asyncio.gather(stream_task, return_exceptions=True)

        await _wait_conc_zero(redis_inspector, tenant_id)
        gw.upstream.behavior = Behavior(body=_ok_json_body())
        after = await gw.client.post(
            "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
        )
        assert after.status_code == 200


async def test_subprocess_gateway_force_kill_self_heals_within_lease_ttl(
    monkeypatch: pytest.MonkeyPatch, redis_inspector: Redis, _schema: None
) -> None:
    """真实子进程 uvicorn 被 taskkill /F 强杀：遗留租约先阻塞并发槽，<= TTL（3s）内自动自愈。"""
    lease_ttl_s = 3
    async with run_gateway(
        monkeypatch,
        env={
            "CONCURRENCY_LEASE_TTL_SECONDS": str(lease_ttl_s),
            "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS": "1",
        },
    ) as survivor_gw:
        headers, tenant_id, _ = await _seed(survivor_gw, concurrency_limit=1, rpm_limit=1000)
        survivor_gw.upstream.behavior = Behavior(
            endless_event=sse_event(make_chunk("tok", role=True)),
            chunk_interval=0.05,
        )

        victim_port = _free_port()
        child_env: dict[str, str] = {
            **os.environ,
            "PYTHONPATH": f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}",
            "APP_ENV": "test",
            "NO_PROXY": "*",
            "MYSQL_DSN": survivor_gw.settings.mysql_dsn,
            "REDIS_URL": survivor_gw.settings.redis_url,
            "ADMIN_BOOTSTRAP_TOKEN": ADMIN_TOKEN,
            "FERNET_KEY": survivor_gw.fernet_key,
            "ALLOW_PRIVATE_UPSTREAM_URLS": "true",
            "CONCURRENCY_LEASE_TTL_SECONDS": str(lease_ttl_s),
            "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS": "1",
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "fluxgate.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(victim_port),
                "--log-level",
                "warning",
            ],
            cwd=str(REPO_ROOT),
            env=child_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        victim_url = f"http://127.0.0.1:{victim_port}"
        try:
            async with httpx.AsyncClient(
                base_url=victim_url, timeout=10.0, trust_env=False
            ) as victim_client:
                # 等待子进程网关就绪
                ready = False
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        out, err = proc.communicate(timeout=2)
                        raise AssertionError(f"victim uvicorn exited early:\n{out}\n{err}")
                    try:
                        if (await victim_client.get("/healthz")).status_code == 200:
                            ready = True
                            break
                    except httpx.HTTPError:
                        await asyncio.sleep(0.1)
                assert ready, "victim uvicorn did not become ready in time"

                # 通过将被强杀的子进程网关建立活跃 SSE 长流；持有 chunks 引用防 GC 提前关连接
                async with victim_client.stream(
                    "POST",
                    "/v1/chat/completions",
                    json=chat_body(stream=True, max_tokens=32),
                    headers=headers,
                ) as resp:
                    assert resp.status_code == 200
                    chunks = resp.aiter_bytes()
                    first_chunk = await anext(chunks)
                    assert b"data:" in first_chunk
                    assert await redis_inspector.zcard(f"conc:tenant:{tenant_id}") == 1

                    # 强杀子进程（无机会跑 lifespan finally 或 shield 释放）
                    killed_at = time.monotonic()
                    _force_kill_process(proc)

            # 强杀后瞬间：僵尸租约仍在 TTL 窗口内，幸存网关实例上发起请求应被并发限流 429 拦截
            assert await redis_inspector.zcard(f"conc:tenant:{tenant_id}") == 1
            survivor_gw.upstream.behavior = Behavior(body=_ok_json_body())
            immediate = await survivor_gw.client.post(
                "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
            )
            assert immediate.status_code == 429
            assert immediate.json()["error"]["param"] == "concurrency"

            # 在 <= TTL（留极小调度余量）内无需任何人工清理即可自愈通过
            healed = False
            heal_deadline = killed_at + lease_ttl_s + 0.8
            while time.monotonic() < heal_deadline:
                probe = await survivor_gw.client.post(
                    "/v1/chat/completions", json=chat_body(max_tokens=16), headers=headers
                )
                if probe.status_code == 200:
                    healed = True
                    break
                assert probe.status_code == 429
                await asyncio.sleep(0.15)

            elapsed_to_heal = time.monotonic() - killed_at
            assert healed, f"concurrency slot did not self-heal after {elapsed_to_heal:.2f}s"
            assert elapsed_to_heal <= lease_ttl_s + 0.8
            await _wait_conc_zero(redis_inspector, tenant_id)
        finally:
            if proc.poll() is None:
                _force_kill_process(proc)
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()
