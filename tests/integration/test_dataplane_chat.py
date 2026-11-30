"""数据面端到端集成测试：真实 MySQL + 真实 uvicorn 网关 + FakeUpstream + httpx/curl 标准客户端。"""

import asyncio
import json
import shutil
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from dp_gateway import Gateway, chat_body
from dp_gateway import gateway as gateway
from dp_gateway import strict_gateway as strict_gateway

from dataplane_support import (
    Behavior,
    make_sse_stream,
    parse_sse_data,
    rec,
    seed_api_key,
    seed_channel,
    seed_pricing,
    seed_tenant,
    split_every,
    wait_until,
)
from fluxgate.core.proxy.safe_network import get_pool_stats
from fluxgate.logging import JsonLogFormatter

pytestmark = pytest.mark.integration

CHANNEL_SECRET = "sk-upstream-channel-secret-9999"
TOKENS = ["Hel", "lo", " 你", "好", "!"]


async def _setup(gw: Gateway, **channel_kwargs: Any) -> tuple[dict[str, str], int, int]:
    # M3：放宽默认限额以保证 M2 大并发/大上下文用例聚焦原主题；限流见 test_rate_limit_e2e.py
    tenant = await seed_tenant(gw.settings, concurrency_limit=10_000)
    key = await seed_api_key(gw.settings, tenant, rpm_limit=1_000_000, tpm_limit=1_000_000_000)
    channel = await seed_channel(
        gw.settings,
        base_url=channel_kwargs.pop("base_url", gw.upstream.base_url),
        api_key=CHANNEL_SECRET,
        **channel_kwargs,
    )
    return {"Authorization": f"Bearer {key.raw}"}, tenant, channel


async def _wait_logs(gw: Gateway, count: int = 1, timeout: float = 3.0) -> None:
    assert await wait_until(lambda: len(gw.logs.records) >= count, timeout=timeout), (
        f"expected {count} proxy_result logs, got {len(gw.logs.records)}"
    )


# --------------------------------------------------------------------------- 非流式 / 请求构造


async def test_non_stream_round_trip_and_upstream_request_construction(gateway: Gateway) -> None:
    headers, _, _ = await _setup(gateway)
    upstream_body = json.dumps(
        {
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": "mock-gpt-x",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "yo"}}],
            "usage": {"prompt_tokens": 4, "completion_tokens": 1, "total_tokens": 5},
        }
    ).encode()
    gateway.upstream.behavior = Behavior(body=upstream_body)
    resp = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body(
            logit_bias={"1": 1},  # 非白名单字段
            max_tokens=16,
            stream_options={"include_usage": False},
        ),
        headers={
            **headers,
            "X-Mock-Config": '{"faults":{"server_error_prob":1}}',
            "X-Request-ID": "client-trace-77",
            "Cookie": "a=b",
        },
    )
    assert resp.status_code == 200
    assert resp.content == upstream_body  # 直接返回上游 JSON，不改写 model
    assert resp.json()["model"] == "mock-gpt-x"
    assert resp.headers["x-request-id"] == "client-trace-77"

    (seen,) = gateway.upstream.requests
    assert seen.path == "/v1/chat/completions"
    assert seen.headers["authorization"] == f"Bearer {CHANNEL_SECRET}"  # 解密后的渠道密钥
    assert seen.headers["host"] == f"127.0.0.1:{gateway.upstream.port}"
    for forbidden in ("x-mock-config", "cookie", "x-request-id"):
        assert forbidden not in seen.headers
    assert headers["Authorization"].split()[1] not in json.dumps(seen.headers)
    body = seen.json()
    assert body["model"] == "mock-gpt-x"  # 逻辑名 gpt-x -> upstream_model
    assert body["max_tokens"] == 16 and body["stream"] is False
    assert "logit_bias" not in body and "stream_options" not in body

    await _wait_logs(gateway)
    record = gateway.logs.records[0]
    assert rec(record, "usage_source") == "upstream" and rec(record, "stream") is False


async def test_channel_priority_routes_to_the_best_channel_only(gateway: Gateway) -> None:
    headers, _, preferred = await _setup(gateway, priority=0, name="preferred")
    from dataplane_support import FakeUpstream

    backup_upstream = FakeUpstream()
    await backup_upstream.start()
    try:
        await seed_channel(
            gateway.settings, base_url=backup_upstream.base_url, priority=3, name="backup"
        )
        gateway.upstream.behavior = Behavior(body=b'{"id":"x","choices":[]}')
        for _ in range(5):
            resp = await gateway.client.post(
                "/v1/chat/completions", json=chat_body(), headers=headers
            )
            assert resp.status_code == 200
        assert len(gateway.upstream.requests) == 5 and backup_upstream.requests == []
        await _wait_logs(gateway, 5)
        assert {rec(r, "channel_id") for r in gateway.logs.records} == {preferred}
    finally:
        await backup_upstream.stop()


# --------------------------------------------------------------------------- 流式


async def test_stream_round_trip_is_byte_exact_with_httpx_and_logged(gateway: Gateway) -> None:
    headers, tenant, channel = await _setup(gateway)
    stream = make_sse_stream(TOKENS, comment_heartbeat=True, prompt_tokens=9)
    gateway.upstream.behavior = Behavior(pieces=split_every(stream, 37), chunk_interval=0.002)
    async with gateway.client.stream(
        "POST",
        "/v1/chat/completions",
        json=chat_body(stream=True, stream_options={"include_usage": False}),
        headers={**headers, "X-Request-ID": "trace-stream-1"},
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "text/event-stream; charset=utf-8"
        assert resp.headers["cache-control"] == "no-cache"
        assert resp.headers["x-accel-buffering"] == "no"
        assert resp.headers["x-request-id"] == "trace-stream-1"
        raw = b"".join([chunk async for chunk in resp.aiter_raw()])
    assert raw == stream
    events = parse_sse_data(raw)
    assert events[-1] == "[DONE]"

    sent = gateway.upstream.requests[0].json()
    assert sent["stream"] is True and sent["stream_options"] == {"include_usage": True}

    await _wait_logs(gateway)
    record = gateway.logs.records[0]
    rendered = json.loads(JsonLogFormatter().format(record))
    assert rendered["event"] == "proxy_result" and rendered["outcome"] == "completed"
    assert rendered["request_id"] == "trace-stream-1"
    uuid.UUID(rendered["internal_request_id"], version=4)
    assert rendered["internal_request_id"] != "trace-stream-1"
    assert (rendered["tenant_id"], rendered["channel_id"]) == (tenant, channel)
    assert rendered["model"] == "gpt-x" and rendered["stream"] is True and rendered["status"] == 200
    assert rendered["prompt_tokens"] == 9 and rendered["completion_tokens"] == len(TOKENS)
    assert isinstance(rendered["ttft_ms"], int) and isinstance(rendered["latency_ms"], int)
    text = json.dumps(rendered, ensure_ascii=False)
    for forbidden in (CHANNEL_SECRET, headers["Authorization"].split()[1], "hello", "Hel"):
        assert forbidden not in text  # 日志中没有密钥与消息/输出内容


@pytest.mark.skipif(
    shutil.which("curl.exe") is None and shutil.which("curl") is None, reason="curl 不可用"
)
async def test_stream_is_parsable_by_curl(gateway: Gateway, tmp_path: Path) -> None:
    headers, _, _ = await _setup(gateway)
    stream = make_sse_stream(TOKENS)
    gateway.upstream.behavior = Behavior(pieces=split_every(stream, 23), chunk_interval=0.002)
    body_file = tmp_path / "body.json"
    body_file.write_text(json.dumps(chat_body(stream=True)), encoding="utf-8")
    curl = shutil.which("curl.exe") or shutil.which("curl")
    assert curl is not None
    proc = await asyncio.create_subprocess_exec(
        curl, "-sS", "-N", "--max-time", "20", "-D", "-",
        "-H", f"Authorization: {headers['Authorization']}",
        "-H", "Content-Type: application/json",
        "--data-binary", f"@{body_file}",
        f"{gateway.url}/v1/chat/completions",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip
    out, err = await asyncio.wait_for(proc.communicate(), timeout=25)
    assert proc.returncode == 0, err.decode(errors="replace")
    head, _, payload = out.partition(b"\r\n\r\n")
    head_text = head.decode().lower()
    assert " 200 " in head_text.splitlines()[0] + " "
    assert "content-type: text/event-stream" in head_text
    assert "x-request-id:" in head_text
    assert payload == stream
    events = parse_sse_data(payload)
    assert events[-1] == "[DONE]"
    assert json.loads(events[1])["choices"][0]["delta"]["content"] == TOKENS[0]


async def test_slow_upstream_ttft_is_recorded_within_tolerance(gateway: Gateway) -> None:
    headers, _, _ = await _setup(gateway, timeout_ms=10_000)
    gateway.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])], first_chunk_delay=2.0)
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=chat_body(stream=True), headers=headers
    ) as resp:
        assert resp.status_code == 200
        await resp.aread()
    await _wait_logs(gateway)
    ttft = rec(gateway.logs.records[0], "ttft_ms")
    assert 1950 <= ttft <= 2500, ttft


async def test_client_disconnect_closes_upstream_and_releases_everything(
    gateway: Gateway,
) -> None:
    headers, _, _ = await _setup(gateway)
    gateway.upstream.behavior = Behavior(
        endless_event=b'data: {"choices":[{"delta":{"content":"z"}}]}\n\n'
    )
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=chat_body(stream=True), headers=headers
    ) as resp:
        assert resp.status_code == 200
        chunks = resp.aiter_raw()
        for _ in range(3):
            await anext(chunks)
        disconnected_at = time.monotonic()
    assert await gateway.upstream.wait_disconnect(1.0)
    assert gateway.upstream.last_disconnect_at is not None
    assert gateway.upstream.last_disconnect_at - disconnected_at < 1.0
    await _wait_logs(gateway)
    assert rec(gateway.logs.records[0], "outcome") == "client_disconnected"
    client = gateway.app.state.upstream_client

    def released() -> bool:
        stats = get_pool_stats(client)
        return (
            stats is not None
            and stats.borrowed == 0
            and gateway.upstream.active_streams == 0
            and gateway.app.state.mysql_engine.pool.checkedout() == 0
        )

    assert await wait_until(released, timeout=2.0)


async def test_100_concurrent_streams_through_the_gateway(gateway: Gateway) -> None:
    headers, _, _ = await _setup(gateway)
    stream = make_sse_stream([f"t{i}" for i in range(8)])
    gateway.upstream.behavior = Behavior(pieces=split_every(stream, 60), chunk_interval=0.005)

    async def one() -> tuple[int, bytes]:
        async with gateway.client.stream(
            "POST", "/v1/chat/completions", json=chat_body(stream=True), headers=headers
        ) as resp:
            return resp.status_code, b"".join([c async for c in resp.aiter_raw()])

    results = await asyncio.gather(*(one() for _ in range(100)))
    assert all(status == 200 and raw == stream for status, raw in results)
    await _wait_logs(gateway, 100, timeout=8.0)
    assert {rec(r, "outcome") for r in gateway.logs.records} == {"completed"}
    client = gateway.app.state.upstream_client

    def idle() -> bool:
        stats = get_pool_stats(client)
        return (
            stats is not None
            and stats.borrowed == 0
            and gateway.upstream.active_streams == 0
            and gateway.app.state.mysql_engine.pool.checkedout() == 0
        )

    assert await wait_until(idle, timeout=4.0), get_pool_stats(client)


# --------------------------------------------------------------------------- 失败映射 / 脱敏 / 503


@pytest.mark.parametrize("stream", [True, False])
@pytest.mark.parametrize(
    ("behavior", "expected", "code"),
    [
        (
            Behavior(status=429, headers={"Retry-After": "3"}, body=b"{}"),
            429,
            "upstream_rate_limited",
        ),
        (Behavior(status=500, body=b'{"error":{"message":"x"}}'), 502, "upstream_error"),
        (Behavior(status=400, body=b'{"error":{"message":"bad"}}'), 400, "upstream_client_error"),
        (Behavior(hang_before_headers=True), 504, "upstream_timeout"),
    ],
    ids=["429", "500", "400", "timeout"],
)
async def test_upstream_failures_before_first_byte_are_mapped_through_the_gateway(
    gateway: Gateway, stream: bool, behavior: Behavior, expected: int, code: str
) -> None:
    headers, _, _ = await _setup(gateway, timeout_ms=400)
    gateway.upstream.behavior = behavior
    resp = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(stream=stream), headers=headers
    )
    assert resp.status_code == expected
    error = resp.json()["error"]
    assert error["code"] == code and set(error) == {"message", "type", "code", "param"}
    assert resp.headers["x-request-id"]
    if expected == 429:
        assert resp.headers["retry-after"] == "3"
    assert CHANNEL_SECRET not in resp.text and "127.0.0.1" not in resp.text


async def test_connection_refused_is_502(gateway: Gateway) -> None:
    from dataplane_support import FakeUpstream

    dead = FakeUpstream()
    await dead.start()
    dead_url = dead.base_url
    await dead.stop()
    headers, _, _ = await _setup(gateway, base_url=dead_url)
    resp = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(stream=True), headers=headers
    )
    assert resp.status_code == 502 and resp.json()["error"]["code"] == "upstream_error"
    assert "127.0.0.1" not in resp.text


async def test_undecryptable_channel_secret_is_503_without_leaking(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch
) -> None:
    headers, _, _ = await _setup(gateway, name="ok")
    broken_model = "broken-secret-model"
    await seed_pricing(gateway.settings, model_name=broken_model)
    # 独立逻辑模型下无健康备用渠道：用“别的主密钥”加密的渠道必返 503 且绝不泄露密文或明文
    foreign = Fernet(Fernet.generate_key()).encrypt(CHANNEL_SECRET.encode()).decode()
    await seed_channel(
        gateway.settings,
        base_url=gateway.upstream.base_url,
        mappings=((broken_model, "mock-gpt-x"),),
        api_key_enc=foreign,
        priority=-1,
        name="foreign",
    )
    resp = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(model=broken_model), headers=headers
    )
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "service_unavailable"
    assert CHANNEL_SECRET not in resp.text and foreign not in resp.text
    assert gateway.upstream.requests == []

    # 全部候选密文损坏同样是 503 且不回显非法 token
    garbage = await seed_channel(
        gateway.settings,
        base_url=gateway.upstream.base_url,
        mappings=((broken_model, "mock-gpt-x"),),
        api_key_enc="not-a-fernet-token",
        priority=-2,
        name="garbage",
    )
    assert garbage
    resp = await gateway.client.post(
        "/v1/chat/completions", json=chat_body(model=broken_model), headers=headers
    )
    assert resp.status_code == 503 and "not-a-fernet-token" not in resp.text

    # 主密钥缺失时即使渠道密文合法（ok 渠道），同样 fail-fast 返回 503
    from fluxgate.config import get_settings

    monkeypatch.setenv("FERNET_KEY", "")
    get_settings.cache_clear()
    resp = await gateway.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
    assert resp.status_code == 503 and resp.json()["error"]["code"] == "service_unavailable"
    assert gateway.upstream.requests == []


async def test_unknown_provider_type_is_503(gateway: Gateway) -> None:
    headers, _, _ = await _setup(gateway, provider_type="weird")
    resp = await gateway.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
    assert resp.status_code == 503 and gateway.upstream.requests == []


# --------------------------------------------------------------------------- SSRF（经网关端到端）


async def test_loopback_channel_is_blocked_when_private_upstreams_are_not_allowed(
    strict_gateway: Gateway,
) -> None:
    gw = strict_gateway
    headers, _, _ = await _setup(gw)  # 渠道指向 127.0.0.1 的假上游（直接入库，绕过管理端校验）
    for stream in (True, False):
        resp = await gw.client.post(
            "/v1/chat/completions", json=chat_body(stream=stream), headers=headers
        )
        assert resp.status_code == 502 and resp.json()["error"]["code"] == "upstream_error"
        assert "127.0.0.1" not in resp.text
    assert gw.upstream.requests == []  # 根本没有连上
    await _wait_logs(gw, 2)
    assert {rec(r, "failure_reason") for r in gw.logs.records} == {"blocked_address"}


@pytest.mark.parametrize("host", ["169.254.169.254", "[fe80::1]", "localhost"])
async def test_link_local_and_private_hosts_are_blocked_through_the_gateway(
    strict_gateway: Gateway, host: str
) -> None:
    gw = strict_gateway
    headers, _, _ = await _setup(gw, base_url=f"http://{host}:{gw.upstream.port}")
    started = time.monotonic()
    resp = await gw.client.post(
        "/v1/chat/completions", json=chat_body(stream=True), headers=headers
    )
    assert resp.status_code == 502
    assert time.monotonic() - started < 2.0  # 立即拒绝，而不是等连接超时
    assert host.strip("[]") not in resp.text and gw.upstream.requests == []


async def test_link_local_is_blocked_even_when_private_upstreams_are_allowed(
    gateway: Gateway,
) -> None:
    headers, _, _ = await _setup(gateway, base_url="http://169.254.169.254")
    started = time.monotonic()
    resp = await gateway.client.post("/v1/chat/completions", json=chat_body(), headers=headers)
    assert resp.status_code == 502 and time.monotonic() - started < 2.0
    await _wait_logs(gateway)
    assert rec(gateway.logs.records[0], "failure_reason") == "blocked_address"


# --------------------------------------------------------------------------- 请求体上限


async def _post_expecting_413(
    gw: Gateway, path: str, body: bytes, headers: dict[str, str]
) -> httpx.Response:
    """服务端在读完请求体之前就返回 413 并关闭连接；客户端偶发会在发送途中收到连接重置。

    因此对传输层错误重试（真实的 413 响应必须在若干次内出现）。
    """
    last: Exception | None = None
    for _ in range(5):
        try:
            resp = await gw.client.post(path, content=body, headers=headers)
        except httpx.TransportError as exc:
            last = exc
            continue
        assert resp.status_code == 413
        return resp
    raise AssertionError(f"never received a 413 response: {last!r}")


async def test_request_body_limits_differ_between_v1_and_admin(gateway: Gateway) -> None:
    headers, _, _ = await _setup(gateway)
    gateway.upstream.behavior = Behavior(body=b'{"id":"x","choices":[]}')
    # /v1：超过管理端 1 MiB 上限但不超过 8 MiB 的合法请求可以通过
    big_ok = chat_body()
    big_ok["messages"] = [{"role": "user", "content": "x" * (2 * 1024 * 1024)}]
    resp = await gateway.client.post("/v1/chat/completions", json=big_ok, headers=headers)
    assert resp.status_code == 200
    assert len(gateway.upstream.requests[0].body) > 2 * 1024 * 1024

    too_big = await _post_expecting_413(
        gateway,
        "/v1/chat/completions",
        b"x" * (8 * 1024 * 1024 + 1),
        {**headers, "Content-Type": "application/json"},
    )
    assert too_big.json()["error"]["code"] == "request_entity_too_large"

    admin = await _post_expecting_413(
        gateway,
        "/admin/tenants",
        b"x" * (1024 * 1024 + 1),
        {"Authorization": "Bearer nope", "Content-Type": "application/json"},
    )
    assert admin.json()["error"]["code"] == "request_entity_too_large"
