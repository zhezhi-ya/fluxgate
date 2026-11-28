"""流式代理核心的真实 socket 测试（不依赖 MySQL/Redis）。

拓扑：``httpx 客户端 --真实 TCP--> uvicorn(测试 FastAPI 应用，路由返回 ProxyResponse)
--SSRF 守卫网络后端 + 真实 TCP--> FakeUpstream``。覆盖：透传保真、首包前失败映射、首包后断流、
客户端断连关闭上游、并发无泄漏、TTFT、密钥/内部地址不泄露、头不透传、proxy_result 日志。
"""

import asyncio
import gc
import json
import logging
import socket
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from starlette.responses import Response

from dataplane_support import (
    Behavior,
    FakeUpstream,
    make_sse_stream,
    parse_sse_data,
    rec,
    serve_app,
    split_every,
    wait_until,
)
from fluxgate.api.middlewares import (
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.config import Settings
from fluxgate.core.proxy.adapters import OpenAICompatAdapter
from fluxgate.core.proxy.adapters.base import UpstreamRequest
from fluxgate.core.proxy.safe_network import PoolStats, create_upstream_client, get_pool_stats
from fluxgate.core.proxy.stream_proxy import (
    _BACKGROUND_TASKS,
    UPSTREAM_INTERRUPTED_EVENT,
    Outcome,
    ProxyContext,
    ProxyLimits,
    ProxyResponse,
    StreamResult,
    _on_background_done,
    _RunState,
    _wait_for_disconnect,
    drain_background_tasks,
)
from fluxgate.logging import JsonLogFormatter

pytestmark = pytest.mark.unit

CHANNEL_SECRET = "sk-channel-secret-0123456789"
TOKENS = ["Hel", "lo", " wor", "ld", "你好", "!"]


@dataclass
class Env:
    upstream: FakeUpstream
    url: str
    client: httpx.AsyncClient
    upstream_client: httpx.AsyncClient
    results: list[StreamResult] = field(default_factory=list)
    contexts: list[ProxyContext] = field(default_factory=list)

    async def wait_results(self, count: int = 1, timeout: float = 3.0) -> list[StreamResult]:
        assert await wait_until(lambda: len(self.results) >= count, timeout=timeout), (
            f"expected {count} results, got {len(self.results)}"
        )
        return self.results


def _build_app(env_holder: dict[str, Env]) -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(TraceMiddleware)

    @app.post("/proxy")
    async def proxy(request: Request) -> Response:
        env = env_holder["env"]
        payload: dict[str, Any] = await request.json()
        base = request.headers.get("x-test-upstream-base", env.upstream.base_url)
        timeout_ms = int(request.headers.get("x-test-timeout-ms", "3000"))
        upstream = OpenAICompatAdapter().build_request(
            base_url=base,
            api_key=CHANNEL_SECRET,
            upstream_model="up-model",
            payload=payload,
        )
        ctx = ProxyContext(
            request_id=str(getattr(request.state, "request_id", "")),
            internal_request_id=str(uuid.uuid4()),
            tenant_id=11,
            api_key_id=22,
            channel_id=33,
            model=str(payload["model"]),
            stream=bool(payload.get("stream", False)),
        )
        env.contexts.append(ctx)
        limits = ProxyLimits(
            first_byte_timeout_s=timeout_ms / 1000,
            chunk_read_timeout_s=float(request.headers.get("x-test-chunk-timeout", "5")),
            pool_timeout_s=5.0,
            max_sse_line_bytes=int(request.headers.get("x-test-max-line", str(1024 * 1024))),
            max_response_bytes=int(request.headers.get("x-test-max-body", str(1024 * 1024))),
            client_write_timeout_s=float(request.headers.get("x-test-write-timeout", "60")),
        )

        async def on_result(result: StreamResult) -> None:
            env.results.append(result)

        return ProxyResponse(
            client=env.upstream_client,
            upstream=upstream,
            ctx=ctx,
            limits=limits,
            on_result=on_result,
        )

    return app


@pytest.fixture
async def env() -> AsyncIterator[Env]:
    upstream = FakeUpstream()
    await upstream.start()
    holder: dict[str, Env] = {}
    upstream_client = create_upstream_client(Settings(allow_private_upstream_urls=True))
    async with serve_app(_build_app(holder)) as url:
        client = httpx.AsyncClient(
            base_url=url,
            timeout=httpx.Timeout(15.0),
            limits=httpx.Limits(max_connections=400),
        )
        e = Env(upstream=upstream, url=url, client=client, upstream_client=upstream_client)
        holder["env"] = e
        try:
            yield e
        finally:
            await client.aclose()
            await upstream_client.aclose()
            await upstream.stop()


def _payload(*, stream: bool, **extra: Any) -> dict[str, Any]:
    return {
        "model": "gpt-x",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": stream,
        **extra,
    }


_EMPTY = PoolStats(total=0, idle=0, borrowed=0)


def _direct_response(
    env: Env,
    *,
    stream: bool = True,
    on_result: Callable[[StreamResult], Awaitable[None]] | None = None,
    **limit_overrides: Any,
) -> ProxyResponse:
    """不经 HTTP 路由、直接驱动 ASGI 的 ProxyResponse（用于注入自定义 send/receive）。"""
    upstream = OpenAICompatAdapter().build_request(
        base_url=env.upstream.base_url,
        api_key=CHANNEL_SECRET,
        upstream_model="m",
        payload=_payload(stream=stream),
    )
    ctx = ProxyContext("rid", str(uuid.uuid4()), 1, 2, 3, "gpt-x", stream)
    return ProxyResponse(
        client=env.upstream_client,
        upstream=upstream,
        ctx=ctx,
        limits=ProxyLimits(3.0, 5.0, 5.0, 1 << 20, 1 << 20, **limit_overrides),
        on_result=on_result if on_result is not None else (lambda r: _append(env.results, r)),
    )


async def _stream_post(
    env: Env, payload: dict[str, Any], headers: dict[str, str] | None = None
) -> tuple[int, httpx.Headers, bytes]:
    async with env.client.stream("POST", "/proxy", json=payload, headers=headers) as resp:
        raw = b"".join([chunk async for chunk in resp.aiter_raw()])
        return resp.status_code, resp.headers, raw


# --------------------------------------------------------------------------- 非流式


async def test_non_stream_json_is_passed_through_verbatim(env: Env) -> None:
    body = json.dumps(
        {
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": "upstream-reported-model",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        },
        separators=(",", ":"),
    ).encode()
    env.upstream.behavior = Behavior(body=body)
    resp = await env.client.post("/proxy", json=_payload(stream=False, stream_options={"x": 1}))
    assert resp.status_code == 200
    assert resp.content == body  # 字节级一致，model 不被改写
    assert resp.headers["content-type"].startswith("application/json")
    assert resp.headers["x-request-id"]
    assert resp.headers["cache-control"] == "no-cache"  # 6.8：非流式同样带 no-cache
    sent = env.upstream.requests[0].json()
    assert sent["model"] == "up-model" and sent["stream"] is False
    assert "stream_options" not in sent
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.COMPLETED and result.status == 200
    assert result.usage is not None and result.usage.prompt_tokens == 5
    assert result.usage.completion_tokens == 2
    assert result.output_text_len == 5 and result.ttft_ms is None
    assert result.output_text == "hello"  # 严重-3：非流式也要保留输出文本供 M4 兜底估算


async def test_non_stream_without_usage_still_records_output_text(env: Env) -> None:
    """上游省略 usage 时 usage 为 None，但 output_text 必须完整，M4 才能 tiktoken 兜底。"""
    body = json.dumps(
        {
            "id": "chatcmpl-2",
            "object": "chat.completion",
            "choices": [
                {"index": 0, "message": {"role": "assistant", "content": "hello "}},
                {"index": 1, "message": {"role": "assistant", "content": "你好"}},
                {"index": 2, "message": {"role": "assistant", "content": None}},
            ],
        }
    ).encode()
    env.upstream.behavior = Behavior(body=body)
    resp = await env.client.post("/proxy", json=_payload(stream=False))
    assert resp.status_code == 200 and resp.content == body
    (result,) = await env.wait_results(1)
    assert result.usage is None and result.usage_source.value == "none"
    assert result.output_text == "hello 你好"
    assert result.output_text_len == len("hello 你好")


async def test_non_stream_invalid_json_from_upstream_is_502(env: Env) -> None:
    env.upstream.behavior = Behavior(body=b"<html>not json</html>")
    resp = await env.client.post("/proxy", json=_payload(stream=False))
    assert resp.status_code == 502
    assert resp.json()["error"]["code"] == "upstream_error"


async def test_non_stream_response_too_large_is_502(env: Env) -> None:
    env.upstream.behavior = Behavior(body=b'{"pad":"' + b"x" * 5000 + b'"}')
    resp = await env.client.post(
        "/proxy", json=_payload(stream=False), headers={"x-test-max-body": "1024"}
    )
    assert resp.status_code == 502


@pytest.mark.parametrize(
    ("upstream_status", "expected"), [(429, 429), (500, 502), (503, 502), (400, 400), (404, 404)]
)
async def test_non_stream_upstream_errors_are_mapped(
    env: Env, upstream_status: int, expected: int
) -> None:
    env.upstream.behavior = Behavior(status=upstream_status, body=b'{"error":{"message":"x"}}')
    resp = await env.client.post("/proxy", json=_payload(stream=False))
    assert resp.status_code == expected


# --------------------------------------------------------------------------- 流式保真


@pytest.mark.parametrize("piece_size", [1, 2, 3, 7, 31, 100, 100_000])
@pytest.mark.parametrize("heartbeat", [False, True])
async def test_stream_is_forwarded_byte_for_byte_whatever_the_chunking(
    env: Env, piece_size: int, heartbeat: bool
) -> None:
    stream = make_sse_stream(TOKENS, comment_heartbeat=heartbeat)
    env.upstream.behavior = Behavior(pieces=split_every(stream, piece_size))
    status, headers, raw = await _stream_post(env, _payload(stream=True))
    assert status == 200
    assert raw == stream  # 不重新序列化，字节原样
    assert headers["content-type"] == "text/event-stream; charset=utf-8"
    assert headers["cache-control"] == "no-cache"
    assert headers["x-accel-buffering"] == "no"
    assert headers["x-request-id"]
    events = parse_sse_data(raw)
    assert events[-1] == "[DONE]"
    assert json.loads(events[-2])["usage"]["prompt_tokens"] == 7

    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.COMPLETED
    assert result.usage is not None
    assert (result.usage.prompt_tokens, result.usage.completion_tokens) == (7, len(TOKENS))
    assert result.usage_source.value == "upstream"
    assert result.output_text == "".join(TOKENS)
    assert result.output_text_len == len("".join(TOKENS))


@pytest.mark.parametrize("piece_size", [1, 7, 61, 100_000])
async def test_bytes_after_done_are_neither_forwarded_nor_metered_whatever_the_split(
    env: Env, piece_size: int
) -> None:
    """一般-3：[DONE] 之后的尾随事件不论与 [DONE] 同包还是分包，转发与计量结果都一致。"""
    stream = make_sse_stream(TOKENS)
    late = (
        b'data: {"choices":[{"delta":{"content":"LATE"}}],'
        b'"usage":{"prompt_tokens":99,"completion_tokens":99}}\n\n'
    )
    env.upstream.behavior = Behavior(pieces=split_every(stream + late, piece_size))
    status, _, raw = await _stream_post(env, _payload(stream=True))
    assert status == 200 and raw == stream  # 尾随字节被丢弃
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.COMPLETED
    assert result.usage is not None
    assert (result.usage.prompt_tokens, result.usage.completion_tokens) == (7, len(TOKENS))
    assert result.output_text == "".join(TOKENS)


async def test_stream_forces_include_usage_and_drops_other_stream_options(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])])
    await _stream_post(
        env, _payload(stream=True, stream_options={"include_usage": False, "evil": 1})
    )
    sent = env.upstream.requests[0].json()
    assert sent["stream"] is True
    assert sent["stream_options"] == {"include_usage": True}
    assert sent["model"] == "up-model"


async def test_stream_without_usage_reports_usage_source_none(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a", "b"], include_usage=False)])
    await _stream_post(env, _payload(stream=True))
    (result,) = await env.wait_results(1)
    assert result.usage is None and result.usage_source.value == "none"
    assert result.output_text_len == 2


async def test_client_headers_are_never_forwarded_upstream(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])])
    await _stream_post(
        env,
        _payload(stream=True),
        headers={
            "Authorization": "Bearer fg-client-key-should-not-leak",
            "X-Mock-Config": '{"faults":{"server_error_prob":1}}',
            "Cookie": "session=abc",
            "X-Forwarded-For": "6.6.6.6",
            "X-Api-Key": "client-api-key",
        },
    )
    sent = env.upstream.requests[0].headers
    assert sent["authorization"] == f"Bearer {CHANNEL_SECRET}"
    assert sent["host"] == f"127.0.0.1:{env.upstream.port}"
    for name in ("x-mock-config", "cookie", "x-forwarded-for", "x-api-key", "x-request-id"):
        assert name not in sent
    assert "fg-client-key" not in json.dumps(sent)


async def test_response_does_not_forward_upstream_headers(env: Env) -> None:
    env.upstream.behavior = Behavior(
        pieces=[make_sse_stream(["a"])],
        headers={
            "Set-Cookie": "up=1",
            "X-Secret": CHANNEL_SECRET,
            "Authorization": f"Bearer {CHANNEL_SECRET}",
            "Server": "internal-gw",
        },
    )
    _, headers, raw = await _stream_post(env, _payload(stream=True))
    names = {name.lower() for name in headers}
    for name in ("set-cookie", "x-secret", "authorization"):
        assert name not in names
    assert CHANNEL_SECRET not in str(dict(headers)) and CHANNEL_SECRET.encode() not in raw


async def test_gateway_does_not_answer_200_before_first_upstream_chunk(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])], first_chunk_delay=0.6)
    started = time.monotonic()
    request = env.client.build_request("POST", "/proxy", json=_payload(stream=True))
    resp = await env.client.send(request, stream=True)
    headers_at = time.monotonic() - started
    try:
        assert resp.status_code == 200
        assert headers_at >= 0.55  # 响应头在首包之后才发出
        await resp.aread()
    finally:
        await resp.aclose()


# --------------------------------------------------------------------------- 首包前失败


async def test_pre_first_byte_429_keeps_retry_after_and_never_leaks(env: Env) -> None:
    env.upstream.behavior = Behavior(
        status=429,
        body=json.dumps(
            {
                "error": {
                    "message": f"rate limited for key {CHANNEL_SECRET} at http://10.0.0.5:8000/v1",
                    "type": "x",
                }
            }
        ).encode(),
        headers={
            "Retry-After": "7",
            "Authorization": f"Bearer {CHANNEL_SECRET}",
            "X-Internal": "http://10.0.0.5/x",
        },
    )
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 429
    assert resp.headers["retry-after"] == "7"
    assert resp.json()["error"]["code"] == "upstream_rate_limited"
    blob = resp.text + str(dict(resp.headers))
    for forbidden in (CHANNEL_SECRET, "10.0.0.5", "127.0.0.1", "Bearer"):
        assert forbidden not in blob
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.UPSTREAM_ERROR and result.status == 429


async def test_pre_first_byte_429_with_unsafe_retry_after_is_dropped(env: Env) -> None:
    env.upstream.behavior = Behavior(status=429, headers={"Retry-After": "soon; evil"})
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 429 and "retry-after" not in resp.headers


@pytest.mark.parametrize(
    ("upstream_status", "expected_status", "expected_code"),
    [
        (500, 502, "upstream_error"),
        (502, 502, "upstream_error"),
        (503, 502, "upstream_error"),
        (400, 400, "upstream_client_error"),
        (401, 502, "upstream_error"),
        (403, 502, "upstream_error"),
        (407, 502, "upstream_error"),
        (404, 404, "upstream_client_error"),
        (422, 422, "upstream_client_error"),
    ],
)
async def test_pre_first_byte_status_mapping_and_sanitised_body(
    env: Env, upstream_status: int, expected_status: int, expected_code: str
) -> None:
    leak = f"boom {CHANNEL_SECRET} @ 169.254.169.254 internal.corp.local:9000"
    env.upstream.behavior = Behavior(
        status=upstream_status,
        body=json.dumps({"error": {"message": leak, "type": "t", "code": CHANNEL_SECRET}}).encode(),
        headers={"X-Echo-Auth": f"Bearer {CHANNEL_SECRET}"},
    )
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == expected_status != 200
    assert resp.json()["error"]["code"] == expected_code
    blob = resp.text + str(dict(resp.headers))
    for forbidden in (CHANNEL_SECRET, "169.254", "internal.corp", "127.0.0.1"):
        assert forbidden not in blob


async def test_pre_first_byte_connection_refused_is_502(env: Env) -> None:
    dead = FakeUpstream()
    await dead.start()
    dead_url = dead.base_url
    await dead.stop()
    resp = await env.client.post(
        "/proxy", json=_payload(stream=True), headers={"x-test-upstream-base": dead_url}
    )
    assert resp.status_code == 502
    assert resp.json()["error"]["code"] == "upstream_error"
    assert "127.0.0.1" not in resp.text


@pytest.mark.parametrize(
    "behavior",
    [
        Behavior(pieces=[make_sse_stream(["a"])], first_chunk_delay=3.0),
        Behavior(pieces=[make_sse_stream(["a"])], header_delay=3.0),
        Behavior(hang_before_headers=True),
    ],
    ids=["slow-first-chunk", "slow-headers", "hang"],
)
async def test_pre_first_byte_timeout_is_504_and_closes_upstream(
    env: Env, behavior: Behavior
) -> None:
    env.upstream.behavior = behavior
    started = time.monotonic()
    resp = await env.client.post(
        "/proxy", json=_payload(stream=True), headers={"x-test-timeout-ms": "400"}
    )
    assert resp.status_code == 504
    assert 0.35 <= time.monotonic() - started < 2.0
    assert resp.json()["error"]["code"] == "upstream_timeout"
    assert await env.upstream.wait_disconnect(1.0)  # 超时后上游连接被关闭


async def test_stream_request_answered_with_json_is_502(env: Env) -> None:
    env.upstream.behavior = Behavior(body=b'{"id":"x","choices":[]}')
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 502


async def test_empty_stream_is_502(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[b": only a comment\n\n"])
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 502


async def test_error_object_as_first_event_is_502(env: Env) -> None:
    err = b'data: {"error":{"message":"overloaded sk-leak","type":"x"}}\n\n'
    env.upstream.behavior = Behavior(pieces=[err])
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 502 and "sk-leak" not in resp.text


async def test_redirects_are_not_followed(env: Env) -> None:
    env.upstream.behavior = Behavior(
        status=302, headers={"Location": "http://169.254.169.254/latest/meta-data"}
    )
    resp = await env.client.post("/proxy", json=_payload(stream=True))
    assert resp.status_code == 502
    assert "169.254" not in resp.text + str(dict(resp.headers))
    assert len(env.upstream.requests) == 1


# --------------------------------------------------------------------------- 首包后断流


@pytest.mark.parametrize("mode", ["rst", "fin", "no_done", "stall"])
async def test_mid_stream_upstream_break_ends_client_stream_safely(env: Env, mode: str) -> None:
    full = make_sse_stream(TOKENS)
    events = [e + b"\n\n" for e in full.split(b"\n\n") if e]
    head, rest = events[:4], events[4:]
    headers: dict[str, str] = {}
    behavior = Behavior(pieces=head)
    if mode == "rst":
        behavior = Behavior(pieces=head, abort_after_pieces=len(head))
    elif mode == "fin":
        behavior = Behavior(pieces=head, close_after_pieces=len(head))
    elif mode == "no_done":
        behavior = Behavior(pieces=events[:-1])  # 正常结束 chunked，但缺 [DONE]
        head = events[:-1]
    elif mode == "stall":
        behavior = Behavior(pieces=head, hang_after_pieces=True)
        headers["x-test-chunk-timeout"] = "0.4"
    env.upstream.behavior = behavior
    del rest

    started = time.monotonic()
    status, _, raw = await asyncio.wait_for(
        _stream_post(env, _payload(stream=True), headers or None), timeout=5.0
    )
    assert status == 200
    # 已发出的部分原样到达；随后是脱敏错误事件（让 SDK 感知截断），且没有 [DONE]
    assert raw == b"".join(head) + UPSTREAM_INTERRUPTED_EVENT
    assert b"[DONE]" not in raw
    assert time.monotonic() - started < 3.0  # 不挂起
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.UPSTREAM_ABORTED
    assert result.status == 200 and result.ttft_ms is not None


async def test_interrupted_stream_error_event_is_sanitised_and_well_formed(env: Env) -> None:
    secret_upstream = b'data: {"error":{"message":"boom sk-leak at 10.1.2.3"}}\n\n'
    head = make_sse_stream(["a"], done=False, include_usage=False)
    env.upstream.behavior = Behavior(pieces=[head, secret_upstream], abort_after_pieces=2)
    _, _, raw = await _stream_post(env, _payload(stream=True))
    tail = raw[len(head) + len(secret_upstream) :]
    assert tail == UPSTREAM_INTERRUPTED_EVENT
    assert json.loads(parse_sse_data(tail)[0]) == {
        "error": {
            "message": "The upstream stream was interrupted.",
            "type": "upstream_error",
            "code": "upstream_aborted",
        }
    }


async def test_interrupted_mid_event_gets_a_blank_line_before_the_error_event(env: Env) -> None:
    head = make_sse_stream(["a"], done=False, include_usage=False)
    partial = b'data: {"choices":[{"delta":{"con'
    env.upstream.behavior = Behavior(pieces=[head, partial], abort_after_pieces=2)
    _, _, raw = await _stream_post(env, _payload(stream=True))
    assert raw == head + partial + b"\n\n" + UPSTREAM_INTERRUPTED_EVENT
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.UPSTREAM_ABORTED


async def test_error_event_write_failure_does_not_change_result_or_release(env: Env) -> None:
    head = make_sse_stream(["a"], done=False, include_usage=False)
    env.upstream.behavior = Behavior(pieces=[head], abort_after_pieces=1)
    response = _direct_response(env)
    sent: list[dict[str, Any]] = []
    attempts = 0

    async def receive() -> dict[str, Any]:
        await asyncio.Event().wait()
        return {}

    async def send(message: dict[str, Any]) -> None:
        nonlocal attempts
        if message.get("body") == UPSTREAM_INTERRUPTED_EVENT:
            attempts += 1
            raise OSError("client gone")
        sent.append(message)

    await response({"type": "http", "state": {}}, receive, send)  # type: ignore[arg-type]
    (result,) = await env.wait_results(1)
    assert attempts == 1
    assert result.outcome is Outcome.UPSTREAM_ABORTED and result.status == 200  # 与不发事件时一致
    assert not [m for m in sent if m.get("more_body") is False]  # 客户端已走：不再尝试结束帧
    assert await wait_until(lambda: (get_pool_stats(env.upstream_client) or _EMPTY).borrowed == 0)


async def test_error_event_is_not_attempted_when_client_is_already_gone(env: Env) -> None:
    state = _RunState(t0=time.monotonic())
    state.client_gone = True
    sent: list[dict[str, Any]] = []

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await _direct_response(env)._send_interrupted_event(send, state)  # type: ignore[arg-type]  # noqa: SLF001
    assert sent == []


async def test_oversized_sse_line_after_first_event_ends_stream_as_upstream_error(
    env: Env,
) -> None:
    first = make_sse_stream(["a"], done=False, include_usage=False)
    env.upstream.behavior = Behavior(pieces=[first, b"data: " + b"x" * 5000])
    status, _, raw = await _stream_post(env, _payload(stream=True), {"x-test-max-line": "2048"})
    assert status == 200 and raw == first + UPSTREAM_INTERRUPTED_EVENT  # 超限数据不转发
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.UPSTREAM_ERROR


async def test_oversized_first_line_is_502(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[b"data: " + b"x" * 5000])
    resp = await env.client.post(
        "/proxy", json=_payload(stream=True), headers={"x-test-max-line": "2048"}
    )
    assert resp.status_code == 502


@pytest.mark.parametrize(
    "line", [b": keep-alive\n\n", b"event: ping\n\n", b"id: 7\n", b"retry: 1000\n\n"]
)
async def test_endless_noise_before_first_event_is_a_502_within_the_cap(
    env: Env, line: bytes
) -> None:
    """严重-1：上游只发无限注释/ping 行时，网关在缓冲上限内返回 502 并关闭上游。"""
    env.upstream.behavior = Behavior(endless_event=line * 64)
    started = time.monotonic()
    resp = await env.client.post(
        "/proxy",
        json=_payload(stream=True),
        headers={"x-test-max-line": "2048", "x-test-timeout-ms": "20000"},
    )
    assert resp.status_code == 502
    assert time.monotonic() - started < 5.0  # 远小于首包超时：由缓冲上限而非超时终止
    assert resp.json()["error"]["code"] == "upstream_error"
    assert await env.upstream.wait_disconnect(2.0)  # 超限即关闭上游连接
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.UPSTREAM_ERROR and result.status == 502


async def test_request_body_is_released_once_it_has_been_sent(env: Env) -> None:
    """建议-1：流式响应进行期间，网关不再驻留已发送完毕的上游请求体（最高 8 MiB）。

    bytes 对象不能被弱引用，这里用引用计数证明：除测试自己的局部变量外，没有任何对象持有它。
    """
    env.upstream.behavior = Behavior(endless_event=b'data: {"choices":[]}\n\n')
    payload_bytes = json.dumps({**_payload(stream=True), "pad": "x" * 4096}).encode()
    body = bytes(bytearray(payload_bytes))  # 全新的 bytes 对象（不与任何常量共享）
    upstream = UpstreamRequest(
        url=env.upstream.base_url + "/v1/chat/completions",
        headers={"Content-Type": "application/json", "Authorization": "Bearer sk-x"},
        body=body,
        stream=True,
    )
    response = ProxyResponse(
        client=env.upstream_client,
        upstream=upstream,
        ctx=ProxyContext("rid", str(uuid.uuid4()), 1, 2, 3, "gpt-x", True),
        limits=ProxyLimits(3.0, 5.0, 5.0, 1 << 20, 1 << 20),
        on_result=lambda r: _append(env.results, r),
    )
    del upstream
    held_before_send = sys.getrefcount(body)
    assert held_before_send > 2  # 发送前：ProxyResponse 持有请求体
    sent: list[dict[str, Any]] = []
    never = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await never.wait()
        return {}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    task = asyncio.ensure_future(response({"type": "http", "state": {}}, receive, send))  # type: ignore[arg-type]
    try:
        assert await wait_until(lambda: len(sent) >= 2, timeout=3.0)  # 上游已在流式返回
        for _ in range(3):
            gc.collect()
            await asyncio.sleep(0)
        # 流仍在进行，但请求体已无其他引用：只剩局部变量 body 与 getrefcount 的实参
        assert sys.getrefcount(body) == 2
        received = env.upstream.requests[0]
        assert received.body == payload_bytes  # 上游收到的内容完全一致
        assert received.headers["content-length"] == str(len(payload_bytes))
        assert "transfer-encoding" not in received.headers
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    await env.wait_results(1)


async def test_released_request_body_cannot_be_sent_twice(env: Env) -> None:
    response = _direct_response(env, stream=False)
    env.upstream.behavior = Behavior(body=b'{"choices":[]}')
    state = _RunState(t0=time.monotonic())
    first = await response._send_upstream(state)  # noqa: SLF001
    await first.aclose()
    with pytest.raises(RuntimeError, match="already been released"):
        await response._send_upstream(state)  # noqa: SLF001


# --------------------------------------------------------------------------- 一般-4：客户端写超时


def test_write_timeout_comes_from_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)  # 不读取仓库根目录的 .env
    monkeypatch.delenv("UPSTREAM_CLIENT_WRITE_TIMEOUT_SECONDS", raising=False)
    assert Settings().upstream_client_write_timeout_seconds == 60.0
    monkeypatch.setenv("UPSTREAM_CLIENT_WRITE_TIMEOUT_SECONDS", "7.5")
    limits = ProxyLimits.from_settings(Settings(), channel_timeout_ms=1000)
    assert limits.client_write_timeout_s == 7.5
    monkeypatch.setenv("UPSTREAM_CLIENT_WRITE_TIMEOUT_SECONDS", "0")
    with pytest.raises(ValueError):
        Settings()


@pytest.mark.parametrize("hang_at", ["start", "first_body", "later_body"])
async def test_stalled_client_write_times_out_and_releases_upstream(env: Env, hang_at: str) -> None:
    """send 永远不返回（慢读/半开连接）：写超时 → client_disconnected → 上游连接立即释放。"""
    env.upstream.behavior = Behavior(
        endless_event=b'data: {"choices":[{"delta":{"content":"z"}}]}\n\n'
    )
    response = _direct_response(env, client_write_timeout_s=0.3)
    forever = asyncio.Event()
    calls = 0

    async def receive() -> dict[str, Any]:
        await forever.wait()  # 客户端从不发 FIN：watcher 永不唤醒
        return {}

    async def send(message: dict[str, Any]) -> None:
        nonlocal calls
        calls += 1
        hang_on = {"start": 1, "first_body": 2, "later_body": 5}[hang_at]
        if calls >= hang_on:
            await forever.wait()

    started = time.monotonic()
    await asyncio.wait_for(response({"type": "http", "state": {}}, receive, send), 5.0)  # type: ignore[arg-type]
    elapsed = time.monotonic() - started
    assert 0.25 <= elapsed < 2.0  # 约等于写超时，而不是无限期挂起
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.CLIENT_DISCONNECTED
    assert result.status == 200
    assert await env.upstream.wait_disconnect(1.0)  # 上游连接被立即关闭
    assert await wait_until(lambda: (get_pool_stats(env.upstream_client) or _EMPTY).borrowed == 0)


async def test_stalled_end_write_keeps_the_completed_outcome(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])])
    response = _direct_response(env, client_write_timeout_s=0.3)
    forever = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await forever.wait()
        return {}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body" and message.get("more_body") is False:
            await forever.wait()  # 结束帧写不出去

    await asyncio.wait_for(response({"type": "http", "state": {}}, receive, send), 5.0)  # type: ignore[arg-type]
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.COMPLETED  # 上游流确已完整结束，不改写成断连
    assert await wait_until(lambda: (get_pool_stats(env.upstream_client) or _EMPTY).borrowed == 0)


async def test_stalled_error_response_write_does_not_hang_the_request(env: Env) -> None:
    env.upstream.behavior = Behavior(status=500, body=b"{}")
    response = _direct_response(env, client_write_timeout_s=0.3)
    forever = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await forever.wait()
        return {}

    async def send(message: dict[str, Any]) -> None:
        await forever.wait()

    await asyncio.wait_for(response({"type": "http", "state": {}}, receive, send), 5.0)  # type: ignore[arg-type]
    (result,) = await env.wait_results(1)
    assert result.status == 502 and result.outcome is Outcome.UPSTREAM_ERROR


async def test_client_that_never_reads_cannot_pin_the_upstream_connection(env: Env) -> None:
    """真实 socket：客户端发完请求后既不读取也不断开（小接收缓冲区），网关写超时后释放上游。"""
    event = b'data: {"choices":[{"delta":{"content":"' + b"x" * 200_000 + b'"}}]}\n\n'
    env.upstream.behavior = Behavior(endless_event=event, chunk_interval=0.001)
    host, port = env.url.removeprefix("http://").split(":")
    body = json.dumps(_payload(stream=True)).encode()
    request = (
        f"POST /proxy HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\nx-test-write-timeout: 0.5\r\n"
        "x-test-chunk-timeout: 30\r\n\r\n"
    ).encode() + body

    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)  # 小接收窗口：很快就写不动
    sock.setblocking(False)
    try:
        await loop.sock_connect(sock, (host, int(port)))
        await loop.sock_sendall(sock, request)  # 之后一个字节都不读，也不 close
        assert await wait_until(lambda: len(env.upstream.requests) == 1, timeout=3.0)
        started = time.monotonic()
        (result,) = await env.wait_results(1, timeout=12.0)
        assert time.monotonic() - started < 10.0
        assert result.outcome is Outcome.CLIENT_DISCONNECTED and result.status == 200
        assert await env.upstream.wait_disconnect(2.0)  # 上游连接已释放
        assert await wait_until(lambda: env.upstream.active_streams == 0, timeout=2.0)
        assert await wait_until(
            lambda: (get_pool_stats(env.upstream_client) or _EMPTY).borrowed == 0, timeout=2.0
        )
    finally:
        sock.close()


# --------------------------------------------------------------------------- 断连


async def test_client_disconnect_mid_stream_closes_upstream_within_one_second(env: Env) -> None:
    env.upstream.behavior = Behavior(
        endless_event=b'data: {"choices":[{"delta":{"content":"z"}}]}\n\n'
    )
    async with env.client.stream("POST", "/proxy", json=_payload(stream=True)) as resp:
        assert resp.status_code == 200
        received = 0
        async for chunk in resp.aiter_raw():
            received += len(chunk)
            if received > 200:
                break
        disconnected_at = time.monotonic()
    # 退出 stream 上下文即关闭客户端连接
    assert await env.upstream.wait_disconnect(1.0), "upstream connection was not closed"
    assert env.upstream.last_disconnect_at is not None
    assert env.upstream.last_disconnect_at - disconnected_at < 1.0
    assert await wait_until(lambda: env.upstream.active_streams == 0, timeout=1.0)
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.CLIENT_DISCONNECTED and result.status == 200
    assert result.output_text_len > 0


@pytest.mark.parametrize(
    "behavior",
    [
        Behavior(pieces=[make_sse_stream(["a"])], first_chunk_delay=10.0),
        Behavior(hang_before_headers=True),
    ],
    ids=["before-first-chunk", "before-headers"],
)
async def test_client_disconnect_before_first_chunk_closes_upstream(
    env: Env, behavior: Behavior
) -> None:
    env.upstream.behavior = behavior
    task = asyncio.ensure_future(
        env.client.post(
            "/proxy", json=_payload(stream=True), headers={"x-test-timeout-ms": "30000"}
        )
    )
    assert await wait_until(lambda: len(env.upstream.requests) == 1, timeout=2.0)
    await asyncio.sleep(0.1)
    cancelled_at = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await env.upstream.wait_disconnect(1.0)
    assert env.upstream.last_disconnect_at is not None
    assert env.upstream.last_disconnect_at - cancelled_at < 1.0
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.CLIENT_DISCONNECTED and result.status == 499
    assert result.ttft_ms is None


async def test_result_is_recorded_even_if_cancelled_twice(env: Env) -> None:
    """直接驱动 ASGI：连续两次 cancel 外层任务，收尾（shield）仍必须完成并记录结果。"""
    env.upstream.behavior = Behavior(endless_event=b'data: {"choices":[]}\n\n')
    upstream = OpenAICompatAdapter().build_request(
        base_url=env.upstream.base_url,
        api_key=CHANNEL_SECRET,
        upstream_model="m",
        payload=_payload(stream=True),
    )
    ctx = ProxyContext("rid", str(uuid.uuid4()), 1, 2, 3, "gpt-x", True)

    async def on_result(result: StreamResult) -> None:
        await asyncio.sleep(0.05)  # 收尾里的 await 也不能被取消打断
        env.results.append(result)

    response = ProxyResponse(
        client=env.upstream_client,
        upstream=upstream,
        ctx=ctx,
        limits=ProxyLimits(3.0, 5.0, 5.0, 1 << 20, 1 << 20),
        on_result=on_result,
    )
    sent: list[dict[str, Any]] = []
    never = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await never.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    task = asyncio.ensure_future(response({"type": "http", "state": {}}, receive, send))  # type: ignore[arg-type]
    assert await wait_until(lambda: len(sent) >= 2, timeout=2.0)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.CLIENT_DISCONNECTED
    assert await env.upstream.wait_disconnect(1.0)


async def test_send_failure_is_treated_as_client_disconnect(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=split_every(make_sse_stream(TOKENS), 40))
    upstream = OpenAICompatAdapter().build_request(
        base_url=env.upstream.base_url,
        api_key=CHANNEL_SECRET,
        upstream_model="m",
        payload=_payload(stream=True),
    )
    ctx = ProxyContext("rid", str(uuid.uuid4()), 1, 2, 3, "gpt-x", True)
    response = ProxyResponse(
        client=env.upstream_client,
        upstream=upstream,
        ctx=ctx,
        limits=ProxyLimits(3.0, 5.0, 5.0, 1 << 20, 1 << 20),
        on_result=lambda r: _append(env.results, r),
    )
    calls = 0

    async def receive() -> dict[str, Any]:
        await asyncio.Event().wait()
        return {}

    async def send(message: dict[str, Any]) -> None:
        nonlocal calls
        calls += 1
        if calls >= 3:
            raise OSError("client gone")

    await response({"type": "http", "state": {}}, receive, send)  # type: ignore[arg-type]
    (result,) = await env.wait_results(1)
    assert result.outcome is Outcome.CLIENT_DISCONNECTED


async def _append(target: list[StreamResult], item: StreamResult) -> None:
    target.append(item)


# --------------------------------------------------------------------------- 并发 / TTFT


async def test_100_concurrent_streams_all_succeed_without_connection_leaks(env: Env) -> None:
    stream = make_sse_stream([f"t{i}" for i in range(10)])
    env.upstream.behavior = Behavior(pieces=split_every(stream, 50), chunk_interval=0.005)

    async def one() -> tuple[int, bytes]:
        status, _, raw = await _stream_post(env, _payload(stream=True))
        return status, raw

    outcomes = await asyncio.gather(*(one() for _ in range(100)))
    assert all(status == 200 and raw == stream for status, raw in outcomes)
    results = await env.wait_results(100, timeout=5.0)
    assert all(r.outcome is Outcome.COMPLETED for r in results)
    assert len(env.upstream.requests) == 100

    def idle() -> bool:
        stats = get_pool_stats(env.upstream_client)
        return stats is not None and stats.borrowed == 0 and env.upstream.active_streams == 0

    assert await wait_until(idle, timeout=3.0), get_pool_stats(env.upstream_client)
    stats = get_pool_stats(env.upstream_client)
    assert stats is not None and stats.borrowed == 0
    # keep-alive 连接被复用/回收：假上游活跃连接数不超过连接池总数
    assert env.upstream.active_connections <= stats.total + 1


async def test_ttft_is_measured_from_upstream_request_to_first_chunk(env: Env) -> None:
    env.upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])], first_chunk_delay=2.0)
    started = time.monotonic()
    await _stream_post(env, _payload(stream=True), {"x-test-timeout-ms": "10000"})
    total = (time.monotonic() - started) * 1000
    (result,) = await env.wait_results(1)
    assert result.ttft_ms is not None
    assert 1950 <= result.ttft_ms <= 2400
    assert result.ttft_ms <= result.latency_ms <= total + 50


# --------------------------------------------------------------------------- 日志


async def test_proxy_result_log_has_contract_fields_and_no_secrets_or_content(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    secret_text = "TOP-SECRET-USER-CONTENT"
    env.upstream.behavior = Behavior(pieces=[make_sse_stream([secret_text, "x"])])
    with caplog.at_level(logging.INFO, logger="fluxgate.core.proxy.stream_proxy"):
        await _stream_post(
            env,
            {**_payload(stream=True), "messages": [{"role": "user", "content": secret_text}]},
            {"Authorization": "Bearer fg-client-key-xyz"},
        )
        await env.wait_results(1)
    records = [r for r in caplog.records if getattr(r, "event", None) == "proxy_result"]
    assert len(records) == 1
    rendered = json.loads(JsonLogFormatter().format(records[0]))
    ctx = env.contexts[0]
    assert rendered["event"] == "proxy_result"
    assert rendered["request_id"] == ctx.request_id
    assert rendered["internal_request_id"] == ctx.internal_request_id
    uuid.UUID(rendered["internal_request_id"], version=4)
    assert rendered["internal_request_id"] != rendered["request_id"]
    assert rendered["model"] == "gpt-x"
    assert (rendered["channel_id"], rendered["tenant_id"], rendered["api_key_id"]) == (33, 11, 22)
    assert rendered["stream"] is True
    assert rendered["status"] == 200 and rendered["outcome"] == "completed"
    assert isinstance(rendered["ttft_ms"], int) and isinstance(rendered["latency_ms"], int)
    assert rendered["usage_source"] == "upstream"
    text = json.dumps(rendered, ensure_ascii=False)
    for forbidden in (secret_text, CHANNEL_SECRET, "fg-client-key", "Bearer"):
        assert forbidden not in text


async def test_proxy_result_log_marks_upstream_aborted(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    pieces = [make_sse_stream(["a"], done=False, include_usage=False)]
    env.upstream.behavior = Behavior(pieces=pieces, abort_after_pieces=1)
    with caplog.at_level(logging.INFO, logger="fluxgate.core.proxy.stream_proxy"):
        await _stream_post(env, _payload(stream=True))
        await env.wait_results(1)
    (record,) = [r for r in caplog.records if getattr(r, "event", None) == "proxy_result"]
    assert rec(record, "outcome") == "upstream_aborted"
    assert record.levelno == logging.WARNING


# --------------------------------------------------------------------------- 一般-1：收尾与停机


async def test_wait_for_disconnect_treats_oserror_as_disconnect() -> None:
    async def broken_receive() -> dict[str, Any]:
        raise ConnectionResetError("reset by peer")

    state = _RunState(t0=time.monotonic())
    await asyncio.wait_for(_wait_for_disconnect(broken_receive, state), 1.0)
    assert state.client_gone

    sent_disconnect = _RunState(t0=time.monotonic())

    async def receive() -> dict[str, Any]:
        return {"type": "http.disconnect"}

    await _wait_for_disconnect(receive, sent_disconnect)
    assert sent_disconnect.client_gone


@pytest.mark.parametrize("exc_type", [OSError, RuntimeError], ids=["oserror", "runtimeerror"])
async def test_receive_failure_leaves_no_unretrieved_task_exception(
    env: Env, exc_type: type[Exception]
) -> None:
    loop = asyncio.get_running_loop()
    problems: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: problems.append(context))
    try:
        env.upstream.behavior = Behavior(endless_event=b'data: {"choices":[]}\n\n')
        response = _direct_response(env)

        async def receive() -> dict[str, Any]:
            await asyncio.sleep(0.2)
            raise exc_type("receive channel broke")

        async def send(message: dict[str, Any]) -> None:
            return None

        await asyncio.wait_for(response({"type": "http", "state": {}}, receive, send), 5.0)  # type: ignore[arg-type]
        for _ in range(3):
            gc.collect()
            await asyncio.sleep(0)
        assert problems == []  # 没有 “Task exception was never retrieved”
        (result,) = await env.wait_results(1)
        assert result.outcome is Outcome.CLIENT_DISCONNECTED
        assert await env.upstream.wait_disconnect(1.0)  # receive 失效 = 断开：上游连接被关闭
    finally:
        loop.set_exception_handler(None)


async def test_failed_background_finalize_is_logged_and_never_left_unretrieved(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    loop = asyncio.get_running_loop()
    problems: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: problems.append(context))
    response = _direct_response(env)

    async def broken_finalize(_state: _RunState) -> None:
        await asyncio.sleep(0.05)
        raise RuntimeError("finalize exploded")

    monkeypatch.setattr(response, "_finalize", broken_finalize)
    try:
        with caplog.at_level(logging.ERROR, logger="fluxgate.core.proxy.stream_proxy"):
            waiter = asyncio.ensure_future(
                response._finalize_shielded(_RunState(t0=time.monotonic()))  # noqa: SLF001
            )
            await asyncio.sleep(0)
            waiter.cancel()  # 外层被取消：之后没有任何人 await 收尾任务
            with pytest.raises(asyncio.CancelledError):
                await waiter
            assert await drain_background_tasks(2.0) == 0
            for _ in range(3):
                gc.collect()
                await asyncio.sleep(0)
        assert problems == []
        assert any("finalize task failed" in record.getMessage() for record in caplog.records)
    finally:
        loop.set_exception_handler(None)


async def test_drain_background_tasks_lets_inflight_finalizers_complete(env: Env) -> None:
    """停机场景：连续取消在途流 → 收尾（含慢结算回调）仍必须在 drain 内完成，之后才能关资源。"""
    env.upstream.behavior = Behavior(endless_event=b'data: {"choices":[]}\n\n')
    settled: list[StreamResult] = []

    async def slow_settle(result: StreamResult) -> None:
        await asyncio.sleep(0.3)  # 模拟 M4 的 Redis/MySQL 结算
        settled.append(result)

    response = _direct_response(env, on_result=slow_settle)
    sent: list[dict[str, Any]] = []
    never = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await never.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    task = asyncio.ensure_future(response({"type": "http", "state": {}}, receive, send))  # type: ignore[arg-type]
    assert await wait_until(lambda: len(sent) >= 2, timeout=2.0)
    task.cancel()
    await asyncio.sleep(0.05)  # 收尾任务已启动并停在慢回调里
    task.cancel()  # 停机时的二次取消：外层任务退出，但 shield 内的收尾继续在后台运行
    with pytest.raises(asyncio.CancelledError):
        await task
    assert settled == []  # 回调仍在后台运行
    assert await drain_background_tasks(5.0) == 0
    assert len(settled) == 1 and settled[0].outcome is Outcome.CLIENT_DISCONNECTED
    await env.upstream_client.aclose()  # 排空之后才关闭资源（与 lifespan 顺序一致）
    assert await env.upstream.wait_disconnect(1.0)


async def test_drain_background_tasks_times_out_and_reports_unfinished(env: Env) -> None:
    release = asyncio.Event()

    async def blocked() -> None:
        await release.wait()

    blocker: asyncio.Future[None] = asyncio.ensure_future(blocked())
    _BACKGROUND_TASKS.add(blocker)
    blocker.add_done_callback(_on_background_done)
    try:
        started = time.monotonic()
        assert await drain_background_tasks(0.1) == 1
        assert 0.09 <= time.monotonic() - started < 1.0
    finally:
        release.set()
        await blocker
    assert await drain_background_tasks(0.1) == 0
    assert blocker not in _BACKGROUND_TASKS
