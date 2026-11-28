"""Mock LLM FastAPI 端点契约单元测试（基于 httpx.ASGITransport，无需外部服务）。"""

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from mock_upstream.app import create_app

pytestmark = pytest.mark.unit


def _parse_sse_events(raw_text: str) -> list[str]:
    """解析 SSE 文本流中每条 ``data: ...`` 载荷。"""
    events: list[str] = []
    for block in raw_text.split("\n\n"):
        if not block:
            continue
        assert block.startswith("data: "), f"Unexpected SSE block: {block!r}"
        events.append(block[len("data: ") :])
    return events


@pytest.fixture
async def mock_client() -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(
        {
            "MOCK_FIRST_TOKEN_DELAY_MS": "0",
            "MOCK_TOKENS_PER_SECOND": "0",
            "MOCK_OUTPUT_TOKENS": "5",
        }
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://mockserver") as ac:
        yield ac


async def test_healthz_and_config_get_put_validation(mock_client: httpx.AsyncClient) -> None:
    health = await mock_client.get("/healthz")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}

    cfg = (await mock_client.get("/mock/config")).json()
    assert cfg["first_token_delay_ms"] == 0
    assert cfg["tokens_per_second"] == 0.0
    assert cfg["output_tokens"] == 5

    # PUT /mock/config 整体覆盖（未传字段恢复 schema 默认值）
    put_resp = await mock_client.put(
        "/mock/config",
        json={"first_token_delay_ms": 0, "tokens_per_second": 0, "output_tokens": 8, "seed": 99},
    )
    assert put_resp.status_code == 200
    updated = put_resp.json()
    assert updated["output_tokens"] == 8
    assert updated["seed"] == 99
    assert updated["include_usage"] is True
    assert updated["faults"]["abort_after_tokens"] == 5

    # 非法配置 -> 422 OpenAI 错误格式
    bad_resp = await mock_client.put(
        "/mock/config",
        json={"faults": {"rate_limit_prob": 1.5}},
    )
    assert bad_resp.status_code == 422
    err = bad_resp.json()["error"]
    assert err["type"] == "invalid_request_error"
    assert err["code"] == "validation_error"

    # /healthz 与 /mock/config 不计入 requests_total
    stats = (await mock_client.get("/mock/stats")).json()
    assert stats["requests_total"] == 0
    assert stats["last_request"] is None


async def test_non_streaming_completion_and_usage_toggle(mock_client: httpx.AsyncClient) -> None:
    req_body = {
        "model": "gpt-4o-mini",
        "messages": [
            {"role": "system", "content": "be concise"},  # 2 + 3 = 5
            {"role": "user", "content": "one two three"},  # 3 + 3 = 6
        ],
        "stream": False,
    }
    resp = await mock_client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer sk-upstream-key-8899"},
        json=req_body,
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["id"] == "chatcmpl-mock-1"
    assert data["object"] == "chat.completion"
    assert data["model"] == "gpt-4o-mini"
    assert data["choices"] == [
        {
            "index": 0,
            "message": {"role": "assistant", "content": "tok0 tok1 tok2 tok3 tok4"},
            "finish_reason": "stop",
        }
    ]
    assert data["usage"] == {
        "prompt_tokens": 11,
        "completion_tokens": 5,
        "total_tokens": 16,
    }

    # include_usage=false 时非流式省略 usage 字段；max_tokens=3 时截断为 length
    resp_no_usage = await mock_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Config": json.dumps({"include_usage": False})},
        json={**req_body, "max_tokens": 3},
    )
    assert resp_no_usage.status_code == 200
    body_no_usage = resp_no_usage.json()
    assert "usage" not in body_no_usage
    assert body_no_usage["id"] == "chatcmpl-mock-2"
    assert body_no_usage["choices"][0]["message"]["content"] == "tok0 tok1 tok2"
    assert body_no_usage["choices"][0]["finish_reason"] == "length"


@pytest.mark.parametrize(
    ("req_include_usage", "cfg_include_usage", "expect_usage_chunk"),
    [
        (True, True, True),
        (True, False, False),
        (False, True, False),
        (None, True, False),
    ],
)
async def test_streaming_chunks_and_usage_switch_matrix(
    mock_client: httpx.AsyncClient,
    req_include_usage: bool | None,
    cfg_include_usage: bool,
    expect_usage_chunk: bool,
) -> None:
    payload: dict[str, Any] = {
        "model": "qwen-plus",
        "messages": [{"role": "user", "content": "hi there"}],  # 2 + 3 = 5
        "stream": True,
    }
    if req_include_usage is not None:
        payload["stream_options"] = {"include_usage": req_include_usage}

    resp = await mock_client.post(
        "/v1/chat/completions",
        headers={
            "X-Mock-Config": json.dumps({"output_tokens": 3, "include_usage": cfg_include_usage})
        },
        json=payload,
    )
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")

    events = _parse_sse_events(resp.text)
    assert events[-1] == "[DONE]"
    chunks = [json.loads(ev) for ev in events[:-1]]

    # 首块 role 块
    assert chunks[0]["object"] == "chat.completion.chunk"
    assert chunks[0]["model"] == "qwen-plus"
    assert chunks[0]["choices"] == [
        {"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": None}
    ]

    # 3 个逐 token 块
    token_chunks = chunks[1:4]
    assert [c["choices"][0]["delta"]["content"] for c in token_chunks] == ["tok0", " tok1", " tok2"]
    assert all(c["choices"][0]["finish_reason"] is None for c in token_chunks)

    # finish_reason 块
    assert chunks[4]["choices"] == [{"index": 0, "delta": {}, "finish_reason": "stop"}]

    if expect_usage_chunk:
        assert len(chunks) == 6
        assert chunks[5]["choices"] == []
        assert chunks[5]["usage"] == {
            "prompt_tokens": 5,
            "completion_tokens": 3,
            "total_tokens": 8,
        }
    else:
        assert len(chunks) == 5
        assert all("usage" not in c for c in chunks)


async def test_override_priority_env_vs_put_config_vs_header() -> None:
    """验证优先级：X-Mock-Config > PUT /mock/config > MOCK_* 环境变量 > 默认值。"""
    app = create_app(
        {
            "MOCK_FIRST_TOKEN_DELAY_MS": "0",
            "MOCK_TOKENS_PER_SECOND": "0",
            "MOCK_OUTPUT_TOKENS": "4",
        }
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://mockserver",
    ) as client:
        req = {"model": "m1", "messages": [{"role": "user", "content": "a"}]}

        # 1) 启动取自 MOCK_OUTPUT_TOKENS=4
        r1 = (await client.post("/v1/chat/completions", json=req)).json()
        assert r1["usage"]["completion_tokens"] == 4

        # 2) PUT /mock/config 覆盖为 7
        await client.put(
            "/mock/config",
            json={"first_token_delay_ms": 0, "tokens_per_second": 0, "output_tokens": 7},
        )
        r2 = (await client.post("/v1/chat/completions", json=req)).json()
        assert r2["usage"]["completion_tokens"] == 7

        # 3) X-Mock-Config 单请求覆盖为 2，且不污染后续全局配置
        r3 = (
            await client.post(
                "/v1/chat/completions",
                headers={"X-Mock-Config": '{"output_tokens": 2}'},
                json=req,
            )
        ).json()
        assert r3["usage"]["completion_tokens"] == 2

        r4 = (await client.post("/v1/chat/completions", json=req)).json()
        assert r4["usage"]["completion_tokens"] == 7


async def test_fault_injection_shapes_and_retry_after(mock_client: httpx.AsyncClient) -> None:
    req = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "fault test"}],
        "stream": True,
        "stream_options": {"include_usage": True},
    }

    # 1) 429 + Retry-After: 1 + OpenAI 错误体
    r429 = await mock_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Config": '{"faults": {"rate_limit_prob": 1.0}}'},
        json=req,
    )
    assert r429.status_code == 429
    assert r429.headers["retry-after"] == "1"
    assert r429.json()["error"]["type"] == "rate_limit_error"
    assert r429.json()["error"]["code"] == "rate_limit_exceeded"

    # 2) 500 + OpenAI 错误体
    r500 = await mock_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Config": '{"faults": {"server_error_prob": 1.0}}'},
        json=req,
    )
    assert r500.status_code == 500
    assert r500.json()["error"]["type"] == "server_error"

    # 3) timeout（ASGITransport 下等待 timeout_hold_ms 后返回 504 错误体）
    r_timeout = await mock_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Config": '{"faults": {"timeout_prob": 1.0, "timeout_hold_ms": 15}}'},
        json=req,
    )
    assert r_timeout.status_code == 504
    assert r_timeout.json()["error"]["code"] == "mock_timeout"

    # 4) midstream_abort：发完 role + abort_after_tokens 块后主动抛出异常中断，无 usage 与 [DONE]
    app = mock_client._transport.app  # type: ignore[attr-defined]
    no_raise_transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(
        transport=no_raise_transport,
        base_url="http://mockserver",
    ) as abort_client:
        r_abort = await abort_client.post(
            "/v1/chat/completions",
            headers={
                "X-Mock-Config": json.dumps(
                    {
                        "output_tokens": 10,
                        "faults": {"midstream_abort_prob": 1.0, "abort_after_tokens": 3},
                    }
                )
            },
            json=req,
        )
    assert r_abort.status_code == 200
    abort_events = _parse_sse_events(r_abort.text)
    assert "[DONE]" not in abort_events
    abort_chunks = [json.loads(ev) for ev in abort_events]
    assert len(abort_chunks) == 1 + 3  # role 块 + 3 个 token 块
    assert all(c["choices"] and c["choices"][0]["finish_reason"] is None for c in abort_chunks)
    assert all("usage" not in c for c in abort_chunks)

    stats = (await mock_client.get("/mock/stats")).json()
    assert stats["requests_total"] == 4
    assert stats["active_streams"] == 0
    assert stats["streams_completed"] == 0
    assert stats["faults_injected"] == {
        "rate_limit": 1,
        "server_error": 1,
        "timeout": 1,
        "midstream_abort": 1,
    }


async def test_seed_reproducibility_over_http_and_reset(mock_client: httpx.AsyncClient) -> None:
    seeded_cfg = {
        "first_token_delay_ms": 0,
        "tokens_per_second": 0,
        "output_tokens": 4,
        "faults": {
            "rate_limit_prob": 0.35,
            "server_error_prob": 0.25,
            "timeout_prob": 0.0,
            "midstream_abort_prob": 0.0,
        },
        "seed": 314159,
    }
    await mock_client.put("/mock/config", json=seeded_cfg)
    req = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}

    seq1 = [
        (await mock_client.post("/v1/chat/completions", json=req)).status_code for _ in range(20)
    ]
    assert 200 in seq1 and 429 in seq1 and 500 in seq1

    # POST /mock/reset 清零统计并按 seed 复位随机序列
    reset_resp = await mock_client.post("/mock/reset")
    assert reset_resp.status_code == 200
    assert reset_resp.json()["requests_total"] == 0
    assert reset_resp.json()["last_request"] is None

    seq2 = [
        (await mock_client.post("/v1/chat/completions", json=req)).status_code for _ in range(20)
    ]
    assert seq1 == seq2


@pytest.mark.parametrize(
    ("headers", "raw_body"),
    [
        ({}, b"{bad-json"),
        ({}, b"[1, 2, 3]"),
        ({}, json.dumps({"messages": [{"role": "user", "content": "hi"}]}).encode()),
        ({}, json.dumps({"model": "m", "messages": []}).encode()),
        (
            {},
            json.dumps(
                {"model": "m", "messages": [{"role": "user", "content": "x"}], "max_tokens": 0}
            ).encode(),
        ),
        (
            {"X-Mock-Config": "not-json"},
            json.dumps({"model": "m", "messages": [{"role": "user", "content": "x"}]}).encode(),
        ),
        (
            {"X-Mock-Config": '{"output_tokens": 999999}'},
            json.dumps({"model": "m", "messages": [{"role": "user", "content": "x"}]}).encode(),
        ),
    ],
)
async def test_invalid_requests_and_headers_return_422_openai_error(
    mock_client: httpx.AsyncClient,
    headers: dict[str, str],
    raw_body: bytes,
) -> None:
    resp = await mock_client.post(
        "/v1/chat/completions",
        headers={"Content-Type": "application/json", **headers},
        content=raw_body,
    )
    assert resp.status_code == 422
    body = resp.json()
    assert body["error"]["type"] == "invalid_request_error"
    assert body["error"]["code"] == "validation_error"


async def test_stats_records_sanitized_last_request(mock_client: httpx.AsyncClient) -> None:
    payload = {
        "model": "deepseek-chat",
        "messages": [{"role": "user", "content": "audit check"}],
        "temperature": 0.7,
    }
    resp = await mock_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": "Bearer sk-very-secret-channel-key-abcd",
            "X-Trace-Tag": "t-001",
        },
        json=payload,
    )
    assert resp.status_code == 200

    stats = (await mock_client.get("/mock/stats")).json()
    last_req = stats["last_request"]
    assert last_req is not None
    assert last_req["body"] == payload
    assert last_req["headers"]["authorization"] == "****abcd"
    assert "very-secret" not in json.dumps(stats)
    assert last_req["headers"]["x-trace-tag"] == "t-001"
