"""数据面纯逻辑单测。

覆盖：适配器请求构造、请求体校验、渠道加权选择、Bearer 解析、请求体上限按路径区分。"""

import json
import random
from collections import Counter
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from fluxgate.api.v1.schemas import ChatCompletionRequest
from fluxgate.config import Settings
from fluxgate.core.auth.key_authenticator import parse_bearer_token
from fluxgate.core.proxy.adapters import MockAdapter, OpenAICompatAdapter, get_adapter
from fluxgate.core.proxy.adapters.openai_compat import chat_completions_url
from fluxgate.core.router.channel_selector import Candidate, pick_candidate
from fluxgate.errors import AppError, AuthenticationError, ServiceUnavailableError
from fluxgate.storage.mysql.models import UpstreamChannel

pytestmark = pytest.mark.unit

# --------------------------------------------------------------------------- 适配器


@pytest.mark.parametrize(
    ("base", "expected"),
    [
        ("http://mock:8001", "http://mock:8001/v1/chat/completions"),
        ("http://mock:8001/", "http://mock:8001/v1/chat/completions"),
        ("https://api.deepseek.com/v1", "https://api.deepseek.com/v1/chat/completions"),
        ("https://x.example/compat/v1/", "https://x.example/compat/v1/chat/completions"),
    ],
)
def test_chat_completions_url_rule(base: str, expected: str) -> None:
    assert chat_completions_url(base) == expected


def _full_payload(**over: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "model": "gpt-x",
        "messages": [{"role": "user", "content": "你好"}],
        "stream": True,
        "stream_options": {"include_usage": False, "x": 1},
        "max_tokens": 10,
        "temperature": 0.5,
        "top_p": 0.9,
        "stop": ["a"],
        "n": 2,
        "presence_penalty": 0.1,
        "frequency_penalty": 0.2,
        "user": "u1",
        "seed": 7,
        "tools": [{"type": "function", "function": {"name": "f"}}],
        "tool_choice": "auto",
        "response_format": {"type": "json_object"},
        # 以下均不在白名单，必须被丢弃
        "logit_bias": {"1": 2},
        "authorization": "Bearer evil",
        "x_mock_config": "{}",
    }
    payload.update(over)
    return payload


def test_adapter_builds_whitelisted_body_and_fresh_headers() -> None:
    req = OpenAICompatAdapter().build_request(
        base_url="https://up.example/v1",
        api_key="sk-chan-123",
        upstream_model="up-model",
        payload=_full_payload(),
    )
    body = json.loads(req.body)
    assert body["model"] == "up-model"
    assert body["stream"] is True and body["stream_options"] == {"include_usage": True}
    assert set(body) == {
        "model", "messages", "stream", "stream_options", "max_tokens", "temperature", "top_p",
        "stop", "n", "presence_penalty", "frequency_penalty", "user", "seed", "tools",
        "tool_choice", "response_format",
    }  # fmt: skip
    assert "你好".encode() in req.body  # ensure_ascii=False
    assert req.url == "https://up.example/v1/chat/completions"
    assert dict(req.headers) == {
        "Authorization": "Bearer sk-chan-123",
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "Accept-Encoding": "identity",
        "User-Agent": "FluxGate/0.1",
    }


def test_adapter_non_stream_has_no_stream_options() -> None:
    req = OpenAICompatAdapter().build_request(
        base_url="http://m:1", api_key="k", upstream_model="u",
        payload=_full_payload(stream=False),
    )  # fmt: skip
    body = json.loads(req.body)
    assert body["stream"] is False and "stream_options" not in body
    assert req.headers["Accept"] == "application/json"


def test_adapter_registry() -> None:
    assert isinstance(get_adapter("mock"), MockAdapter)
    assert isinstance(get_adapter("openai_compat"), OpenAICompatAdapter)
    with pytest.raises(ServiceUnavailableError):
        get_adapter("nope")


# --------------------------------------------------------------------------- 请求体校验


def test_schema_payload_contains_only_explicit_whitelisted_fields() -> None:
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gpt-x",
            "messages": [
                {"role": "user", "content": "hi", "name": "bob"},
                {"role": "assistant", "content": None, "tool_calls": [{"id": "1"}]},
            ],
            "temperature": None,
            "logit_bias": {"1": 1},
            "max_completion_tokens": 5,
            "x_mock_config": "{}",
        }
    )
    payload = request.to_payload()
    assert payload == {
        "model": "gpt-x",
        "messages": [
            {"role": "user", "content": "hi", "name": "bob"},
            {"role": "assistant", "content": None, "tool_calls": [{"id": "1"}]},
        ],
        "stream": False,
    }


@pytest.mark.parametrize(
    "bad",
    [
        {},  # 缺 model / messages
        {"model": "gpt-x"},
        {"model": "gpt-x", "messages": []},
        {"model": "", "messages": [{"role": "user", "content": "x"}]},
        {"model": "bad model!", "messages": [{"role": "user", "content": "x"}]},
        {"model": "../x", "messages": [{"role": "user", "content": "x"}]},
        {"model": 5, "messages": [{"role": "user", "content": "x"}]},
        {"model": "m", "messages": "hi"},
        {"model": "m", "messages": [{"role": "root", "content": "x"}]},
        {"model": "m", "messages": [{"content": "x"}]},
        {"model": "m", "messages": [{"role": "user"}]},
        {"model": "m", "messages": [{"role": "assistant"}]},
        {"model": "m", "messages": [{"role": "user", "content": 5}]},
        {"model": "m", "messages": ["x"]},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "stream": "true"},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "stream": 1},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "temperature": 2.5},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "temperature": True},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "temperature": "hot"},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "top_p": 1.5},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "presence_penalty": -3},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "max_tokens": 0},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "max_tokens": 1.5},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "max_tokens": 10**9},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "n": 0},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "n": 10_000},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "stop": ["a"] * 5},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "stop": [""]},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "user": "u" * 300},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "tools": ["x"]},
        {"model": "m", "messages": [{"role": "user", "content": "x"}], "response_format": "json"},
    ],
)
def test_schema_rejects_invalid_requests(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ChatCompletionRequest.model_validate(bad)


def test_schema_accepts_typical_openai_sdk_request() -> None:
    request = ChatCompletionRequest.model_validate(
        {
            "model": "deepseek-ai/DeepSeek-V3",
            "messages": [
                {"role": "system", "content": "be nice"},
                {"role": "user", "content": [{"type": "text", "text": "hi"}]},
                {"role": "tool", "content": "42", "tool_call_id": "c1"},
            ],
            "stream": True,
            "stream_options": {"include_usage": True},
            "temperature": 1,
            "top_p": 1,
            "n": 1,
            "stop": "END",
            "seed": 0,
        }
    )
    payload = request.to_payload()
    assert payload["stream"] is True and payload["temperature"] == 1 and payload["seed"] == 0
    assert payload["messages"][2]["tool_call_id"] == "c1"


# --------------------------------------------------------------------------- 渠道加权选择


def _candidate(cid: int, priority: int, weight: int) -> Candidate:
    channel = UpstreamChannel(id=cid, priority=priority, weight=weight)
    return Candidate(channel, f"up-{cid}")


class _Seq:
    """固定序列随机源。"""

    def __init__(self, *values: float) -> None:
        self._values: Iterator[float] = iter(values)

    def random(self) -> float:
        return next(self._values)


def test_lowest_priority_number_wins_regardless_of_weight() -> None:
    cands = [_candidate(1, 5, 1000), _candidate(2, 1, 1), _candidate(3, 9, 1000)]
    for _ in range(50):
        assert pick_candidate(cands, random.Random()).channel.id == 2


def test_weighted_choice_with_injected_rng_is_deterministic() -> None:
    cands = [_candidate(1, 0, 1), _candidate(2, 0, 3)]  # 累计区间 [0,1) -> 1, [1,4) -> 2
    assert pick_candidate(cands, _Seq(0.0)).channel.id == 1
    assert pick_candidate(cands, _Seq(0.2499)).channel.id == 1
    assert pick_candidate(cands, _Seq(0.25)).channel.id == 2
    assert pick_candidate(cands, _Seq(0.9999)).channel.id == 2


def test_weight_distribution_with_fixed_seed() -> None:
    cands = [_candidate(1, 0, 1), _candidate(2, 0, 3), _candidate(3, 1, 1000)]
    rng = random.Random(20260101)
    counts = Counter(pick_candidate(cands, rng).channel.id for _ in range(20_000))
    assert 3 not in counts  # 低优先级组永不被选中
    assert counts[2] / 20_000 == pytest.approx(0.75, abs=0.02)
    # 同一种子可复现
    rng2 = random.Random(20260101)
    assert Counter(pick_candidate(cands, rng2).channel.id for _ in range(20_000)) == counts


def test_pick_candidate_input_order_does_not_matter() -> None:
    a = [_candidate(1, 0, 1), _candidate(2, 0, 3)]
    b = list(reversed(a))
    assert pick_candidate(a, _Seq(0.3)).channel.id == pick_candidate(b, _Seq(0.3)).channel.id


def test_zero_weights_fall_back_to_uniform_and_empty_is_error() -> None:
    cands = [_candidate(1, 0, 0), _candidate(2, 0, 0)]
    assert pick_candidate(cands, _Seq(0.0)).channel.id == 1
    assert pick_candidate(cands, _Seq(0.99)).channel.id == 2
    with pytest.raises(ValueError, match="no candidates"):
        pick_candidate([], random.Random())


# --------------------------------------------------------------------------- Bearer 解析 / 错误体


@pytest.mark.parametrize(
    "header",
    [None, "", "Basic abc", "Bearer", "Bearer   ", "fg-abc", "Bearer sk-abc", "Bearer fg-a b",
     "Bearer fg-" + "a" * 300, "Bearer fg-密钥"],
)  # fmt: skip
def test_malformed_authorization_is_uniformly_invalid_api_key(header: str | None) -> None:
    with pytest.raises(AuthenticationError) as info:
        parse_bearer_token(header)
    assert info.value.status_code == 401
    assert info.value.to_payload() == {
        "error": {
            "message": "Incorrect API key provided",
            "type": "authentication_error",
            "code": "invalid_api_key",
            "param": None,
        }
    }


def test_valid_bearer_header_is_parsed_case_insensitively() -> None:
    assert parse_bearer_token("Bearer fg-abc123") == "fg-abc123"
    assert parse_bearer_token("bearer fg-abc123") == "fg-abc123"


def test_all_errors_are_openai_compatible_apperrors() -> None:
    with pytest.raises(AppError):
        parse_bearer_token(None)


# --------------------------------------------------------------------------- 请求体上限按路径区分


@pytest.fixture
def app_with_limits(monkeypatch: pytest.MonkeyPatch) -> Any:
    from fluxgate.config import get_settings
    from fluxgate.main import create_app

    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "1024")
    monkeypatch.setenv("MAX_CHAT_BODY_BYTES", "4096")
    get_settings.cache_clear()
    return create_app()


async def test_body_limit_differs_between_v1_and_admin(app_with_limits: Any) -> None:
    transport = httpx.ASGITransport(app=app_with_limits)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        small = b"x" * 2000  # 超过 admin 上限，未超 chat 上限
        big = b"x" * 5000
        headers = {"Content-Type": "application/json"}

        admin_small = await client.post("/admin/tenants", content=small, headers=headers)
        assert admin_small.status_code == 413
        assert "1024" in admin_small.json()["error"]["message"]

        # /v1：2000 字节通过 413 检查，随后因缺少 Authorization 返回 401（而不是 413）
        v1_small = await client.post("/v1/chat/completions", content=small, headers=headers)
        assert v1_small.status_code == 401
        assert v1_small.json()["error"]["code"] == "invalid_api_key"

        v1_big = await client.post("/v1/chat/completions", content=big, headers=headers)
        assert v1_big.status_code == 413
        assert "4096" in v1_big.json()["error"]["message"]
        assert v1_big.json()["error"]["code"] == "request_entity_too_large"


async def test_body_limit_chunked_upload_uses_path_limit() -> None:
    from fastapi import FastAPI, Request

    from fluxgate.api.middlewares import (
        RequestBodyLimitMiddleware,
        TraceMiddleware,
        UnhandledErrorMiddleware,
        register_exception_handlers,
    )

    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(RequestBodyLimitMiddleware, max_bytes=1024, prefix_limits={"/v1": 4096})
    app.add_middleware(TraceMiddleware)

    @app.post("/v1/echo")
    @app.post("/v1x/echo")
    @app.post("/admin/echo")
    async def echo(request: Request) -> dict[str, int]:
        return {"size": len(await request.body())}

    async def chunks(total: int) -> Any:
        for _ in range(total // 500):
            yield b"y" * 500

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        assert (await client.post("/v1/echo", content=chunks(3000))).json() == {"size": 3000}
        too_big = await client.post("/v1/echo", content=chunks(5000))
        assert too_big.status_code == 413 and "4096" in too_big.json()["error"]["message"]
        assert (await client.post("/admin/echo", content=chunks(3000))).status_code == 413
        # 前缀匹配按路径段：/v1x 不是 /v1 的子路径，沿用默认上限
        assert (await client.post("/v1x/echo", content=chunks(3000))).status_code == 413


def test_settings_default_chat_body_limit_is_8_mib(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MAX_CHAT_BODY_BYTES", raising=False)
    settings = Settings(_env_file=None)
    assert settings.max_chat_body_bytes == 8 * 1024 * 1024
    assert settings.max_request_body_bytes == 1024 * 1024
