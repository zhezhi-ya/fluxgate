"""官方 SDK 经真实 TCP、管理 API 与真实存储验证 M2。"""

import asyncio
import json
import logging
import random
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import httpx
import openai
import pytest
from dp_gateway import ADMIN_TOKEN, Gateway, run_gateway
from openai.types.chat import ChatCompletionMessageParam

from dataplane_support import serve_app, wait_until
from fluxgate.core.proxy.safe_network import get_pool_stats
from fluxgate.core.router import select_channel
from mock_upstream.app import create_app
from mock_upstream.stats import MockStats

pytestmark = pytest.mark.integration
MODEL = "sdk-logical"
UPSTREAM = "sdk-physical"
OUTPUT = "one two three"
MESSAGES: list[ChatCompletionMessageParam] = [{"role": "user", "content": "sdk private message"}]


@dataclass
class Stack:
    gw: Gateway
    mock: httpx.AsyncClient
    sdk: openai.AsyncOpenAI
    key: str
    channel: int
    mock_stats: MockStats

    async def configure(self, **changes: object) -> None:
        config = {"output_text": OUTPUT, "first_token_delay_ms": 0, **changes}
        (await self.mock.put("/mock/config", json=config)).raise_for_status()

    async def stats(self) -> dict[str, Any]:
        result: dict[str, Any] = (await self.mock.get("/mock/stats")).raise_for_status().json()
        return result


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Stack]:
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("NO_PROXY", "*")
    mock_app = create_app()
    async with run_gateway(monkeypatch) as gw, serve_app(mock_app) as upstream:
        async with (
            httpx.AsyncClient(
                base_url=gw.url, headers={"Authorization": f"Bearer {ADMIN_TOKEN}"}
            ) as admin,
            httpx.AsyncClient(base_url=upstream) as mock,
        ):
            # M3：放宽默认限额（并发 10 / RPM 60 / TPM 10 万），避免 50/200 并发 SDK 流被限流拦截
            tenant = (
                await admin.post(
                    "/admin/tenants", json={"name": "sdk", "concurrency_limit": 10_000}
                )
            ).raise_for_status()
            path = f"/admin/tenants/{tenant.json()['id']}"
            (
                await admin.post(
                    path + "/recharges",
                    json={"amount_micros": 1000000},
                    headers={"Idempotency-Key": "sdk-credit"},
                )
            ).raise_for_status()
            key = (
                (
                    await admin.post(
                        path + "/api-keys",
                        json={"name": "sdk", "rpm_limit": 1_000_000, "tpm_limit": 1_000_000_000},
                    )
                )
                .raise_for_status()
                .json()["key"]
            )
            channel = (
                (
                    await admin.post(
                        "/admin/channels",
                        json={
                            "name": "sdk",
                            "provider_type": "mock",
                            "base_url": upstream,
                            "api_key": "sdk-channel-secret-6025",
                        },
                    )
                )
                .raise_for_status()
                .json()["id"]
            )
            (
                await admin.put(
                    f"/admin/channels/{channel}/models",
                    json=[{"logical_model": MODEL, "upstream_model": UPSTREAM}],
                )
            ).raise_for_status()
            (
                await admin.put(
                    f"/admin/pricings/{MODEL}",
                    json={
                        "input_micros_per_1m": 1,
                        "output_micros_per_1m": 2,
                        "default_max_tokens": 100,
                    },
                )
            ).raise_for_status()
            async with openai.AsyncOpenAI(
                api_key=key, base_url=gw.url + "/v1", max_retries=0, timeout=10
            ) as sdk:
                live = Stack(gw, mock, sdk, key, channel, mock_app.state.stats)
                await live.configure()
                yield live


async def test_sdk_sync_chat_and_models(stack: Stack) -> None:
    def run() -> None:
        with openai.OpenAI(
            api_key=stack.key, base_url=stack.gw.url + "/v1", max_retries=0, timeout=10
        ) as client:
            assert [m.id for m in client.models.list()] == [MODEL]
            reply = client.chat.completions.create(model=MODEL, messages=MESSAGES)
            assert reply.model == UPSTREAM and reply.object == "chat.completion"
            assert reply.choices[0].message.content == OUTPUT
            assert reply.usage
            assert (
                reply.usage.prompt_tokens,
                reply.usage.completion_tokens,
                reply.usage.total_tokens,
            ) == (6, 3, 9)

    await asyncio.to_thread(run)
    assert (await stack.stats())["last_request"]["body"]["model"] == UPSTREAM


async def complete_stream(stack: Stack) -> None:
    stream = await stack.sdk.chat.completions.create(
        model=MODEL, messages=MESSAGES, stream=True, stream_options={"include_usage": True}
    )
    async with stream:
        chunks = [chunk async for chunk in stream]
    assert all(c.model == UPSTREAM and c.object == "chat.completion.chunk" for c in chunks)
    choices = [choice for chunk in chunks for choice in chunk.choices]
    assert "".join(c.delta.content or "" for c in choices) == OUTPUT
    assert choices[-1].finish_reason == "stop"
    usage = chunks[-1].usage
    assert chunks[-1].choices == [] and usage
    assert (usage.prompt_tokens, usage.completion_tokens, usage.total_tokens) == (6, 3, 9)


async def test_sdk_stream_ttft_and_log_contract(stack: Stack) -> None:
    await stack.configure(first_token_delay_ms=300)
    await complete_stream(stack)
    assert await wait_until(lambda: len(stack.gw.logs.records) == 1)
    record = vars(stack.gw.logs.records[0])
    assert 250 <= record["ttft_ms"] <= 1500, record["ttft_ms"]
    assert record["outcome"] == "completed"
    assert {
        "request_id",
        "internal_request_id",
        "model",
        "channel_id",
        "tenant_id",
        "api_key_id",
        "stream",
        "latency_ms",
        "status",
    } <= record.keys()
    print(f"SDK TTFT {record['ttft_ms']} ms")


@pytest.fixture(autouse=True)
def check_gateway_logs(stack: Stack, caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    caplog.set_level(logging.DEBUG, logger="fluxgate")
    logger = logging.getLogger("fluxgate")
    logger.addHandler(caplog.handler)
    try:
        yield
        for record in caplog.get_records("call"):
            if record.name.startswith("fluxgate"):
                rendered = repr(vars(record))
                for secret in (
                    stack.key,
                    ADMIN_TOKEN,
                    "sdk-channel-secret-6025",
                    "sdk private message",
                ):
                    assert secret not in rendered
    finally:
        logger.removeHandler(caplog.handler)


@pytest.mark.parametrize("raw", [b"not json", b'{"model":\x00}'])
async def test_invalid_json_returns_openai_error(stack: Stack, raw: bytes) -> None:
    response = await stack.gw.client.post(
        "/v1/chat/completions",
        content=raw,
        headers={"Authorization": f"Bearer {stack.key}", "Content-Type": "application/json"},
    )
    assert 400 <= response.status_code < 500
    assert response.json()["error"]["type"]
    assert (await stack.stats())["requests_total"] == 0


async def test_valid_json_at_exact_body_limit(stack: Stack) -> None:
    body = json.dumps({"model": MODEL, "messages": MESSAGES}).encode()
    limit = 8 * 1024 * 1024
    response = await stack.gw.client.post(
        "/v1/chat/completions",
        content=body.ljust(limit),
        headers={"Authorization": f"Bearer {stack.key}", "Content-Type": "application/json"},
    )
    response.raise_for_status()
    assert response.json()["model"] == UPSTREAM


@pytest.mark.parametrize(
    ("scenario", "error", "status"),
    [
        ("key", openai.AuthenticationError, 401),
        ("model", openai.NotFoundError, 404),
        ("rate_limit_prob", openai.RateLimitError, 429),
        ("server_error_prob", openai.InternalServerError, 502),
    ],
)
async def test_sdk_error_mapping(
    stack: Stack, scenario: str, error: type[openai.APIStatusError], status: int
) -> None:
    if scenario.endswith("_prob"):
        await stack.configure(faults={scenario: 1})
    client = stack.sdk.with_options(api_key="fg-invalid") if scenario == "key" else stack.sdk
    with pytest.raises(error) as caught:
        await client.chat.completions.create(
            model="unknown" if scenario == "model" else MODEL, messages=MESSAGES
        )
    assert caught.value.status_code == status
    assert (await stack.stats())["requests_total"] == int(scenario.endswith("_prob"))


async def test_sdk_close_releases_upstream(stack: Stack) -> None:
    await stack.configure(output_text=None, output_tokens=100, tokens_per_second=10)
    stream = await stack.sdk.chat.completions.create(model=MODEL, messages=MESSAGES, stream=True)
    async with stream:
        await anext(stream.__aiter__())
        assert (await stack.stats())["active_streams"] == 1
        start = time.perf_counter()
    async with asyncio.timeout(2):
        while True:
            stats = await stack.stats()
            if stats["active_streams"] == 0 and stats["streams_closed_by_client"] == 1:
                break
            await asyncio.sleep(0.01)
    elapsed = time.perf_counter() - start
    assert elapsed <= 2
    print(f"SDK close {elapsed * 1000:.1f} ms")


async def test_sdk_midstream_abort(stack: Stack) -> None:
    """BUG-1 修复：首包后上游断流时，SDK 迭代必须抛 APIError（而不是把截断当作完整回复）。"""
    await stack.configure(faults={"midstream_abort_prob": 1, "abort_after_tokens": 1})
    stream = await stack.sdk.chat.completions.create(model=MODEL, messages=MESSAGES, stream=True)
    received = 0
    async with asyncio.timeout(3), stream:
        with pytest.raises(openai.APIError) as caught:
            async for _ in stream:
                received += 1
    assert received >= 1  # 断流前的 chunk 已正常到达
    assert caught.value.message == "The upstream stream was interrupted."
    assert caught.value.code == "upstream_aborted"
    assert caught.value.type == "upstream_error"
    assert (await stack.stats())["faults_injected"]["midstream_abort"] == 1
    assert await wait_until(lambda: bool(stack.gw.logs.records))
    record = vars(stack.gw.logs.records[-1])
    assert record["outcome"] == "upstream_aborted"  # 结果/日志语义不变
    assert record["status"] == 200


async def test_sdk_50_concurrent_streams(stack: Stack) -> None:
    async with asyncio.timeout(30):
        await asyncio.gather(*(complete_stream(stack) for _ in range(50)))
    stats = await stack.stats()
    assert (stats["streams_completed"], stats["active_streams"]) == (50, 0)
    pool = get_pool_stats(stack.gw.app.state.upstream_client)
    assert pool and pool.borrowed == 0
    assert stack.gw.app.state.mysql_engine.pool.checkedout() == 0


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("messages", []),
        ("messages", "hello"),
        ("messages", [{"content": "hello"}]),
        ("model", "m" * 129),
        ("model", "bad name"),
        ("n", 17),
        ("max_tokens", -1),
        ("max_tokens", 1.5),
        ("max_tokens", "12"),
        ("max_tokens", 1000001),
        ("stream", "true"),
        ("stream_options", []),
        ("tools", [{}] * 129),
    ],
)
async def test_invalid_chat_is_rejected_before_forwarding(
    stack: Stack, field: str, value: object
) -> None:
    reply = await stack.gw.client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {stack.key}"},
        json={"model": MODEL, "messages": MESSAGES, field: value},
    )
    assert reply.status_code == 422
    assert reply.json()["error"]["code"]
    assert (await stack.stats())["requests_total"] == 0


async def test_auth_errors_have_same_body(stack: Stack) -> None:
    client = stack.gw.client
    baseline = (await client.get("/v1/models")).content
    for credential in ("Basic fixture", "Bearer fg-unknown", "Bearer " + stack.key.upper()):
        reply = await client.get("/v1/models", headers={"Authorization": credential})
        assert reply.status_code == 401
        assert reply.content == baseline
        assert credential not in reply.text


async def test_mock_sees_only_gateway_credentials(stack: Stack) -> None:
    response = await stack.gw.client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {stack.key}",
            "X-Mock-Config": "{}",
            "X-Forwarded-For": "fixture",
            "Cookie": "fixture=1",
            "Proxy-Authorization": "fixture",
            "Host": "fixture.invalid",
        },
        json={"model": MODEL, "messages": MESSAGES, "logit_bias": {"1": 1}, "__proto__": "fixture"},
    )
    response.raise_for_status()
    seen = (await stack.stats())["last_request"]
    headers = seen["headers"]
    assert headers["authorization"].endswith("6025")
    assert headers["host"] == stack.mock.base_url.netloc.decode()
    assert {"x-mock-config", "x-forwarded-for", "cookie", "proxy-authorization"}.isdisjoint(headers)
    assert {"logit_bias", "__proto__"}.isdisjoint(seen["body"])


async def test_mapping_removal_takes_effect_immediately(stack: Stack) -> None:
    await complete_stream(stack)
    reply = await stack.gw.client.put(
        f"/admin/channels/{stack.channel}/models",
        json=[],
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    reply.raise_for_status()
    with pytest.raises(openai.NotFoundError) as caught:
        await stack.sdk.chat.completions.create(model=MODEL, messages=MESSAGES)
    assert caught.value.status_code == 404
    assert (await stack.stats())["requests_total"] == 1


async def test_100_live_streams_release_database(stack: Stack) -> None:
    await stack.configure(tokens_per_second=5, output_text=None, output_tokens=40)
    release = asyncio.Event()
    readers = 0

    async def read() -> None:
        nonlocal readers
        stream = await stack.sdk.chat.completions.create(
            model=MODEL, messages=MESSAGES, stream=True
        )
        async with stream:
            await anext(stream.__aiter__())
            readers += 1
            await release.wait()

    async with asyncio.TaskGroup() as group:
        for _ in range(100):
            group.create_task(read())
        try:
            assert await wait_until(lambda: readers == 100, timeout=12)
            assert (await stack.stats())["active_streams"] == 100
            assert stack.gw.app.state.mysql_engine.pool.checkedout() == 0
        finally:
            release.set()


async def test_weight_distribution_1000(stack: Stack) -> None:
    headers = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    second = (
        (
            await stack.gw.client.post(
                "/admin/channels",
                headers=headers,
                json={
                    "name": "heavy",
                    "provider_type": "mock",
                    "base_url": str(stack.mock.base_url),
                    "weight": 300,
                    "api_key": "sdk-channel-heavy",
                },
            )
        )
        .raise_for_status()
        .json()["id"]
    )
    (
        await stack.gw.client.put(
            f"/admin/channels/{second}/models",
            headers=headers,
            json=[{"logical_model": MODEL, "upstream_model": UPSTREAM}],
        )
    ).raise_for_status()
    rng = random.Random(6025)
    async with stack.gw.app.state.mysql_sessionmaker() as session:
        picks = [(await select_channel(session, MODEL, rng=rng)).channel.id for _ in range(1000)]
    assert set(picks) == {stack.channel, second}
    assert picks.count(second) / 1000 == pytest.approx(0.75, abs=0.05)
    print(f"SDK router heavy {picks.count(second)}/1000")


async def test_sdk_first_byte_timeout(stack: Stack) -> None:
    (
        await stack.gw.client.patch(
            f"/admin/channels/{stack.channel}",
            headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
            json={"timeout_ms": 100},
        )
    ).raise_for_status()
    await stack.configure(first_token_delay_ms=1000)
    async with asyncio.timeout(2):
        with pytest.raises(openai.InternalServerError) as caught:
            await stack.sdk.chat.completions.create(model=MODEL, messages=MESSAGES, stream=True)
    assert caught.value.status_code == 504
    assert caught.value.code == "upstream_timeout"


async def test_cancel_while_mock_waits_for_first_byte(stack: Stack) -> None:
    await stack.configure(faults={"timeout_prob": 1, "timeout_hold_ms": 10000})
    pending = asyncio.create_task(
        stack.sdk.chat.completions.create(model=MODEL, messages=MESSAGES, stream=True)
    )
    try:
        assert await wait_until(lambda: stack.mock_stats.active_timeout_holds == 1)
    finally:
        pending.cancel()
        with suppress(asyncio.CancelledError):
            stream = await pending
            await stream.close()
    assert await wait_until(lambda: stack.mock_stats.active_timeout_holds == 0, timeout=2)


async def test_200_sdk_stream_cancellations(stack: Stack) -> None:
    await stack.configure(first_token_delay_ms=80, tokens_per_second=15)
    phases = [0, 1, 3] * 66 + [0, 3]
    random.Random(6025).shuffle(phases)

    async def consume(count: int) -> None:
        stream = await stack.sdk.chat.completions.create(
            model=MODEL, messages=MESSAGES, stream=True
        )
        async with stream:
            iterator = stream.__aiter__()
            for _ in range(count):
                await anext(iterator)

    async with asyncio.timeout(90):
        for index, phase in enumerate(phases, 1):
            if phase:
                await consume(phase)
            else:
                task = asyncio.create_task(consume(1))
                try:

                    def mock_received(target: int = index) -> bool:
                        return int(stack.mock_stats.snapshot()["requests_total"]) >= target

                    assert await wait_until(mock_received)
                finally:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
    assert await wait_until(lambda: stack.mock_stats.snapshot()["active_streams"] == 0)
    stats = await stack.stats()
    assert stats["requests_total"] == 200
    assert stats["streams_closed_by_client"] + stats["streams_completed"] == 200
    pool = get_pool_stats(stack.gw.app.state.upstream_client)
    assert pool and pool.borrowed == 0
    assert pool.total <= 1
    await complete_stream(stack)
