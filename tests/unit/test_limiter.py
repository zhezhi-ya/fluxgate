"""core/ratelimit/limiter.py 及数据面限流接线单元测试（纯逻辑，不触碰外部 MySQL / Redis）。

覆盖：
- KEYS/ARGV 契约、429 错误体与 ``Retry-After``、``code=4`` ``request_too_large``；
- ``fluxgate.errors.RateLimitExceededError`` 异常继承兼容；
- ``rate_limit_fail_open=true/false`` 故障策略、告警限频、未知返回码防御、编程错误不吞没；
- ``acquire`` 中途取消时孤儿租约释放 + 全额 TPM 回补；
- ``Lease.release`` 顺序/并发幂等、``asyncio.shield`` 抗取消、post-acquire 故障仅告警；
- ``Lease.renew_loop`` 周期续租、释放退出、Redis 抖动恢复、成员丢失停止；
- ``actual_tokens`` / ``compute_refund`` / ``refund_for_result`` 各分支；
- 数据面 ``chat.py`` / ``models.py`` / ``deps.py`` / ``stream_proxy.py`` 二次取消收尾与释放。
"""

import asyncio
import logging
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError
from sqlalchemy.exc import OperationalError

from fluxgate import main
from fluxgate.api.deps import get_limiter
from fluxgate.config import Settings
from fluxgate.core.auth.key_authenticator import AuthContext, KeyAuthenticator
from fluxgate.core.billing import tokenizer
from fluxgate.core.proxy.adapters.base import UpstreamRequest
from fluxgate.core.proxy.sse import Usage
from fluxgate.core.proxy.stream_proxy import (
    Outcome,
    ProxyContext,
    ProxyLimits,
    ProxyResponse,
    ResultUsageSource,
    StreamResult,
)
from fluxgate.core.ratelimit import limiter as limiter_module
from fluxgate.core.ratelimit.limiter import (
    Lease,
    Limiter,
    RateLimitExceededError,
    actual_tokens,
    compute_refund,
    refund_for_result,
)
from fluxgate.errors import (
    NotFoundError,
    ServiceUnavailableError,
)
from fluxgate.errors import (
    RateLimitExceededError as ErrorsRateLimitExceededError,
)
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

CTX = AuthContext(tenant_id=7, api_key_id=9, rpm_limit=60, tpm_limit=10_000, concurrency_limit=5)


class FakeRedis:
    """记录 EVALSHA 调用；``handler`` 决定每次调用的返回值或异常。"""

    def __init__(self, handler: Callable[[str, tuple[Any, ...]], Any] | None = None) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.handler = handler or (lambda sha, args: [0, 0])

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        self.calls.append((sha, (numkeys, *keys_and_args)))
        result = self.handler(sha, (numkeys, *keys_and_args))
        if asyncio.iscoroutine(result):
            result = await result
        if isinstance(result, BaseException):
            raise result
        return result

    async def script_load(self, script: str) -> str:
        return "0" * 40


def _settings(**overrides: Any) -> Settings:
    return Settings(app_env="test", **overrides)


def _limiter(redis: FakeRedis, **overrides: Any) -> Limiter:
    return Limiter(redis, _settings(**overrides))


def _acquire_calls(redis: FakeRedis) -> list[tuple[Any, ...]]:
    return [c for _, c in redis.calls if c[0] == 3]


def _release_calls(redis: FakeRedis) -> list[tuple[Any, ...]]:
    return [c for _, c in redis.calls if c[0] == 2]


def _renew_calls(redis: FakeRedis) -> list[tuple[Any, ...]]:
    return [c for _, c in redis.calls if c[0] == 1]


def _result(
    *,
    usage: Usage | None = None,
    text: str = "",
    text_len: int | None = None,
    outcome: Outcome = Outcome.COMPLETED,
) -> StreamResult:
    return StreamResult(
        outcome=outcome,
        status=200,
        usage=usage,
        usage_source=ResultUsageSource.UPSTREAM if usage else ResultUsageSource.NONE,
        output_text_len=len(text) if text_len is None else text_len,
        ttft_ms=1,
        latency_ms=2,
        output_text=text,
    )


@pytest.fixture(autouse=True)
def _reset_warn_throttle() -> Iterator[None]:
    limiter_module._last_warn_at.clear()
    tokenizer.reset_tokenizer_state()
    yield
    limiter_module._last_warn_at.clear()
    tokenizer.reset_tokenizer_state()


# --------------------------------------------------------------------------- acquire / 错误映射


async def test_acquire_passes_documented_keys_and_args() -> None:
    redis = FakeRedis()
    limiter = _limiter(
        redis, concurrency_lease_ttl_seconds=90, concurrency_lease_renew_interval_seconds=20
    )
    lease = await limiter.acquire(CTX, "internal-req-1", 1234)
    assert not lease.is_noop and lease.member == "internal-req-1" and lease.est_tokens == 1234
    ((_, call),) = redis.calls
    assert call[0] == 3
    assert call[1:4] == ("rl:rpm:9", "rl:tpm:9", "conc:tenant:7")
    assert call[4:] == ("internal-req-1", 60, 10_000, 1234, 5, 90_000, 60_000)


async def test_acquire_clamps_non_positive_estimate_to_one() -> None:
    redis = FakeRedis()
    await _limiter(redis).acquire(CTX, "r", 0)
    assert redis.calls[0][1][7] == 1


@pytest.mark.parametrize(
    ("code", "retry_ms", "param", "retry_after", "limit_in_message"),
    [
        (1, 1500, "requests", "2", "60"),
        (1, 0, "requests", "1", "60"),
        (1, 60_000, "requests", "60", "60"),
        (2, 29_001, "tokens", "30", "10000"),
        (3, 1000, "concurrency", "1", "5"),
    ],
)
async def test_rejection_maps_to_openai_compatible_429_and_subclasses_errors_base(
    code: int, retry_ms: int, param: str, retry_after: str, limit_in_message: str
) -> None:
    redis = FakeRedis(lambda sha, args: [code, retry_ms])
    with pytest.raises(ErrorsRateLimitExceededError) as info:
        await _limiter(redis).acquire(CTX, "r", 100)
    exc = info.value
    assert isinstance(exc, RateLimitExceededError)
    assert exc.status_code == 429
    assert exc.headers == {"Retry-After": retry_after}
    assert exc.to_payload()["error"] == {
        "message": exc.message,
        "type": "rate_limit_error",
        "code": "rate_limit_exceeded",
        "param": param,
    }
    assert limit_in_message in exc.message
    assert int(exc.headers["Retry-After"]) >= 1


async def test_request_too_large_is_429_without_retry_after() -> None:
    redis = FakeRedis(lambda sha, args: [4, 0])
    with pytest.raises(RateLimitExceededError) as info:
        await _limiter(redis).acquire(CTX, "r", 50_000)
    exc = info.value
    assert exc.status_code == 429 and exc.headers is None
    payload = exc.to_payload()["error"]
    assert payload["code"] == "request_too_large" and payload["type"] == "rate_limit_error"
    assert payload["param"] == "tokens"
    assert "50000" in exc.message and "10000" in exc.message


# --------------------------------------------------------------------------- 故障策略


@pytest.mark.parametrize(
    "failure",
    [
        RedisConnectionError("refused"),
        RedisError("boom"),
        ConnectionRefusedError("refused"),
        TimeoutError("slow"),
        OSError("net"),
    ],
    ids=["redis-conn", "redis", "refused", "timeout", "oserror"],
)
async def test_fail_open_returns_noop_lease_and_warns(
    failure: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    redis = FakeRedis(lambda sha, args: failure)
    caplog.set_level(logging.WARNING, logger=limiter_module.__name__)
    lease = await _limiter(redis, rate_limit_fail_open=True).acquire(CTX, "r", 10)
    assert lease.is_noop
    assert any("failing open" in r.getMessage() for r in caplog.records)

    calls_before = len(redis.calls)
    await asyncio.wait_for(lease.renew_loop(), timeout=1)
    await lease.release(500)
    await lease.release(500)
    assert len(redis.calls) == calls_before


async def test_fail_closed_returns_503() -> None:
    redis = FakeRedis(lambda sha, args: RedisConnectionError("refused"))
    with pytest.raises(ServiceUnavailableError) as info:
        await _limiter(redis, rate_limit_fail_open=False).acquire(CTX, "r", 10)
    assert info.value.status_code == 503
    assert "refused" not in info.value.message


@pytest.mark.parametrize("bad_reply", [None, [99, 0], [-1, 100]])
async def test_malformed_or_unknown_script_reply_is_treated_as_backend_failure(
    bad_reply: Any,
) -> None:
    redis = FakeRedis(lambda sha, args: bad_reply)
    assert (await _limiter(redis, rate_limit_fail_open=True).acquire(CTX, "r", 10)).is_noop
    with pytest.raises(ServiceUnavailableError):
        await _limiter(redis, rate_limit_fail_open=False).acquire(CTX, "r", 10)


async def test_unexpected_programming_errors_are_not_swallowed_by_fail_open() -> None:
    redis = FakeRedis(lambda sha, args: KeyError("bug"))
    with pytest.raises(KeyError):
        await _limiter(redis, rate_limit_fail_open=True).acquire(CTX, "r", 10)


async def test_fail_open_warnings_are_rate_limited(caplog: pytest.LogCaptureFixture) -> None:
    redis = FakeRedis(lambda sha, args: RedisConnectionError("refused"))
    limiter = _limiter(redis)
    caplog.set_level(logging.WARNING, logger=limiter_module.__name__)
    for _ in range(50):
        assert (await limiter.acquire(CTX, "r", 10)).is_noop
    assert len([r for r in caplog.records if "failing open" in r.getMessage()]) == 1


async def test_acquire_cancelled_midway_releases_orphan_lease_and_refunds_full_est() -> None:
    gate = asyncio.Event()

    async def slow(sha: str, args: tuple[Any, ...]) -> list[int]:
        if args[0] == 3:
            await gate.wait()
            return [0, 0]
        return [1]

    redis = FakeRedis(lambda sha, args: slow(sha, args))
    limiter = _limiter(redis)
    task = asyncio.ensure_future(limiter.acquire(CTX, "orphan", 321))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    gate.set()
    await limiter.aclose()
    await asyncio.sleep(0.03)
    await limiter.aclose()
    releases = _release_calls(redis)
    assert len(releases) == 1
    assert releases[0][3:] == ("orphan", 321, 10_000)


# --------------------------------------------------------------------------- Lease.release


async def _lease(redis: FakeRedis, **kwargs: Any) -> Lease:
    return await _limiter(redis, **kwargs).acquire(CTX, "m-1", 1000)


async def test_release_is_idempotent_even_when_called_concurrently() -> None:
    redis = FakeRedis()
    lease = await _lease(redis)
    await asyncio.gather(*(lease.release(300) for _ in range(10)))
    await lease.release(300)
    releases = _release_calls(redis)
    assert len(releases) == 1
    assert releases[0][1:3] == ("conc:tenant:7", "rl:tpm:9")
    assert releases[0][3:] == ("m-1", 300, 10_000)
    assert lease.released


@pytest.mark.parametrize(("given", "sent"), [(0, 0), (-5, 0), (7, 7)])
async def test_release_only_sends_positive_refunds(given: int, sent: int) -> None:
    redis = FakeRedis()
    lease = await _lease(redis)
    await lease.release(given)
    assert _release_calls(redis)[0][4] == sent


async def test_release_failure_only_warns_and_never_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(sha: str, args: tuple[Any, ...]) -> Any:
        return RedisConnectionError("gone") if args[0] == 2 else [0, 0]

    redis = FakeRedis(handler)
    lease = await _lease(redis)
    caplog.set_level(logging.WARNING, logger=limiter_module.__name__)
    await lease.release(100)
    await lease.release(100)
    assert len(_release_calls(redis)) == 1
    assert any("expire by TTL" in r.getMessage() for r in caplog.records)


async def test_release_survives_cancellation_of_the_caller() -> None:
    gate = asyncio.Event()
    done = asyncio.Event()

    async def slow(sha: str, args: tuple[Any, ...]) -> Any:
        if args[0] == 2:
            await gate.wait()
            done.set()
        return [0, 0] if args[0] == 3 else 1

    redis = FakeRedis(lambda sha, args: slow(sha, args))
    limiter = _limiter(redis)
    lease = await limiter.acquire(CTX, "m-2", 10)
    caller = asyncio.ensure_future(lease.release(5))
    await asyncio.sleep(0.01)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert not done.is_set()
    gate.set()
    await limiter.aclose()
    assert done.is_set()


async def test_release_for_result_computes_refund_and_always_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis = FakeRedis()
    lease = await _lease(redis)  # est=1000
    await lease.release_for_result(_result(usage=Usage(10, 20, 30)), prompt_tokens_est=5)
    assert _release_calls(redis)[0][4] == 970

    redis2 = FakeRedis()
    lease2 = await _lease(redis2)

    async def boom(*args: Any, **kwargs: Any) -> int:
        raise RuntimeError("estimator bug")

    monkeypatch.setattr(limiter_module, "refund_for_result", boom)
    await lease2.release_for_result(_result(), prompt_tokens_est=5)
    assert _release_calls(redis2)[0][4] == 0


# --------------------------------------------------------------------------- 续租任务


def _fast_lease(redis: FakeRedis, interval: float = 0.01) -> Lease:
    limiter = _limiter(redis)
    return Lease(
        limiter,
        member="m-3",
        conc_key="conc:tenant:7",
        tpm_key="rl:tpm:9",
        capacity=10_000,
        est_tokens=10,
        lease_ttl_ms=4000,
        renew_interval_s=interval,
    )


async def test_renew_loop_renews_periodically_with_member_and_ttl() -> None:
    redis = FakeRedis(lambda sha, args: 1)
    lease = _fast_lease(redis)
    task = asyncio.ensure_future(lease.renew_loop())
    await asyncio.sleep(0.12)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    calls = _renew_calls(redis)
    assert len(calls) >= 4
    assert calls[0][1:] == ("conc:tenant:7", "m-3", 4000)


async def test_renew_loop_stops_by_itself_after_release() -> None:
    redis = FakeRedis(lambda sha, args: 1)
    lease = _fast_lease(redis)
    task = asyncio.ensure_future(lease.renew_loop())
    await asyncio.sleep(0.05)
    await lease.release(0)
    await asyncio.wait_for(task, timeout=1)
    count = len(_renew_calls(redis))
    await asyncio.sleep(0.04)
    assert len(_renew_calls(redis)) == count


async def test_renew_loop_survives_redis_failures_and_recovers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    state = {"fail": True}

    def handler(sha: str, args: tuple[Any, ...]) -> Any:
        if args[0] == 1 and state["fail"]:
            return RedisConnectionError("blip")
        return 1

    redis = FakeRedis(handler)
    lease = _fast_lease(redis)
    caplog.set_level(logging.WARNING, logger=limiter_module.__name__)
    task = asyncio.ensure_future(lease.renew_loop())
    await asyncio.sleep(0.08)
    assert not task.done()
    failed_calls = len(_renew_calls(redis))
    assert failed_calls >= 3
    assert len([r for r in caplog.records if "renewal failed" in r.getMessage()]) == 1
    state["fail"] = False
    await asyncio.sleep(0.05)
    assert len(_renew_calls(redis)) > failed_calls
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_renew_loop_stops_when_lease_is_gone() -> None:
    redis = FakeRedis(lambda sha, args: 0)
    lease = _fast_lease(redis)
    await asyncio.wait_for(lease.renew_loop(), timeout=1)
    assert len(_renew_calls(redis)) == 1


# --------------------------------------------------------------------------- estimate / refund


async def test_actual_tokens_prefers_upstream_usage() -> None:
    result = _result(usage=Usage(10, 20, 33), text="ignored output")
    assert await actual_tokens(result, prompt_tokens_est=999) == 33


async def test_actual_tokens_without_usage_is_prompt_plus_output_estimate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tiktoken

    monkeypatch.setattr(tiktoken, "get_encoding", lambda _name: (_ for _ in ()).throw(OSError()))
    result = _result(text="abcdefghi")  # 9 字符 -> 3
    assert await actual_tokens(result, prompt_tokens_est=20) == 23


async def test_actual_tokens_zero_when_no_output_was_produced() -> None:
    assert await actual_tokens(_result(outcome=Outcome.UPSTREAM_ERROR), 20) == 0
    assert await actual_tokens(_result(outcome=Outcome.CLIENT_DISCONNECTED), 20) == 0


async def test_actual_tokens_adds_heuristic_for_truncated_retained_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tiktoken

    monkeypatch.setattr(tiktoken, "get_encoding", lambda _name: (_ for _ in ()).throw(OSError()))
    result = _result(text="abc", text_len=33)  # 保留 3 字符，实际 33
    assert await actual_tokens(result, 0) == 1 + 10


def test_compute_refund_only_positive() -> None:
    assert compute_refund(1000, 300) == 700
    assert compute_refund(1000, 1000) == 0
    assert compute_refund(1000, 1500) == 0


async def test_refund_for_result_end_to_end_numbers() -> None:
    est = 1024 + 50
    assert await refund_for_result(_result(usage=Usage(48, 12, 60)), est, 50) == est - 60
    assert await refund_for_result(_result(outcome=Outcome.UPSTREAM_ERROR), est, 50) == est
    assert await refund_for_result(_result(usage=Usage(1, 1, est + 5)), est, 50) == 0


async def test_aclose_waits_for_pending_release_tasks() -> None:
    gate = asyncio.Event()

    async def slow(sha: str, args: tuple[Any, ...]) -> Any:
        if args[0] == 2:
            await gate.wait()
        return [0, 0] if args[0] == 3 else 1

    redis = FakeRedis(lambda sha, args: slow(sha, args))
    limiter = _limiter(redis)
    lease = await limiter.acquire(CTX, "m-4", 10)
    release = asyncio.ensure_future(lease.release(1))
    await asyncio.sleep(0.01)
    closing = asyncio.ensure_future(limiter.aclose(timeout=2))
    await asyncio.sleep(0.02)
    assert not closing.done()
    gate.set()
    await closing
    await release


# --------------------------------------------------------------------- 数据面接线与生命周期单测


def test_get_limiter_caches_singleton_per_app_and_reuses_state_redis() -> None:
    from starlette.requests import Request

    app = FastAPI()
    fake_redis = FakeRedis()
    app.state.redis = fake_redis
    req = Request({"type": "http", "app": app, "headers": [], "state": {}})
    first = get_limiter(req)
    assert isinstance(first, Limiter)
    assert get_limiter(req) is first
    assert app.state.limiter is first
    assert first.registry.redis is fake_redis


async def test_proxy_response_double_cancel_still_cancels_companion_and_runs_on_result() -> None:
    """即使 _stop_companion 在 finally 遭遇二次取消，on_result（释放租约）仍被 shield 执行。"""
    companion_started = asyncio.Event()
    companion_cancelled = asyncio.Event()
    stop_gate = asyncio.Event()
    released_results: list[StreamResult] = []

    async def stubborn_companion() -> None:
        companion_started.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            companion_cancelled.set()
            await stop_gate.wait()  # 卡在 _stop_companion 的 gather 中，模拟此处被二次取消
            raise

    async def on_result(res: StreamResult) -> None:
        released_results.append(res)

    class _SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(3600)
            return httpx.Response(200, json={"choices": []})

    async with httpx.AsyncClient(transport=_SlowTransport()) as client:
        proxy = ProxyResponse(
            client=client,
            upstream=UpstreamRequest(
                url="http://example.test/v1/chat/completions",
                headers={},
                body=b"{}",
                stream=False,
            ),
            ctx=ProxyContext(
                request_id="req-1",
                internal_request_id="int-1",
                tenant_id=1,
                api_key_id=1,
                channel_id=1,
                model="m",
                stream=False,
            ),
            limits=ProxyLimits(
                first_byte_timeout_s=5.0,
                chunk_read_timeout_s=5.0,
                pool_timeout_s=5.0,
                max_sse_line_bytes=4096,
                max_response_bytes=65536,
            ),
            on_result=on_result,
            companion=stubborn_companion,
        )

        async def never_receive() -> dict[str, Any]:
            await asyncio.sleep(3600)
            return {"type": "http.disconnect"}

        async def hang_send(_msg: Any) -> None:
            await asyncio.sleep(3600)

        call_task = asyncio.ensure_future(proxy({"type": "http"}, never_receive, hang_send))
        # 先推进一拍让 __call__ 启动 companion（但可在 _run 完成前立即取消）
        await asyncio.wait_for(companion_started.wait(), timeout=1.0)
        call_task.cancel()
        await asyncio.wait_for(companion_cancelled.wait(), timeout=1.0)
        # 在 _stop_companion 等待期间发起第二次取消
        call_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call_task
        stop_gate.set()
        await asyncio.sleep(0.02)
        assert len(released_results) == 1
        assert released_results[0].outcome is Outcome.CLIENT_DISCONNECTED


async def test_chat_endpoint_order_and_pre_proxy_failure_releases_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证鉴权/坏请求不触碰限流；选路 404 / 数据库异常 / models 端点在 ASGI 层严格符合契约。"""
    from fluxgate.api.v1 import chat as chat_module
    from fluxgate.api.v1 import models as models_module

    class StubAuth(KeyAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, raw_key: str) -> AuthContext:
            return CTX

    redis = FakeRedis()
    app = create_app()
    app.state.key_authenticator = StubAuth()
    app.state.limiter = _limiter(redis)
    app.state.upstream_client = httpx.AsyncClient()
    app.state.mysql_sessionmaker = _dummy_sessionmaker()

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as c:
            # 1. 未鉴权 + 非法 JSON -> 401，不触发 acquire
            r_unauth = await c.post("/v1/chat/completions", content=b"{bad")
            assert r_unauth.status_code == 401
            assert len(_acquire_calls(redis)) == 0

            # 2. 已鉴权 + 非法请求体 -> 422，不触发 acquire
            r_422 = await c.post(
                "/v1/chat/completions",
                content=b"{bad",
                headers={"Authorization": "Bearer fg-validtoken123456"},
            )
            assert r_422.status_code == 422
            assert len(_acquire_calls(redis)) == 0

            # 3. select_channel 抛 404 -> acquire 后立即释放租约并全额回补预估 TPM
            async def no_channel(_session: Any, _model: str) -> Any:
                raise NotFoundError("Model not found", code="model_not_found")

            monkeypatch.setattr(chat_module, "select_channel", no_channel)
            r_404 = await c.post(
                "/v1/chat/completions",
                json={"model": "missing-m", "messages": [{"role": "user", "content": "hi"}]},
                headers={
                    "Authorization": "Bearer fg-validtoken123456",
                    "X-Request-ID": "attacker-supplied-id",
                },
            )
            assert r_404.status_code == 404
            assert len(_acquire_calls(redis)) == 1
            assert len(_release_calls(redis)) == 1
            acq_member = _acquire_calls(redis)[0][4]
            acq_est = _acquire_calls(redis)[0][7]
            assert acq_member != "attacker-supplied-id"  # 强约束 1：绝不使用客户端 X-Request-ID
            assert _release_calls(redis)[0][3] == acq_member
            assert _release_calls(redis)[0][4] == acq_est  # actual=0 -> 全额回补

            # 4. select_channel 抛 SQLAlchemyError -> 503，同样释放租约并全额回补
            async def db_down(_session: Any, _model: str) -> Any:
                raise OperationalError("SELECT 1", {}, Exception("db down"))

            monkeypatch.setattr(chat_module, "select_channel", db_down)
            r_503 = await c.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": "Bearer fg-validtoken123456"},
            )
            assert r_503.status_code == 503
            assert len(_acquire_calls(redis)) == 2
            assert len(_release_calls(redis)) == 2

            # 5. GET /v1/models 不经过限流器
            async def fake_models(_session: Any) -> list[tuple[str, int]]:
                return [("gpt-x", 1700000000)]

            monkeypatch.setattr(models_module, "list_available_models", fake_models)
            r_models = await c.get(
                "/v1/models", headers={"Authorization": "Bearer fg-validtoken123456"}
            )
            assert r_models.status_code == 200
            assert len(_acquire_calls(redis)) == 2  # 调用次数未增加
    finally:
        await app.state.upstream_client.aclose()


def _dummy_sessionmaker() -> Any:
    class _DummyCtx:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *args: object) -> None:
            return None

    return lambda: _DummyCtx()


async def test_lifespan_registers_limiter_singleton_and_closes_before_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class FakeUpstreamClient:
        async def aclose(self) -> None:
            events.append("upstream")

    async def fake_drain(_timeout: float) -> int:
        events.append("drain")
        return 0

    async def fake_close_redis(_client: object) -> None:
        events.append("redis")

    async def fake_close_mysql(_engine: object) -> None:
        events.append("mysql")

    orig_aclose = Limiter.aclose

    async def spy_aclose(self: Limiter, timeout: float = 10.0) -> None:
        events.append("limiter")
        await orig_aclose(self, timeout=timeout)

    monkeypatch.setattr(main, "setup_logging", lambda _level: None)
    monkeypatch.setattr(main, "init_mysql", lambda _settings: ("engine", "sessionmaker"))
    monkeypatch.setattr(main, "init_redis", lambda _settings: FakeRedis())
    monkeypatch.setattr(main, "create_upstream_client", lambda _settings: FakeUpstreamClient())
    monkeypatch.setattr(main, "drain_background_tasks", fake_drain)
    monkeypatch.setattr(main, "close_redis", fake_close_redis)
    monkeypatch.setattr(main, "close_mysql", fake_close_mysql)
    monkeypatch.setattr(Limiter, "aclose", spy_aclose)

    async with main.lifespan(app := FastAPI()):
        assert isinstance(app.state.limiter, Limiter)

    assert events == ["drain", "limiter", "upstream", "redis", "mysql"]


# ------------------------------- M3 收尾：断路退避+探测门闩、移交状态机、n 倍数与池配置


class _FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


async def test_limiter_backoff_fast_skips_and_half_open_gates_single_probe() -> None:
    clock = _FakeClock()
    probe_entered = asyncio.Event()
    probe_gate = asyncio.Event()
    mode = {"state": "fail_immediate"}

    async def handler(_sha: str, args: tuple[Any, ...]) -> Any:
        if args[0] != 3:
            return 1
        if mode["state"] == "fail_immediate":
            raise TimeoutError("redis socket timeout")
        if mode["state"] == "hang_fail":
            probe_entered.set()
            await probe_gate.wait()
            raise TimeoutError("blackhole probe timeout")
        if mode["state"] == "hang_ok":
            probe_entered.set()
            await probe_gate.wait()
            return [0, 0]
        return [0, 0]

    redis = FakeRedis(handler)
    limiter = Limiter(
        redis,
        _settings(rate_limit_fail_open=True),
        timer=clock,
        redis_retry_backoff_seconds=1.0,
    )

    # 1. 首次失败触发 1.0s 短退避
    first = await limiter.acquire(CTX, "req-0", 10)
    assert first.is_noop
    assert len(_acquire_calls(redis)) == 1

    # 2. 退避窗口内 50 个并发请求零等待直走 fail_open，完全不触碰 Redis
    clock.now += 0.5
    fast_leases = await asyncio.gather(*(limiter.acquire(CTX, f"fast-{i}", 10) for i in range(50)))
    assert all(item.is_noop for item in fast_leases)
    assert len(_acquire_calls(redis)) == 1

    # 3. 退避到期瞬间（半开态）：30 个并发请求同时到达，仅放行 1 个协程探测，其余 29 个不排队等待
    clock.now += 0.6
    mode["state"] = "hang_fail"
    tasks = [asyncio.create_task(limiter.acquire(CTX, f"burst-{i}", 10)) for i in range(30)]
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    await asyncio.sleep(0.01)
    done_while_probing = [t for t in tasks if t.done()]
    assert len(done_while_probing) == 29
    assert all(t.result().is_noop for t in done_while_probing)
    assert len(_acquire_calls(redis)) == 2  # 仅增加 1 次探测调用

    # 探测失败 -> 续期 1.0s 退避并释放门闩
    probe_gate.set()
    all_burst = await asyncio.gather(*tasks)
    assert all(item.is_noop for item in all_burst)

    # 续期后的新退避窗口内再次跳过 Redis
    clock.now += 0.4
    assert (await limiter.acquire(CTX, "still-down", 10)).is_noop
    assert len(_acquire_calls(redis)) == 2

    # 4. 下一轮退避到期探测成功 -> 清零退避恢复正常限流
    probe_entered.clear()
    probe_gate.clear()
    clock.now += 0.7
    mode["state"] = "hang_ok"
    recover_task = asyncio.create_task(limiter.acquire(CTX, "probe-ok", 10))
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    # 探测尚未返回前，并发请求仍快速走降级
    bypass_during_ok_probe = await limiter.acquire(CTX, "bypass-ok", 10)
    assert bypass_during_ok_probe.is_noop
    probe_gate.set()
    recovered_lease = await recover_task
    assert not recovered_lease.is_noop
    assert len(_acquire_calls(redis)) == 3

    # 恢复后所有请求正常走 Redis
    mode["state"] = "ok"
    normal_leases = await asyncio.gather(*(limiter.acquire(CTX, f"ok-{i}", 10) for i in range(5)))
    assert all(not item.is_noop for item in normal_leases)
    assert len(_acquire_calls(redis)) == 8


async def test_limiter_cancelled_probe_keeps_latch_until_inflight_finishes() -> None:
    clock = _FakeClock()
    entered = asyncio.Event()
    gate = asyncio.Event()
    tripped = False

    async def handler(_sha: str, args: tuple[Any, ...]) -> Any:
        nonlocal tripped
        if args[0] != 3:
            return 1
        if not tripped:
            tripped = True
            raise TimeoutError("initial trip")
        entered.set()
        await gate.wait()
        return [0, 0]

    redis = FakeRedis(handler)
    limiter = Limiter(redis, _settings(), timer=clock, redis_retry_backoff_seconds=1.0)
    assert (await limiter.acquire(CTX, "trip", 50)).is_noop

    clock.now += 1.1
    probe = asyncio.create_task(limiter.acquire(CTX, "cancelled-probe", 50))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe

    # 底层 EVALSHA 仍在途：门闩保持闭合，新请求不冲连接池
    assert (await limiter.acquire(CTX, "while-hung", 50)).is_noop
    assert len(_acquire_calls(redis)) == 2

    # 底层 EVALSHA 返回成功：自动清零退避并回收孤儿租约
    gate.set()
    await limiter.aclose()
    await asyncio.sleep(0.02)
    await limiter.aclose()
    assert len(_release_calls(redis)) == 1
    next_lease = await limiter.acquire(CTX, "after-heal", 50)
    assert not next_lease.is_noop


async def test_lease_handoff_to_settlement_keeps_renew_loop_alive_and_skips_redis_release() -> None:
    redis = FakeRedis(lambda sha, args: [0, 0] if args[0] == 3 else 1)
    lease = _fast_lease(redis, interval=0.01)
    renew_task = asyncio.create_task(lease.renew_loop())
    await asyncio.sleep(0.03)
    before_handoff = len(_renew_calls(redis))
    assert before_handoff >= 1

    # 首次移交成功，置 _release_claimed=True，但 _stopped 仍为 False
    assert lease.handoff_to_settlement() is True
    assert lease.release_claimed is True
    assert lease.stopped is False
    assert lease.released is False
    # 重复移交幂等返回 False
    assert lease.handoff_to_settlement() is False

    # 移交后流式续租照常继续运行
    await asyncio.sleep(0.04)
    assert not renew_task.done()
    assert len(_renew_calls(redis)) > before_handoff

    # 此后调用 release_for_result / release 仅置 _stopped=True 停续租，不调释放脚本
    await lease.release_for_result(_result(usage=Usage(2, 3, 5)), prompt_tokens_est=2)
    await lease.release(999)
    assert lease.stopped is True
    assert lease.released is True
    assert lease.refunded_tokens == 0
    await asyncio.wait_for(renew_task, timeout=1.0)
    assert _release_calls(redis) == []


async def test_lease_handoff_returns_false_after_release() -> None:
    redis = FakeRedis()
    lease = await _lease(redis)
    await lease.release(200)
    assert lease.released is True
    assert lease.handoff_to_settlement() is False
    assert len(_release_calls(redis)) == 1


async def test_chat_endpoint_multiplies_max_output_estimate_by_choice_count_n(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fluxgate.api.v1 import chat as chat_module

    class StubAuth(KeyAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, raw_key: str) -> AuthContext:
            return CTX

    async def no_channel(_session: Any, _model: str) -> Any:
        raise NotFoundError("Model not found", code="model_not_found")

    monkeypatch.setattr(chat_module, "select_channel", no_channel)
    redis = FakeRedis()
    app = create_app()
    app.state.key_authenticator = StubAuth()
    app.state.limiter = _limiter(redis, rate_limit_default_max_tokens=1024)
    app.state.upstream_client = httpx.AsyncClient()
    app.state.mysql_sessionmaker = _dummy_sessionmaker()
    headers = {"Authorization": "Bearer fg-validtoken123456"}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as c:
            await c.post(
                "/v1/chat/completions",
                json={
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "max_tokens": 100,
                },
                headers=headers,
            )
            await c.post(
                "/v1/chat/completions",
                json={
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "max_tokens": 100,
                    "n": 8,
                },
                headers=headers,
            )
            await c.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "hi"}], "n": 4},
                headers=headers,
            )
        acquires = _acquire_calls(redis)
        est_n1 = acquires[0][7]
        est_n8 = acquires[1][7]
        est_default_n4 = acquires[2][7]
        prompt_only = est_n1 - 100
        assert est_n8 == prompt_only + 100 * 8
        assert est_default_n4 == prompt_only + 1024 * 4
        # 404 回滚时全额回补乘以 n 后的 est_tokens
        assert [r[4] for r in _release_calls(redis)] == [est_n1, est_n8, est_default_n4]
    finally:
        await app.state.upstream_client.aclose()


def test_create_redis_pool_caps_wait_timeout_at_1s_and_accepts_max_connections() -> None:
    from fluxgate.storage.redis.client import create_redis_client, create_redis_pool

    default_cfg = Settings(_env_file=None)
    assert default_cfg.redis_socket_timeout == 5.0
    pool_default: Any = create_redis_pool(default_cfg)
    assert pool_default.timeout == 1.0
    assert pool_default.max_connections == default_cfg.redis_max_connections

    fast_cfg = Settings(_env_file=None, redis_socket_timeout=0.25)
    pool_fast: Any = create_redis_pool(fast_cfg)
    assert pool_fast.timeout == 0.25

    listener_client = create_redis_client(default_cfg, max_connections=2)
    assert listener_client.connection_pool.max_connections == 2


async def test_lifespan_preloads_lua_scripts_and_limits_listener_pool_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from redis.asyncio import Redis as RealRedis

    from fluxgate.storage.redis.lua_registry import get_lua_registry, list_available_lua_scripts

    loaded_scripts: list[str] = []

    class PreloadSpyRedis:
        async def script_load(self, script: str) -> str:
            loaded_scripts.append(script)
            return "a" * 40

        async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
            return [0, 0]

    class FakeUpstreamClient:
        async def aclose(self) -> None:
            return None

    async def noop_drain(_timeout: float) -> int:
        return 0

    async def noop_close(_res: object) -> None:
        return None

    monkeypatch.setattr(main, "setup_logging", lambda _level: None)
    monkeypatch.setattr(main, "init_mysql", lambda _settings: ("engine", "sessionmaker"))
    monkeypatch.setattr(main, "init_redis", lambda _settings: PreloadSpyRedis())
    monkeypatch.setattr(main, "create_upstream_client", lambda _settings: FakeUpstreamClient())
    monkeypatch.setattr(main, "drain_background_tasks", noop_drain)
    monkeypatch.setattr(main, "close_redis", noop_close)
    monkeypatch.setattr(main, "close_mysql", noop_close)

    async with main.lifespan(FastAPI()):
        assert len(loaded_scripts) == len(list_available_lua_scripts())

    # 验证真实 Redis 实例分支为 listener_redis 传入 max_connections=2
    created_max_conns: list[int | None] = []
    dummy_real_redis = RealRedis.from_url("redis://127.0.0.1:1/0", decode_responses=True)

    class _ListenerStub:
        async def aclose(self, **_kw: Any) -> None:
            return None

    def spy_create_redis_client(
        _settings: Any = None, *, pool: Any = None, max_connections: int | None = None
    ) -> Any:
        created_max_conns.append(max_connections)
        return _ListenerStub()

    async def fake_preload(_self: Any, _names: Any = None) -> dict[str, str]:
        return {}

    try:
        monkeypatch.setattr(main, "init_redis", lambda _settings: dummy_real_redis)
        monkeypatch.setattr(main, "create_redis_client", spy_create_redis_client)
        monkeypatch.setattr(
            get_lua_registry(dummy_real_redis), "preload", lambda: fake_preload(None)
        )
        async with main.lifespan(FastAPI()):
            assert created_max_conns == [2]
    finally:
        await dummy_real_redis.aclose()
