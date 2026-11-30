"""M5 任务 A 路由、分布式三态熔断器与首包前故障转移单元测试（不依赖真实 MySQL / Redis）。

覆盖：
1. 优先级分组 + 同组无放回加权随机排序统计检验（固定 seed、条件次选概率、输入顺序无关）；
2. 全 0 / 负权重退化为等权抽样、混合零权重尾部退化；
3. ``CircuitBreaker`` 本地 Redis 故障 ``1.0s`` 短退避 fail-open、半开单协程探测门闩、
   在途取消时自动释放孤儿 ``HALF_OPEN`` 探测槽；
4. 首包前错误分类（429/5xx/超时/401/连接错误/SSE 协议错误重试并计熔断 vs 400/422 不重试不计熔断
   vs ``PoolTimeout`` 不计单渠道熔断 vs 客户端断连立即中止并 ``abort_probe``）；
5. 跳过 ``OPEN`` / ``HALF_OPEN`` 占用渠道不消耗重试次数且不递增 ``fallback_count``、全部渠道
   熔断拦截返回 ``503 upstream_circuit_open`` + ``Retry-After``；
6. 故障转移总超时预算裁剪 ``min(channel.timeout_ms / 1000.0, remaining_budget_s)``；
7. 多渠道部分密文损坏容错与单渠道/主密钥异常 fail-fast 503；
8. 流式首包到达后立即释放请求体与解密密钥引用，以及首包后断流绝不重试。
"""

import asyncio
import gc
import logging
import random
import sys
import uuid
from collections import Counter
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from pydantic import SecretStr
from redis.exceptions import RedisError

from dataplane_support import (
    Behavior,
    FakeUpstream,
    make_sse_stream,
    new_fernet_key,
    parse_sse_data,
    serve_app,
    split_every,
    wait_until,
)
from fluxgate.config import Settings
from fluxgate.core.crypto import encrypt_secret
from fluxgate.core.observability.metrics import (
    FLUXGATE_CIRCUIT_BREAKER_REJECTED_TOTAL,
    FLUXGATE_CIRCUIT_BREAKER_STATE,
    FLUXGATE_CIRCUIT_BREAKER_TRANSITIONS_TOTAL,
    FLUXGATE_PROXY_TTFT_SECONDS,
    FLUXGATE_ROUTER_FAILOVER_TOTAL,
)
from fluxgate.core.proxy.safe_network import create_upstream_client
from fluxgate.core.proxy.stream_proxy import (
    UPSTREAM_INTERRUPTED_EVENT,
    Outcome,
    ProxyContext,
    ProxyLimits,
    ProxyResponse,
    StreamResult,
)
from fluxgate.core.router import (
    AcquireTicket,
    Candidate,
    ChannelSelection,
    CircuitBreaker,
    FailoverSession,
    classify_failure_disposition,
    compute_probe_lease_ms,
    compute_state_ttl_ms,
    iter_weighted_priority,
    order_candidates,
    pick_candidate,
    prepare_failover_plan,
    select_channel,
)
from fluxgate.errors import ServiceUnavailableError
from fluxgate.storage.mysql.models import UpstreamChannel

pytestmark = pytest.mark.unit


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


class _ScriptedCBRedis:
    """模拟 cb_acquire.lua / cb_record.lua 的轻量异步 Redis 桩。"""

    def __init__(self, handler: Callable[[str, int, tuple[Any, ...]], Any]) -> None:
        self.handler = handler
        self.calls: list[tuple[int, tuple[Any, ...]]] = []

    async def script_load(self, _script: str) -> str:
        return "a" * 40

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        self.calls.append((numkeys, keys_and_args))
        res = self.handler(sha, numkeys, keys_and_args)
        if asyncio.iscoroutine(res):
            res = await res
        if isinstance(res, BaseException):
            raise res
        return res


def _cand(
    cid: int,
    *,
    priority: int = 0,
    weight: int = 100,
    base_url: str = "http://127.0.0.1:9",
    api_key_enc: str = "",
    timeout_ms: int = 3000,
    provider_type: str = "openai_compat",
) -> Candidate:
    ch = UpstreamChannel(
        id=cid,
        name=f"ch-{cid}",
        provider_type=provider_type,
        base_url=base_url,
        api_key_enc=api_key_enc,
        priority=priority,
        weight=weight,
        is_enabled=True,
        timeout_ms=timeout_ms,
    )
    return Candidate(channel=ch, upstream_model=f"up-{cid}")


# ==================================== 1. 加权优先级分组与同组无放回随机排序


def test_iter_weighted_priority_groups_and_without_replacement_statistics() -> None:
    # 保持 channel_selector 向后兼容导出符号完整可用
    assert (
        ChannelSelection is not None and select_channel is not None and pick_candidate is not None
    )

    cands = [
        _cand(10, priority=5, weight=9999),
        _cand(1, priority=0, weight=100),
        _cand(2, priority=0, weight=300),
        _cand(3, priority=0, weight=600),
        _cand(99, priority=-2, weight=1),
    ]

    trials = 20_000
    rng = random.Random(20261130)
    first_in_p0: Counter[int] = Counter()
    second_given_3_first: Counter[int] = Counter()

    for _ in range(trials):
        ordered = [c.channel.id for c in iter_weighted_priority(cands, rng=rng)]
        # 无放回排列：长度相等、无重复、跨组严格遵循 priority -2 -> 0 -> 5
        assert len(ordered) == 5 and len(set(ordered)) == 5
        assert ordered[0] == 99
        assert set(ordered[1:4]) == {1, 2, 3}
        assert ordered[4] == 10
        first_in_p0[ordered[1]] += 1
        if ordered[1] == 3:
            second_given_3_first[ordered[2]] += 1

    # 首选概率精确收敛到 10% / 30% / 60%
    assert first_in_p0[1] / trials == pytest.approx(0.10, abs=0.015)
    assert first_in_p0[2] / trials == pytest.approx(0.30, abs=0.015)
    assert first_in_p0[3] / trials == pytest.approx(0.60, abs=0.015)

    # 当 3（权重 600）首先被抽走后，剩余 {1:100, 2:300} 次选条件概率收敛到 25% / 75%
    sub_total = sum(second_given_3_first.values())
    assert sub_total > 10_000
    assert second_given_3_first[1] / sub_total == pytest.approx(0.25, abs=0.02)
    assert second_given_3_first[2] / sub_total == pytest.approx(0.75, abs=0.02)

    # 输入顺序打乱不影响同一种子输出序列
    shuffled = list(reversed(cands))
    assert [c.channel.id for c in order_candidates(cands, rng=random.Random(77))] == [
        c.channel.id for c in order_candidates(shuffled, rng=random.Random(77))
    ]
    assert order_candidates([]) == []


def test_zero_and_negative_weights_degrade_to_uniform_without_replacement() -> None:
    zero_group = [
        _cand(1, priority=0, weight=0),
        _cand(2, priority=0, weight=-10),
        _cand(3, weight=0),
    ]
    rng = random.Random(42)
    first_counts = Counter(
        next(iter_weighted_priority(zero_group, rng=rng)).channel.id for _ in range(9000)
    )
    for cid in (1, 2, 3):
        assert first_counts[cid] / 9000 == pytest.approx(1 / 3, abs=0.025)

    # 混合权重 [100, 0, 0]：首个必中 100，剩余两个 0 权重退化为 50% / 50%
    mixed = [_cand(1, weight=100), _cand(2, weight=0), _cand(3, weight=0)]
    rng_mixed = random.Random(99)
    second_counts: Counter[int] = Counter()
    for _ in range(6000):
        seq = [c.channel.id for c in iter_weighted_priority(mixed, rng=rng_mixed)]
        assert seq[0] == 1 and set(seq[1:]) == {2, 3}
        second_counts[seq[1]] += 1
    assert second_counts[2] / 6000 == pytest.approx(0.50, abs=0.025)


# ==================================== 2. 熔断器 Redis 1s 退避 fail-open 与单探测门闩


async def test_circuit_breaker_redis_failure_1s_backoff_and_single_probe_latch(
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert compute_probe_lease_ms(3000, 30_000) == 30_000
    assert compute_probe_lease_ms(40_000, 30_000) == 45_000
    assert compute_state_ttl_ms(60_000, 30_000) == 300_000
    assert compute_state_ttl_ms(60_000, 50_000) == 500_000

    clock = _FakeClock()
    probe_entered = asyncio.Event()
    probe_gate = asyncio.Event()
    state = {"mode": "down"}

    async def handler(_sha: str, _numkeys: int, keys_and_args: tuple[Any, ...]) -> Any:
        _ = keys_and_args
        if state["mode"] == "down":
            raise RedisError("redis connection refused")
        if state["mode"] == "probe_hang_fail":
            probe_entered.set()
            await probe_gate.wait()
            raise TimeoutError("redis probe timeout")
        if state["mode"] == "probe_hang_ok":
            probe_entered.set()
            await probe_gate.wait()
            return [1, "closed", 3, 0]
        return [1, "closed", 3, 0]

    redis = _ScriptedCBRedis(handler)
    cfg = Settings(_env_file=None, cb_window_seconds=60, cb_open_cooldown_seconds=30)
    cb = CircuitBreaker(redis, cfg, timer=clock, redis_retry_backoff_seconds=1.0)

    caplog.set_level(logging.WARNING)
    # 1) 首次 Redis 异常 -> 标记 1.0s 退避，fail-open 返回 closed
    t0 = await cb.acquire(101, channel_timeout_ms=3000)
    assert t0.allowed is True and t0.mode == "closed" and t0.degraded_noop is True
    assert cb.is_degraded is True
    assert len(redis.calls) == 1

    # 2) 1.0s 退避窗口内 50 个并发请求零等待直走 fail-open，完全不触碰 Redis
    clock.now += 0.5
    burst = await asyncio.gather(*(cb.acquire(101) for _ in range(50)))
    assert all(t.allowed and t.degraded_noop for t in burst)
    assert len(redis.calls) == 1

    # 3) 退避到期：30 个并发请求同时到达，仅 1 个协程探测 Redis，其余 29 个快速旁路
    clock.now += 0.6
    state["mode"] = "probe_hang_fail"
    tasks = [asyncio.create_task(cb.acquire(101)) for _ in range(30)]
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    await asyncio.sleep(0.01)
    bypassed = [t for t in tasks if t.done()]
    assert len(bypassed) == 29
    assert all(t.result().degraded_noop for t in bypassed)
    assert len(redis.calls) == 2

    probe_gate.set()
    probe_results = await asyncio.gather(*tasks)
    assert all(t.allowed and t.degraded_noop for t in probe_results)

    # 4) 下一轮退避到期探测成功 -> 恢复正常 Redis 熔断判定
    probe_entered.clear()
    probe_gate.clear()
    clock.now += 1.1
    state["mode"] = "probe_hang_ok"
    recover_task = asyncio.create_task(cb.acquire(101))
    await asyncio.wait_for(probe_entered.wait(), timeout=1.0)
    during_ok = await cb.acquire(101)
    assert during_ok.degraded_noop is True
    probe_gate.set()
    recovered = await recover_task
    assert recovered.allowed is True and recovered.degraded_noop is False and recovered.epoch == 3
    assert cb.is_degraded is False

    state["mode"] = "ok"
    normal = await cb.acquire(101)
    assert normal.allowed is True and normal.degraded_noop is False
    await cb.aclose()


async def test_circuit_breaker_cancelled_acquire_aborts_orphan_half_open_probe() -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()
    record_events: list[tuple[Any, ...]] = []

    async def handler(_sha: str, _numkeys: int, keys_and_args: tuple[Any, ...]) -> Any:
        # cb_acquire 有 4 个 ARGV（总长 6），cb_record 有 8 个 ARGV（总长 10）
        if len(keys_and_args) == 6:
            entered.set()
            await gate.wait()
            return [2, "half_open", 5, 0]
        record_events.append(keys_and_args)
        return ["half_open", 0]

    redis = _ScriptedCBRedis(handler)
    cb = CircuitBreaker(redis, Settings(_env_file=None))
    acq_task = asyncio.create_task(cb.acquire(77, attempt_id="orphan-probe-1"))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    acq_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acq_task

    gate.set()
    await cb.aclose()
    await asyncio.sleep(0.02)
    await cb.aclose()
    assert len(record_events) == 1
    assert record_events[0][2:6] == ("orphan-probe-1", "half_open", 5, "abort_probe")


# ==================================== 3. 首包前错误分类、预算裁剪与密钥预检容错


@pytest.mark.parametrize(
    ("status", "code", "reason", "retryable", "cb_fail", "abort_probe"),
    [
        (429, "upstream_rate_limited", "upstream_429", True, True, False),
        (502, "upstream_error", "upstream_status_5xx", True, True, False),
        (502, "upstream_error", "upstream_auth_rejected", True, True, False),
        (504, "upstream_timeout", "first_byte_timeout", True, True, False),
        (502, "upstream_error", "connect_error", True, True, False),
        (502, "upstream_error", "blocked_address", True, True, False),
        (502, "upstream_error", "protocol_error", True, True, False),
        (502, "upstream_error", "empty_stream", True, True, False),
        (502, "upstream_error", "invalid_json", True, True, False),
        (502, "upstream_error", "response_too_large", True, True, False),
        # 客户端 4xx 语义错误与全局连接池满：绝不重试、不计熔断失败、若半开则释放探测槽
        (400, "upstream_client_error", "upstream_400", False, False, True),
        (404, "upstream_client_error", "upstream_404", False, False, True),
        (422, "upstream_client_error", "upstream_422", False, False, True),
        (503, "upstream_unavailable", "pool_timeout", False, False, True),
    ],
)
def test_classify_failure_disposition_matrix(
    status: int,
    code: str,
    reason: str,
    retryable: bool,
    cb_fail: bool,
    abort_probe: bool,
) -> None:
    disp = classify_failure_disposition(status=status, code=code, reason=reason)
    assert disp.retryable is retryable
    assert disp.record_cb_failure is cb_fail
    assert disp.abort_half_open_probe is abort_probe


async def test_failover_session_timeout_budget_clamping_and_open_skip_accounting() -> None:
    fernet_key = new_fernet_key()
    cfg = Settings(
        _env_file=None,
        fernet_key=SecretStr(fernet_key),
        router_max_retries=2,
        router_failover_timeout_seconds=1.2,
    )
    enc = encrypt_secret("sk-test-secret-1234", settings=cfg)
    cands = [
        _cand(1, priority=0, timeout_ms=5000, api_key_enc=enc),  # OPEN 跳过
        _cand(2, priority=1, timeout_ms=5000, api_key_enc=enc),  # 第 1 次真实尝试（耗时 0.9s 失败）
        _cand(3, priority=2, timeout_ms=5000, api_key_enc=enc),  # 第 2 次真实尝试（预算仅剩 0.3s）
        _cand(4, priority=3, timeout_ms=5000, api_key_enc=enc),  # 预算耗尽不再尝试
    ]
    plan = prepare_failover_plan(
        cands,
        payload={"model": "gpt-x", "messages": [{"role": "user", "content": "hi"}], "stream": True},
        settings=cfg,
    )
    clock = _FakeClock(start=100.0)

    class _StubCB(CircuitBreaker):
        def __init__(self) -> None:
            super().__init__(None, cfg)
            self.failures: list[int] = []

        async def acquire(
            self, channel_id: int, *, channel_timeout_ms: int = 5000, attempt_id: str | None = None
        ) -> AcquireTicket:
            _ = (channel_timeout_ms, attempt_id)
            if channel_id == 1:
                return AcquireTicket(False, 1, "a1", "open", 1, 4200)
            return AcquireTicket(True, channel_id, f"a-{channel_id}", "closed", 0, 0)

        async def record_failure(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            self.failures.append(ticket.channel_id)
            return "closed", False

    cb = _StubCB()
    session = FailoverSession(plan, model="gpt-x", timer=clock)

    # 渠道 1 因 OPEN 被跳过：不计 attempts_made 与 fallback_count，渠道 2 超时裁剪至 1.2s
    att1 = await session.next_attempt(cb)
    assert att1 is not None
    assert att1.channel_id == 2
    assert att1.fallback_count == 0
    assert att1.first_byte_timeout_s == pytest.approx(1.2)
    assert session.attempts_made == 1

    # 模拟渠道 2 耗时 0.9s 后 502 失败 -> 剩余总预算仅剩 0.3s
    clock.now += 0.9
    cont = await session.on_failure(
        cb,
        att1.ticket,
        status=502,
        code="upstream_error",
        reason="upstream_status_5xx",
        failure_obj="f1",
    )
    assert cont is True

    att2 = await session.next_attempt(cb)
    assert att2 is not None
    assert att2.channel_id == 3
    assert att2.fallback_count == 1
    assert att2.first_byte_timeout_s == pytest.approx(0.3)

    # 再过 0.35s 预算耗尽 -> 渠道 4 不再发起尝试
    clock.now += 0.35
    cont2 = await session.on_failure(
        cb,
        att2.ticket,
        status=504,
        code="upstream_timeout",
        reason="first_byte_timeout",
        failure_obj="f2",
    )
    assert cont2 is False
    assert session.budget_exhausted is True
    assert await session.next_attempt(cb) is None
    assert cb.failures == [2, 3]
    assert plan.is_released is True


def test_prepare_failover_plan_corrupted_secret_tolerance_and_fail_fast(
    caplog: pytest.LogCaptureFixture,
) -> None:
    good_key = new_fernet_key()
    other_key = Fernet.generate_key().decode()
    cfg = Settings(_env_file=None, fernet_key=SecretStr(good_key))
    good_enc = encrypt_secret("sk-healthy-secret-8888", settings=cfg)
    foreign_enc = Fernet(other_key.encode()).encrypt(b"sk-foreign-secret-9999").decode()
    tampered = "TAMPERED-CIPHER-NEVER-LEAK-777"
    payload = {"model": "gpt-x", "messages": [{"role": "user", "content": "hi"}], "stream": False}

    # 1) 单渠道密文损坏 -> fail-fast 503（与 M2/M4 100% 兼容）
    with pytest.raises(ServiceUnavailableError):
        prepare_failover_plan([_cand(1, api_key_enc=tampered)], payload=payload, settings=cfg)

    # 2) 主密钥缺失 -> 即使存在渠道也立即 503
    empty_cfg = Settings(_env_file=None, fernet_key=SecretStr(""))
    with pytest.raises(ServiceUnavailableError):
        prepare_failover_plan([_cand(1, api_key_enc=good_enc)], payload=payload, settings=empty_cfg)

    # 3) 多渠道中个别密文损坏 -> 剔除损坏渠道、记录脱敏 WARNING、保留健康渠道
    caplog.set_level(logging.WARNING)
    plan = prepare_failover_plan(
        [
            _cand(11, priority=0, api_key_enc=tampered),
            _cand(12, priority=0, api_key_enc=foreign_enc),
            _cand(13, priority=1, api_key_enc=good_enc),
        ],
        payload=payload,
        settings=cfg,
    )
    assert plan.initial_channel_id == 13
    warn_text = caplog.text
    assert "11" in warn_text and "12" in warn_text
    for secret in (tampered, foreign_enc, good_enc, "sk-healthy-secret-8888", "sk-foreign-secret"):
        assert secret not in warn_text


# ==================================== 4. 真实 Socket 下 ProxyResponse 跨渠道故障转移与内存释放


async def test_proxy_response_socket_failover_non_retryable_4xx_all_open_and_body_release() -> None:
    primary = FakeUpstream()
    backup = FakeUpstream()
    await primary.start()
    await backup.start()
    fernet_key = new_fernet_key()
    cfg = Settings(
        _env_file=None,
        fernet_key=SecretStr(fernet_key),
        allow_private_upstream_urls=True,
        router_max_retries=2,
        router_failover_timeout_seconds=10.0,
    )
    enc = encrypt_secret("sk-chan-secret-1234", settings=cfg)
    upstream_client = create_upstream_client(cfg)

    cb_modes: dict[int, tuple[bool, str, int]] = {}
    aborted_probes: list[int] = []
    recorded_failures: list[int] = []
    recorded_successes: list[int] = []

    class _TrackingCB(CircuitBreaker):
        def __init__(self) -> None:
            super().__init__(None, cfg)

        async def acquire(
            self, channel_id: int, *, channel_timeout_ms: int = 5000, attempt_id: str | None = None
        ) -> AcquireTicket:
            _ = (channel_timeout_ms, attempt_id)
            allowed, mode, retry_ms = cb_modes.get(channel_id, (True, "closed", 0))
            if not allowed:
                FLUXGATE_CIRCUIT_BREAKER_REJECTED_TOTAL.labels(
                    channel_id=str(channel_id), state=mode
                ).inc()
            return AcquireTicket(
                allowed=allowed,
                channel_id=channel_id,
                attempt_id=uuid.uuid4().hex,
                mode=mode,  # type: ignore[arg-type]
                epoch=1,
                retry_after_ms=retry_ms,
            )

        async def record_failure(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            recorded_failures.append(ticket.channel_id)
            return "closed", False

        async def record_success(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            recorded_successes.append(ticket.channel_id)
            return "closed", False

        async def abort_probe(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            aborted_probes.append(ticket.channel_id)
            return "half_open", False

    cb = _TrackingCB()
    results: list[StreamResult] = []
    plans: list[Any] = []

    from fastapi import FastAPI, Request
    from starlette.responses import Response

    app = FastAPI()

    @app.post("/v1/chat/completions")
    async def endpoint(request: Request) -> Response:
        body_dict: dict[str, Any] = await request.json()
        cands = [
            _cand(101, priority=0, base_url=primary.base_url, api_key_enc=enc, timeout_ms=300),
            _cand(202, priority=1, base_url=backup.base_url, api_key_enc=enc, timeout_ms=2000),
        ]
        plan = prepare_failover_plan(cands, payload=body_dict, settings=cfg)
        plans.append(plan)
        ctx = ProxyContext(
            request_id="req-1",
            internal_request_id=str(uuid.uuid4()),
            tenant_id=1,
            api_key_id=1,
            channel_id=None,
            model="gpt-x",
            stream=bool(body_dict.get("stream", False)),
        )

        async def on_res(res: StreamResult) -> None:
            results.append(res)

        return ProxyResponse(
            client=upstream_client,
            ctx=ctx,
            limits=ProxyLimits.from_settings(cfg, channel_timeout_ms=2000),
            on_result=on_res,
            failover_plan=plan,
            circuit_breaker=cb,
        )

    try:
        async with serve_app(app) as url:
            async with httpx.AsyncClient(base_url=url, timeout=10.0) as client:
                # Case A: 主渠道 401（渠道密钥被上游拒绝）-> 计熔断失败并无感切备用渠道 200
                before_failover = FLUXGATE_ROUTER_FAILOVER_TOTAL.labels(
                    model="gpt-x",
                    from_channel_id="101",
                    reason="upstream_auth_rejected",
                )._value.get()
                primary.behavior = Behavior(status=401, body=b'{"error":"bad_upstream_key"}')
                sse_ok = make_sse_stream(["ok", "!"], prompt_tokens=4)
                backup.behavior = Behavior(pieces=split_every(sse_ok, 24))
                r_ok = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-x",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": True,
                    },
                )
                assert r_ok.status_code == 200
                assert parse_sse_data(r_ok.content)[-1] == "[DONE]"
                assert await wait_until(lambda: len(results) == 1)
                assert results[-1].channel_id == 202 and results[-1].fallback_count == 1
                assert recorded_failures == [101] and recorded_successes == [202]
                after_failover = FLUXGATE_ROUTER_FAILOVER_TOTAL.labels(
                    model="gpt-x",
                    from_channel_id="101",
                    reason="upstream_auth_rejected",
                )._value.get()
                assert after_failover == before_failover + 1

                # Case B: HALF_OPEN 探测返回客户端语义错误 400 -> 不重试、不计熔断、释放探测槽
                cb_modes[101] = (True, "half_open", 0)
                primary.behavior = Behavior(status=400, body=b'{"error":"bad param"}')
                backup.requests.clear()
                r_400 = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-x",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": False,
                    },
                )
                assert r_400.status_code == 400
                assert backup.requests == []
                assert aborted_probes == [101]
                assert recorded_failures == [101]  # 未增加
                assert await wait_until(lambda: len(results) == 2)
                assert results[-1].channel_id == 101 and results[-1].fallback_count == 0

                # Case C: 全部候选 OPEN / HALF_OPEN 占用 -> 503 upstream_circuit_open + Retry-After
                cb_modes[101] = (False, "open", 2300)
                cb_modes[202] = (False, "half_open", 1100)
                primary.requests.clear()
                backup.requests.clear()
                r_503 = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-x",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": True,
                    },
                )
                assert r_503.status_code == 503
                assert r_503.json()["error"]["code"] == "upstream_circuit_open"
                assert r_503.headers["retry-after"] == "2"  # ceil(min(2300, 1100) / 1000) == 2
                assert primary.requests == [] and backup.requests == []
                assert await wait_until(lambda: len(results) == 3)
                assert results[-1].channel_id is None and results[-1].fallback_count == 0

                # Case D: 首包后中途断流 -> 绝不切换备用渠道，发脱敏中断帧
                cb_modes.clear()
                partial = make_sse_stream(["part"], done=False, include_usage=False)
                primary.behavior = Behavior(pieces=[partial], close_after_pieces=1)
                backup.requests.clear()
                r_abort = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-x",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": True,
                    },
                )
                assert r_abort.status_code == 200
                assert UPSTREAM_INTERRUPTED_EVENT in r_abort.content
                assert backup.requests == []
                assert await wait_until(lambda: len(results) == 4)
                assert results[-1].outcome is Outcome.UPSTREAM_ABORTED
                assert results[-1].channel_id == 101 and results[-1].fallback_count == 0

                # Case D2: PoolTimeout（503 upstream_unavailable）不计单渠道熔断、半开时释放探测槽
                cb_modes[101] = (True, "half_open", 0)
                aborted_probes.clear()
                backup.requests.clear()
                orig_send: Any = upstream_client.send

                async def raise_pool_timeout(*_a: Any, **_kw: Any) -> Any:
                    raise httpx.PoolTimeout("pool exhausted")

                upstream_client.send = raise_pool_timeout
                try:
                    r_pool = await client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-x",
                            "messages": [{"role": "user", "content": "hi"}],
                            "stream": False,
                        },
                    )
                finally:
                    upstream_client.send = orig_send
                assert r_pool.status_code == 503
                assert r_pool.json()["error"]["code"] == "upstream_unavailable"
                assert backup.requests == []
                assert aborted_probes == [101]
                assert recorded_failures == [101]
                assert await wait_until(lambda: len(results) == 5)

                # Case D3: 客户端在首包前主动断连 -> 关闭在途上游、shield 内 abort_probe、499 收尾
                cb_modes[101] = (True, "half_open", 0)
                aborted_probes.clear()
                primary.disconnect_event.clear()
                primary.behavior = Behavior(hang_before_headers=True)
                backup.requests.clear()
                with pytest.raises(httpx.ReadTimeout):
                    await client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-x",
                            "messages": [{"role": "user", "content": "hi"}],
                            "stream": True,
                        },
                        timeout=0.15,
                    )
                assert await primary.wait_disconnect(1.0)
                assert await wait_until(lambda: len(results) == 6)
                assert results[-1].status == 499
                assert results[-1].outcome is Outcome.CLIENT_DISCONNECTED
                assert aborted_probes == [101]
                assert backup.requests == []
                cb_modes.clear()

        # Case E: 直接验证长流期间首包一到即刻释放大 payload 与解密密钥引用
        primary.behavior = Behavior(
            endless_event=b'data: {"choices":[{"delta":{"content":"x"}}]}\n\n'
        )
        big_msg = "M" * 65536
        payload_obj: dict[str, Any] = {
            "model": "gpt-x",
            "messages": [{"role": "user", "content": big_msg}],
            "stream": True,
        }
        direct_plan = prepare_failover_plan(
            [_cand(101, base_url=primary.base_url, api_key_enc=enc)],
            payload=payload_obj,
            settings=cfg,
        )
        del big_msg
        before_refs = sys.getrefcount(payload_obj)
        assert before_refs > 2

        sent_msgs: list[dict[str, Any]] = []
        never = asyncio.Event()

        async def receive() -> dict[str, Any]:
            await never.wait()
            return {"type": "http.disconnect"}

        async def send(msg: dict[str, Any]) -> None:
            sent_msgs.append(msg)

        proxy = ProxyResponse(
            client=upstream_client,
            ctx=ProxyContext("r", str(uuid.uuid4()), 1, 1, None, "gpt-x", True),
            limits=ProxyLimits.from_settings(cfg, channel_timeout_ms=2000),
            failover_plan=direct_plan,
            circuit_breaker=cb,
        )
        raw_send: Any = send
        stream_task = asyncio.ensure_future(proxy({"type": "http", "state": {}}, receive, raw_send))
        try:
            assert await wait_until(lambda: len(sent_msgs) >= 2, timeout=3.0)
            for _ in range(3):
                gc.collect()
                await asyncio.sleep(0)
            assert direct_plan.is_released is True
            assert sys.getrefcount(payload_obj) == 2
        finally:
            stream_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stream_task
    finally:
        await upstream_client.aclose()
        await primary.stop()
        await backup.stop()


# ==================================== 5. M5 跨模块评审收敛补充单测


async def test_partial_open_skip_then_budget_exhausted_returns_504_not_503() -> None:
    """【评审 一般-1】部分候选 OPEN 跳过 + 后续候选触发总预算耗尽时，必返 504 而非 503。"""
    fernet_key = new_fernet_key()
    cfg = Settings(
        _env_file=None,
        fernet_key=SecretStr(fernet_key),
        allow_private_upstream_urls=True,
        router_max_retries=2,
        router_failover_timeout_seconds=0.06,
    )
    enc = encrypt_secret("sk-budget-test-1234", settings=cfg)
    payload = {"model": "gpt-x", "messages": [{"role": "user", "content": "hi"}], "stream": True}

    # 1) FailoverSession 纯状态机：渠道 1 OPEN 跳过，进入渠道 2 前总预算已耗尽
    clock = _FakeClock(start=500.0)
    plan1 = prepare_failover_plan(
        [
            _cand(1, priority=0, api_key_enc=enc),
            _cand(2, priority=1, api_key_enc=enc),
        ],
        payload=dict(payload),
        settings=cfg,
    )

    class _ClockSkewCB(CircuitBreaker):
        def __init__(self) -> None:
            super().__init__(None, cfg)
            self.aborted: list[int] = []

        async def acquire(
            self, channel_id: int, *, channel_timeout_ms: int = 5000, attempt_id: str | None = None
        ) -> AcquireTicket:
            _ = (channel_timeout_ms, attempt_id)
            if channel_id == 1:
                clock.now += 0.08  # 跳过渠道 1 后总预算已超期
                return AcquireTicket(False, 1, "a1", "open", 1, 3000)
            return AcquireTicket(True, channel_id, "a2", "closed", 0, 0)

        async def abort_probe(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            self.aborted.append(ticket.channel_id)
            return "half_open", False

    session1 = FailoverSession(plan1, model="gpt-x", timer=clock)
    assert await session1.next_attempt(_ClockSkewCB()) is None
    assert session1.attempts_made == 0
    assert session1.budget_exhausted is True
    assert session1.all_circuits_open is False

    # 2) ProxyResponse 端到端：101 OPEN 跳过，202 acquire 慢返回 half_open 后耗尽预算 -> 504
    upstream = FakeUpstream()
    await upstream.start()
    upstream_client = create_upstream_client(cfg)
    aborted_ids: list[int] = []
    results: list[StreamResult] = []

    class _SlowSecondAcquireCB(CircuitBreaker):
        def __init__(self) -> None:
            super().__init__(None, cfg)

        async def acquire(
            self, channel_id: int, *, channel_timeout_ms: int = 5000, attempt_id: str | None = None
        ) -> AcquireTicket:
            _ = (channel_timeout_ms, attempt_id)
            if channel_id == 101:
                return AcquireTicket(False, 101, "t-101", "open", 1, 4000)
            await asyncio.sleep(0.09)
            return AcquireTicket(True, 202, "t-202", "half_open", 2, 0)

        async def abort_probe(self, ticket: AcquireTicket) -> tuple[Any, bool]:
            aborted_ids.append(ticket.channel_id)
            return "half_open", False

    from fastapi import FastAPI, Request
    from starlette.responses import Response

    app = FastAPI()
    cb = _SlowSecondAcquireCB()

    @app.post("/v1/chat/completions")
    async def endpoint(request: Request) -> Response:
        body_dict: dict[str, Any] = await request.json()
        plan = prepare_failover_plan(
            [
                _cand(101, priority=0, base_url=upstream.base_url, api_key_enc=enc),
                _cand(202, priority=1, base_url=upstream.base_url, api_key_enc=enc),
            ],
            payload=body_dict,
            settings=cfg,
        )

        async def on_res(res: StreamResult) -> None:
            results.append(res)

        return ProxyResponse(
            client=upstream_client,
            ctx=ProxyContext(
                request_id="req-budget",
                internal_request_id=str(uuid.uuid4()),
                tenant_id=1,
                api_key_id=1,
                channel_id=None,
                model="gpt-x",
                stream=bool(body_dict.get("stream", False)),
            ),
            limits=ProxyLimits.from_settings(cfg, channel_timeout_ms=2000),
            on_result=on_res,
            failover_plan=plan,
            circuit_breaker=cb,
        )

    try:
        async with serve_app(app) as url:
            async with httpx.AsyncClient(base_url=url, timeout=5.0) as client:
                for stream_flag in (True, False):
                    resp = await client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-x",
                            "messages": [{"role": "user", "content": "hi"}],
                            "stream": stream_flag,
                        },
                    )
                    assert resp.status_code == 504
                    assert resp.json()["error"]["code"] == "upstream_timeout"
                    assert "retry-after" not in resp.headers
                assert upstream.requests == []
                assert aborted_ids == [202, 202]
                assert await wait_until(lambda: len(results) == 2)
                for res in results:
                    assert res.status == 504
                    assert res.channel_id is None
                    assert res.fallback_count == 0
    finally:
        await upstream_client.aclose()
        await upstream.stop()


async def test_circuit_breaker_long_timeout_channel_state_ttl_guard() -> None:
    """【评审 一般-2】timeout_ms=600_000 时 state_ttl_ms 至少为 probe_lease_ms * 2。"""
    recorded_args: list[tuple[Any, ...]] = []

    def handler(_sha: str, _numkeys: int, keys_and_args: tuple[Any, ...]) -> Any:
        recorded_args.append(keys_and_args)
        return [2, "half_open", 1, 0]

    redis = _ScriptedCBRedis(handler)
    cfg = Settings(_env_file=None, cb_window_seconds=60, cb_open_cooldown_seconds=30)
    cb = CircuitBreaker(redis, cfg)

    ticket = await cb.acquire(88, channel_timeout_ms=600_000, attempt_id="long-probe")
    assert ticket.allowed is True and ticket.mode == "half_open"
    assert len(recorded_args) == 1
    # keys_and_args = (k1, k2, attempt_id, open_cooldown_ms, probe_lease_ms, state_ttl_ms)
    _, _, aid, open_cooldown_ms, probe_lease_ms, state_ttl_ms = recorded_args[0]
    assert aid == "long-probe"
    assert open_cooldown_ms == 30_000
    assert probe_lease_ms == 605_000
    assert state_ttl_ms == 1_210_000
    assert state_ttl_ms > probe_lease_ms
    await cb.aclose()


async def test_circuit_breaker_cancelled_record_probe_syncs_backoff_and_healthy_metrics() -> None:
    """【评审 一般-3】_record 恢复探测协程被取消时：失败刷新退避窗口，成功恢复健康并同步指标。"""
    clock = _FakeClock(start=1000.0)
    entered = asyncio.Event()
    gate = asyncio.Event()
    mode = {"behavior": "down"}

    async def handler(_sha: str, _numkeys: int, keys_and_args: tuple[Any, ...]) -> Any:
        _ = keys_and_args
        if mode["behavior"] == "down":
            raise RedisError("initial down")
        if mode["behavior"] == "probe_record_fail":
            entered.set()
            await gate.wait()
            raise TimeoutError("record probe timeout")
        if mode["behavior"] == "probe_record_open":
            entered.set()
            await gate.wait()
            return ["open", 1]
        return [1, "closed", 2, 0]

    redis = _ScriptedCBRedis(handler)
    cfg = Settings(_env_file=None, cb_window_seconds=60, cb_open_cooldown_seconds=30)
    cb = CircuitBreaker(redis, cfg, timer=clock, redis_retry_backoff_seconds=1.0)

    # 先让熔断器进入降级退避态（_redis_down_until = 1001.0）
    t_deg = await cb.acquire(303)
    assert t_deg.degraded_noop is True and cb.is_degraded is True
    assert len(redis.calls) == 1

    # 1) 退避到期（t=1001.2）：_record 抢到恢复探测门闩后调用方被取消，底层随后超时失败
    clock.now = 1001.2
    mode["behavior"] = "probe_record_fail"
    real_ticket = AcquireTicket(
        allowed=True,
        channel_id=303,
        attempt_id="rec-probe-1",
        mode="closed",
        epoch=0,
        retry_after_ms=0,
    )
    rec_task_fail = asyncio.create_task(cb.record_failure(real_ticket))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    assert len(redis.calls) == 2

    clock.now = 1001.5
    rec_task_fail.cancel()
    with pytest.raises(asyncio.CancelledError):
        await rec_task_fail

    # 底层尚未结束期间，门闩仍为 True，并发请求不会击穿至 Redis
    bypass_inflight = await cb.acquire(303)
    assert bypass_inflight.degraded_noop is True
    assert len(redis.calls) == 2

    # 放行底层失败：回调必须在 t=1001.5 刷新 _redis_down_until = 1002.5
    gate.set()
    await cb.aclose()
    await asyncio.sleep(0)
    assert cb.is_degraded is True

    # t=1002.2 仍处于新退避窗口内，绝不击穿访问 Redis！
    clock.now = 1002.2
    bypass_after_fail = await cb.acquire(303)
    assert bypass_after_fail.degraded_noop is True
    assert len(redis.calls) == 2

    # 2) 新退避到期（t=1002.6）：_record 恢复探测被取消，但底层成功返回 ("open", 1)
    entered.clear()
    gate.clear()
    clock.now = 1002.6
    mode["behavior"] = "probe_record_open"
    before_trans = FLUXGATE_CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
        channel_id="303",
        to_state="open",
    )._value.get()

    rec_task_ok = asyncio.create_task(cb.record_failure(real_ticket))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    rec_task_ok.cancel()
    with pytest.raises(asyncio.CancelledError):
        await rec_task_ok

    gate.set()
    await cb.aclose()
    await asyncio.sleep(0)

    assert cb.is_degraded is False
    assert FLUXGATE_CIRCUIT_BREAKER_STATE.labels(channel_id="303")._value.get() == 2
    after_trans = FLUXGATE_CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
        channel_id="303",
        to_state="open",
    )._value.get()
    assert after_trans == before_trans + 1

    # 已恢复健康：后续 acquire 正常走 Redis
    mode["behavior"] = "healthy"
    normal = await cb.acquire(303)
    assert normal.degraded_noop is False and normal.epoch == 2
    await cb.aclose()


async def test_failover_stream_ttft_measures_winning_attempt_not_total_request() -> None:
    """【评审 建议-1】主渠道慢超时切备用快首包时，ttft_ms 仅计备用耗时，latency_ms 计总耗时。"""
    slow_primary = FakeUpstream()
    fast_backup = FakeUpstream()
    await slow_primary.start()
    await fast_backup.start()

    fernet_key = new_fernet_key()
    cfg = Settings(
        _env_file=None,
        fernet_key=SecretStr(fernet_key),
        allow_private_upstream_urls=True,
        router_max_retries=2,
        router_failover_timeout_seconds=5.0,
    )
    enc = encrypt_secret("sk-ttft-secret-5678", settings=cfg)
    upstream_client = create_upstream_client(cfg)
    results: list[StreamResult] = []

    slow_primary.behavior = Behavior(hang_before_headers=True)
    sse_payload = make_sse_stream(["fast", "-backup"], prompt_tokens=3)
    fast_backup.behavior = Behavior(pieces=split_every(sse_payload, 32))

    from fastapi import FastAPI, Request
    from starlette.responses import Response

    app = FastAPI()

    @app.post("/v1/chat/completions")
    async def endpoint(request: Request) -> Response:
        body_dict: dict[str, Any] = await request.json()
        plan = prepare_failover_plan(
            [
                _cand(
                    501,
                    priority=0,
                    base_url=slow_primary.base_url,
                    api_key_enc=enc,
                    timeout_ms=280,
                ),
                _cand(
                    502,
                    priority=1,
                    base_url=fast_backup.base_url,
                    api_key_enc=enc,
                    timeout_ms=2000,
                ),
            ],
            payload=body_dict,
            settings=cfg,
        )

        async def on_res(res: StreamResult) -> None:
            results.append(res)

        return ProxyResponse(
            client=upstream_client,
            ctx=ProxyContext(
                request_id="req-ttft",
                internal_request_id=str(uuid.uuid4()),
                tenant_id=1,
                api_key_id=1,
                channel_id=None,
                model="gpt-ttft",
                stream=True,
            ),
            limits=ProxyLimits.from_settings(cfg, channel_timeout_ms=2000),
            on_result=on_res,
            failover_plan=plan,
            circuit_breaker=CircuitBreaker(None, cfg),
        )

    try:
        before_sum = FLUXGATE_PROXY_TTFT_SECONDS.labels(
            model="gpt-ttft",
            channel_id="502",
        )._sum.get()
        async with serve_app(app) as url:
            async with httpx.AsyncClient(base_url=url, timeout=5.0) as client:
                resp = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-ttft",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": True,
                    },
                )
                assert resp.status_code == 200
                assert parse_sse_data(resp.content)[-1] == "[DONE]"

        assert await wait_until(lambda: len(results) == 1)
        res = results[0]
        assert res.channel_id == 502 and res.fallback_count == 1
        assert res.ttft_ms is not None
        # 主渠道超时约 280ms；备用渠道本地首包应在数毫秒至几十毫秒内完成，绝不叠加主渠道的 280ms
        assert res.ttft_ms < 180
        assert res.latency_ms >= 260
        assert res.latency_ms >= res.ttft_ms

        after_sum = FLUXGATE_PROXY_TTFT_SECONDS.labels(
            model="gpt-ttft",
            channel_id="502",
        )._sum.get()
        assert after_sum - before_sum == pytest.approx(res.ttft_ms / 1000.0, abs=1e-6)
    finally:
        await upstream_client.aclose()
        await slow_primary.stop()
        await fast_backup.stop()
