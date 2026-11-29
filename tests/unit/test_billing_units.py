"""M4 任务 A 纯逻辑单元测试（不触碰任何外部 MySQL / Redis）。

覆盖：
1. ``pricing.py`` 纯整数向上取整公式边界（0 分子、1 Token 极低单价向上取整为 1 微元、
   1,000,000 整除邻域、``n > 1``、超 ``2^53`` 大整数精确不丢失精度、非法入参拒绝）；
2. ``PricingCache`` 命中、负哨兵防穿透、Singleflight 合并并发回源、L1 TTL 过期、
   ``invalidate_model_l1`` / ``clear_l1`` 阻止陈旧回源写回、Pub/Sub ``pricing`` 消息解析与重连清理、
   MySQL 异常 503 不污染缓存；
3. ``QuotaManager`` 三种结算场景（首包前失败 ``none``、官方 ``upstream`` 封顶 ``max_freeze``、
   无 usage ``estimated`` + ``> 1 MiB`` 截断字符补计 ``ceil(extra / 3)``）、``lease.is_noop`` 时
   ``tpm_refund = 0``、Redis 故障严格 fail-closed 503、``prefreeze`` 与 ``settle`` 取消保护；
4. ``chat.py`` 选路 404 优先于未定价 503 ``pricing_not_configured``、余额不足 402 回滚租约；
5. ``analytics`` Schema 校验与 ``ADMIN_SUBMODULES`` 注册检查。
"""

import asyncio
import hashlib
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from pydantic import ValidationError
from redis.exceptions import NoScriptError, RedisError
from sqlalchemy.exc import OperationalError

from fluxgate.api.admin import ADMIN_SUBMODULES
from fluxgate.api.admin.schemas.analytics import LedgerListOut, LedgerOut
from fluxgate.api.v1 import chat as chat_module
from fluxgate.config import Settings
from fluxgate.core.auth.auth_cache import AuthCache
from fluxgate.core.auth.invalidation_listener import (
    Invalidation,
    InvalidationListener,
    parse_invalidation_message,
)
from fluxgate.core.auth.key_authenticator import AuthContext, KeyAuthenticator
from fluxgate.core.billing.pricing import (
    PricingCache,
    PricingFact,
    build_pricing_invalidation_payload,
    calc_token_cost_micros,
)
from fluxgate.core.billing.quota_manager import (
    QuotaManager,
    Reservation,
    compute_settlement_amounts,
)
from fluxgate.core.crypto import encrypt_secret
from fluxgate.core.proxy.sse import OUTPUT_TEXT_RETAIN_LIMIT, Usage
from fluxgate.core.proxy.stream_proxy import Outcome, ResultUsageSource, StreamResult
from fluxgate.core.ratelimit.limiter import Lease, Limiter
from fluxgate.core.router.channel_selector import ChannelSelection
from fluxgate.errors import NotFoundError, QuotaExceededError, ServiceUnavailableError
from fluxgate.main import create_app
from fluxgate.storage.mysql.models import LedgerChangeType, UpstreamChannel

pytestmark = pytest.mark.unit

AUTH_CTX = AuthContext(
    tenant_id=11,
    api_key_id=22,
    rpm_limit=100,
    tpm_limit=100_000,
    concurrency_limit=10,
)


class _FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


# ===================================================================== 1. 整数向上取整公式


@pytest.mark.parametrize(
    ("prompt_tok", "comp_tok", "in_price", "out_price", "expected"),
    [
        # 分子为 0 一律返回 0
        (0, 0, 0, 0, 0),
        (0, 0, 500_000, 1_500_000, 0),
        (10_000, 20_000, 0, 0, 0),
        (500, 0, 0, 9_000_000, 0),
        (0, 500, 9_000_000, 0, 0),
        # 1 token 极低单价（1 微元 / 1M Token）向上取整为 1 微元
        (1, 0, 1, 0, 1),
        (0, 1, 0, 1, 1),
        # 1_000_000 整除边界：999_999 -> 1, 1_000_000 -> 1, 1_000_001 -> 2
        (999_999, 0, 1, 0, 1),
        (1_000_000, 0, 1, 0, 1),
        (1_000_001, 0, 1, 0, 2),
        (500_000, 500_000, 1, 1, 1),
        (500_000, 500_001, 1, 1, 2),
        # 典型模型定价（如 input=150_000, output=600_000 微元/1M）
        (10, 20, 150_000, 600_000, 14),  # (1.5M + 12M) / 1M = 13.5 -> 14
        # n > 1 输出成倍放大
        (100, 1024 * 4, 100_000, 200_000, 830),  # (10M + 819.2M) / 1M = 829.2 -> 830
        # 超 IEEE 754 float 53 位尾数精度的大数：浮点会丢 +1 误算为 10**12，整数得 10**12 + 1
        (10**18 + 1, 0, 1, 0, 10**12 + 1),
        # 最大配置单价 10^12 * 最大输出 16 * 10^6 不溢出
        (1_000_000, 16_000_000, 10**12, 10**12, 17 * 10**12),
    ],
)
def test_calc_token_cost_micros_ceil_boundaries_and_big_int_precision(
    prompt_tok: int,
    comp_tok: int,
    in_price: int,
    out_price: int,
    expected: int,
) -> None:
    result = calc_token_cost_micros(prompt_tok, comp_tok, in_price, out_price)
    assert isinstance(result, int) and not isinstance(result, bool)
    assert result == expected


@pytest.mark.parametrize(
    ("args",),
    [
        ((-1, 0, 100, 100),),
        ((0, -1, 100, 100),),
        ((0, 0, -1, 100),),
        ((0, 0, 100, -1),),
        ((True, 0, 100, 100),),
        ((0, False, 100, 100),),
        ((1.5, 0, 100, 100),),
        ((1, 0, 100.0, 100),),
        (("10", 0, 100, 100),),
        ((None, 0, 100, 100),),
    ],
)
def test_calc_token_cost_micros_rejects_negative_bool_and_non_int(args: tuple[Any, ...]) -> None:
    with pytest.raises(ValueError):
        calc_token_cost_micros(*args)


# ========================================================= 2. PricingCache 与 Pub/Sub 失效


async def test_pricing_cache_hit_negative_sentinel_singleflight_and_invalidation() -> None:
    clock = _FakeClock()
    settings = Settings(_env_file=None, auth_l1_ttl_seconds=5)
    cache = PricingCache(settings, timer=clock)

    fact_v1 = PricingFact("gpt-x", 100_000, 200_000, 2048)
    fact_v2 = PricingFact("gpt-x", 300_000, 600_000, 4096)
    db: dict[str, PricingFact] = {"gpt-x": fact_v1}
    gate = asyncio.Event()
    entered = asyncio.Event()

    async def slow_loader(model: str) -> PricingFact | None:
        val = db.get(model)
        entered.set()
        await gate.wait()
        return val

    # 1. 40 并发冷启动访问同一模型 -> Singleflight 仅回源 1 次
    tasks = [
        asyncio.create_task(cache.get("gpt-x", loader=lambda: slow_loader("gpt-x")))
        for _ in range(40)
    ]
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    gate.set()
    results = await asyncio.gather(*tasks)
    assert results == [fact_v1] * 40
    assert cache.stats.mysql_lookup == 1
    assert cache.stats.singleflight_joined == 39

    # 2. L1 命中不查库；TTL 到期后重新加载新值
    assert await cache.get("gpt-x", loader=lambda: slow_loader("gpt-x")) == fact_v1
    assert cache.stats.l1_hit == 1
    assert cache.stats.mysql_lookup == 1

    db["gpt-x"] = fact_v2
    clock.now += 5.1
    assert await cache.get("gpt-x", loader=lambda: slow_loader("gpt-x")) == fact_v2
    assert cache.stats.mysql_lookup == 2

    # 3. 负缓存哨兵：不存在的模型缓存 None，后续命中负哨兵不再查库
    assert await cache.get("unpriced-m", loader=lambda: slow_loader("unpriced-m")) is None
    assert await cache.get("unpriced-m", loader=lambda: slow_loader("unpriced-m")) is None
    assert cache.stats.null_hit == 1
    assert cache.stats.mysql_lookup == 3

    # 4. 在途回源期间收到 invalidate_model_l1 -> 丢弃旧值写回，下次读取立即拿到最新值
    cache.invalidate_model_l1("gpt-x")
    gate.clear()
    entered.clear()
    stale_fact = PricingFact("gpt-x", 1, 1, 512)
    db["gpt-x"] = stale_fact
    inflight = asyncio.create_task(cache.get("gpt-x", loader=lambda: slow_loader("gpt-x")))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    # 模拟管理端 PUT 新定价并同步淘汰 L1
    fresh_fact = PricingFact("gpt-x", 999_000, 1_999_000, 8192)
    db["gpt-x"] = fresh_fact
    cache.invalidate_model_l1("gpt-x")
    gate.set()
    assert await inflight == stale_fact
    assert cache.stats.l1_put_skipped_by_invalidation == 1
    # L1 未被旧值污染，紧接着读取拿到 fresh_fact
    assert await cache.get("gpt-x", loader=lambda: slow_loader("gpt-x")) == fresh_fact
    await cache.aclose()


async def test_pricing_cache_db_error_raises_503_without_caching_none() -> None:
    cache = PricingCache(Settings(_env_file=None))

    class _BrokenSession:
        scalar = True  # 通过 hasattr(session, "scalar") 检查

    class _BrokenCtx:
        async def __aenter__(self) -> Any:
            raise OperationalError("SELECT 1", {}, Exception("mysql down"))

        async def __aexit__(self, *args: object) -> None:
            return None

    with pytest.raises(ServiceUnavailableError):
        await cache.get("gpt-x", session_factory=lambda: _BrokenCtx())  # type: ignore[arg-type]

    # 异常未被缓存为负哨兵：恢复后正常返回定价
    recovered = PricingFact("gpt-x", 100, 200, 1024)

    async def ok_loader() -> PricingFact:
        return recovered

    assert await cache.get("gpt-x", loader=ok_loader) == recovered


async def test_invalidation_listener_handles_pricing_payload_and_clears_on_reconnect() -> None:
    payload = build_pricing_invalidation_payload("deepseek-ai/DeepSeek-V3")
    assert parse_invalidation_message(payload) == Invalidation(
        kind="pricing",
        model_name="deepseek-ai/DeepSeek-V3",
    )
    for bad in (
        '{"type":"pricing"}',
        '{"type":"pricing","model_name":""}',
        '{"type":"pricing","model_name":123}',
        '{"type":"pricing","model_name":"bad model!"}',
        '{"type":"pricing","model_name":"../secret"}',
    ):
        assert parse_invalidation_message(bad) is None

    settings = Settings(_env_file=None)
    auth_cache = AuthCache(settings, None)
    pricing_cache = PricingCache(settings)

    async def load_a() -> PricingFact:
        return PricingFact("model-a", 10, 20, 512)

    async def load_b() -> PricingFact:
        return PricingFact("model-b", 30, 40, 512)

    await pricing_cache.get("model-a", loader=load_a)
    await pricing_cache.get("model-b", loader=load_b)

    class _Conn:
        retry: Any = None

    class _Pubsub:
        def __init__(self, events: list[Any]) -> None:
            self._events = list(events)
            self.connection = _Conn()

        async def subscribe(self, _ch: str) -> None:
            return None

        async def get_message(self, **_kw: Any) -> dict[str, Any] | None:
            if not self._events:
                await asyncio.sleep(0.01)
                return None
            ev = self._events.pop(0)
            if isinstance(ev, BaseException):
                raise ev
            if ev == "ack":
                return {"type": "subscribe", "data": 1}
            return {"type": "message", "data": ev}

        async def ping(self) -> None:
            return None

        async def aclose(self) -> None:
            return None

    class _StubRedis:
        def __init__(self) -> None:
            self.calls = 0

        def pubsub(self) -> _Pubsub:
            self.calls += 1
            if self.calls == 1:
                return _Pubsub(
                    [
                        "ack",
                        build_pricing_invalidation_payload("model-a"),
                        ConnectionError("drop"),
                    ]
                )
            return _Pubsub(["ack"])

    listener = InvalidationListener(
        _StubRedis(),
        auth_cache,
        pricing_cache=pricing_cache,
        initial_backoff=0.01,
        max_backoff=0.02,
    )
    # 先测试单条 handle_message 精确淘汰 model-a 但保留 model-b
    assert listener.handle_message(build_pricing_invalidation_payload("model-a")) is True
    assert pricing_cache.stats.l1_invalidations == 1
    assert await pricing_cache.get("model-b", loader=load_b) == PricingFact("model-b", 30, 40, 512)
    assert pricing_cache.stats.l1_hit == 1

    # 启动订阅并在断线重连后验证 clear_l1 被调用两次（首次连接 + 重连）
    listener.start()
    try:
        deadline = asyncio.get_running_loop().time() + 2.0
        while listener.connect_count < 2 and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        assert listener.connect_count >= 2
        assert pricing_cache.stats.l1_cleared >= 2
    finally:
        await listener.stop()


# =========================================================== 3. QuotaManager 三类结算与异常保护


def _reservation(
    *,
    max_freeze: int = 5_000,
    prompt_est: int = 20,
    est_tokens: int = 520,
    in_price: int = 1_000_000,
    out_price: int = 2_000_000,
    lease_is_noop: bool = False,
) -> Reservation:
    return Reservation(
        internal_request_id="req-uuid-1",
        request_id="trace-1",
        tenant_id=11,
        api_key_id=22,
        model="gpt-x",
        max_freeze=max_freeze,
        prompt_tokens_est=prompt_est,
        est_tokens=0 if lease_is_noop else est_tokens,
        tpm_limit=100_000,
        input_micros_per_1m=in_price,
        output_micros_per_1m=out_price,
        lease_is_noop=lease_is_noop,
        channel_id=3,
        is_stream=True,
    )


async def test_compute_settlement_amounts_covers_all_three_scenarios_truncation_and_noop() -> None:
    # 场景 1：首包前失败（ttft_ms is None and status != 200）-> 0 费用、none、全退 TPM
    res1 = _reservation(max_freeze=5_000, prompt_est=20, est_tokens=520)
    pre_fail = StreamResult(
        outcome=Outcome.UPSTREAM_ERROR,
        status=502,
        usage=None,
        usage_source=ResultUsageSource.NONE,
        output_text_len=0,
        ttft_ms=None,
        latency_ms=15,
    )
    assert await compute_settlement_amounts(res1, pre_fail) == (0, 0, 0, "none", 520)

    # 场景 1 + lease_is_noop=True -> tpm_refund 强制为 0
    res1_noop = _reservation(max_freeze=5_000, prompt_est=20, est_tokens=520, lease_is_noop=True)
    assert await compute_settlement_amounts(res1_noop, pre_fail) == (0, 0, 0, "none", 0)

    # 场景 2：上游返回 usage（含非流式 ttft_ms=None, status=200）且受 max_freeze 封顶
    res2 = _reservation(max_freeze=100, prompt_est=20, est_tokens=520)
    with_usage = StreamResult(
        outcome=Outcome.COMPLETED,
        status=200,
        usage=Usage(prompt_tokens=30, completion_tokens=40, total_tokens=70),
        usage_source=ResultUsageSource.UPSTREAM,
        output_text_len=10,
        ttft_ms=None,
        latency_ms=40,
        output_text="hello",
    )
    # raw_cost = 30 * 1 + 40 * 2 = 110 > max_freeze(100) -> 封顶为 100；tpm_refund = 520 - 70 = 450
    assert await compute_settlement_amounts(res2, with_usage) == (30, 40, 100, "upstream", 450)
    assert await compute_settlement_amounts(
        _reservation(max_freeze=100, lease_is_noop=True), with_usage
    ) == (30, 40, 100, "upstream", 0)

    # 场景 3：首包后断连 / 无 usage + 超过 OUTPUT_TEXT_RETAIN_LIMIT(1MiB) 截断字符补计 ceil(extra/3)
    retained_text = "a" * OUTPUT_TEXT_RETAIN_LIMIT
    extra_chars = 10  # ceil(10 / 3) == 4 个额外补计 Token
    res3 = _reservation(
        max_freeze=10_000_000,
        prompt_est=15,
        est_tokens=900_000,
        in_price=1_000_000,
        out_price=2_000_000,
    )
    truncated_stream = StreamResult(
        outcome=Outcome.CLIENT_DISCONNECTED,
        status=200,
        usage=None,
        usage_source=ResultUsageSource.NONE,
        output_text_len=OUTPUT_TEXT_RETAIN_LIMIT + extra_chars,
        ttft_ms=25,
        latency_ms=300,
        output_text=retained_text,
    )
    base_Result = StreamResult(
        outcome=Outcome.CLIENT_DISCONNECTED,
        status=200,
        usage=None,
        usage_source=ResultUsageSource.NONE,
        output_text_len=OUTPUT_TEXT_RETAIN_LIMIT,
        ttft_ms=25,
        latency_ms=300,
        output_text=retained_text,
    )
    p_base, c_base, _, src_base, _ = await compute_settlement_amounts(res3, base_Result)
    p_trunc, c_trunc, cost_trunc, src_trunc, refund_trunc = await compute_settlement_amounts(
        res3, truncated_stream
    )
    assert src_base == "estimated" and src_trunc == "estimated"
    assert p_base == 15 and p_trunc == 15
    assert c_trunc == c_base + 4  # ceil(10 / 3) == 4
    assert cost_trunc == 15 * 1 + c_trunc * 2
    assert refund_trunc == max(0, 900_000 - (15 + c_trunc))

    # 场景 3 + lease_is_noop=True -> tpm_refund == 0
    res3_noop = _reservation(
        max_freeze=10_000_000,
        prompt_est=15,
        est_tokens=900_000,
        lease_is_noop=True,
    )
    _, _, _, _, refund_noop = await compute_settlement_amounts(res3_noop, truncated_stream)
    assert refund_noop == 0


class _ScriptedQuotaRedis:
    """支持脚本化控制 prefreeze / settle 的内存假 Redis（验证异常与取消语义）。"""

    def __init__(self) -> None:
        self.scripts: dict[str, str] = {}
        self.prefreeze_exc: BaseException | None = None
        self.prefreeze_gate: asyncio.Event | None = None
        self.prefreeze_entered = asyncio.Event()
        self.settle_gate: asyncio.Event | None = None
        self.settle_entered = asyncio.Event()
        self.settle_calls: list[tuple[tuple[str, ...], tuple[Any, ...]]] = []
        self.prefreeze_result: list[int] = [1, 9000]

    async def script_load(self, script: str) -> str:
        sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
        self.scripts[sha] = script
        return sha

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        if sha not in self.scripts:
            raise NoScriptError("NOSCRIPT")
        script = self.scripts[sha]
        keys = tuple(str(k) for k in keys_and_args[:numkeys])
        args = tuple(keys_and_args[numkeys:])
        if "quota:reservation" in keys[1] if len(keys) > 1 else False:
            # quota_prefreeze.lua (KEYS[2] = quota:reservation:{id})
            self.prefreeze_entered.set()
            if self.prefreeze_gate is not None:
                await self.prefreeze_gate.wait()
            if self.prefreeze_exc is not None:
                raise self.prefreeze_exc
            return list(self.prefreeze_result)
        if "stream:billing_ledger" in script:
            self.settle_entered.set()
            if self.settle_gate is not None:
                await self.settle_gate.wait()
            self.settle_calls.append((keys, args))
            return [1, int(args[2])]
        return 1


def _noop_session_factory() -> Any:
    class _Ctx:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *args: object) -> None:
            return None

    return lambda: _Ctx()


async def test_quota_manager_redis_failure_is_strictly_fail_closed_503() -> None:
    fake_redis = _ScriptedQuotaRedis()
    fake_redis.prefreeze_exc = RedisError("connection reset by peer")
    qm = QuotaManager(fake_redis, _noop_session_factory(), Settings(_env_file=None))
    pricing = PricingFact("gpt-x", 100_000, 200_000, 1024)

    # 即使限流器走了 fail_open (Lease.noop)，QuotaManager 遇到 Redis 故障仍必须抛 503！
    with pytest.raises(ServiceUnavailableError) as exc_info:
        await qm.prefreeze(
            auth=AUTH_CTX,
            internal_request_id="req-fail-closed",
            request_id="trace-fc",
            model="gpt-x",
            pricing=pricing,
            prompt_tokens_est=10,
            effective_max_tokens=100,
            est_tokens=110,
            lease=Lease.noop(110),
        )
    assert exc_info.value.status_code == 503
    assert qm.stats.backend_errors == 1


async def test_cancelled_inflight_prefreeze_triggers_orphan_refund_without_double_tpm_refund() -> (
    None
):
    fake_redis = _ScriptedQuotaRedis()
    fake_redis.prefreeze_gate = asyncio.Event()
    qm = QuotaManager(fake_redis, _noop_session_factory(), Settings(_env_file=None))
    pricing = PricingFact("gpt-x", 100_000, 200_000, 1024)
    lease = Lease(
        None,
        member="req-orphan",
        conc_key="conc:tenant:11",
        tpm_key="rl:tpm:22",
        capacity=100_000,
        est_tokens=200,
        lease_ttl_ms=120_000,
        renew_interval_s=30.0,
    )

    task = asyncio.create_task(
        qm.prefreeze(
            auth=AUTH_CTX,
            internal_request_id="req-orphan",
            request_id="trace-orphan",
            model="gpt-x",
            pricing=pricing,
            prompt_tokens_est=20,
            effective_max_tokens=180,
            est_tokens=200,
            lease=lease,
        )
    )
    await asyncio.wait_for(fake_redis.prefreeze_entered.wait(), timeout=1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # 模拟外层 chat.py 在捕获 CancelledError 后先执行了 lease.release(200)
    await lease.release(200)
    assert lease.release_claimed is True

    # 放行底层 EVALSHA 返回成功 -> 后台回调触发 actual_cost=0 退款结算，且 tpm_refund=0 防双重回补
    fake_redis.prefreeze_gate.set()
    await qm.aclose()
    assert len(fake_redis.settle_calls) == 1
    _, settle_args = fake_redis.settle_calls[0]
    assert settle_args[0] == "req-orphan"
    assert settle_args[2] == 0  # actual_cost == 0
    assert settle_args[6] == 0  # tpm_refund == 0（避免与外层 lease.release 重复回补）


async def test_settle_for_result_survives_double_cancellation_via_shield() -> None:
    fake_redis = _ScriptedQuotaRedis()
    fake_redis.settle_gate = asyncio.Event()
    qm = QuotaManager(fake_redis, _noop_session_factory(), Settings(_env_file=None))
    res = _reservation(max_freeze=1000, prompt_est=10, est_tokens=110)
    stream_res = StreamResult(
        outcome=Outcome.COMPLETED,
        status=200,
        usage=Usage(10, 20, 30),
        usage_source=ResultUsageSource.UPSTREAM,
        output_text_len=5,
        ttft_ms=12,
        latency_ms=50,
    )

    caller1 = asyncio.create_task(qm.settle_for_result(res, stream_res))
    await asyncio.wait_for(fake_redis.settle_entered.wait(), timeout=1.0)
    # 第一次取消调用者
    caller1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller1

    # 同一 reservation 再次发起结算并立即遭遇第二次取消
    caller2 = asyncio.create_task(qm.settle_for_result(res, stream_res))
    await asyncio.sleep(0)
    caller2.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller2

    # 底层结算任务受 shield 保护仍在运行，放行后精确完成 1 次 Lua 结算
    fake_redis.settle_gate.set()
    await qm.aclose()
    assert len(fake_redis.settle_calls) == 1
    assert qm.stats.settle_applied == 1


# ========================================== 4. chat.py 顺序：404 优先于 503 未定价 & 402 回滚租约


async def test_chat_route_404_precedes_503_pricing_not_configured_and_402_releases_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cryptography.fernet import Fernet

    valid_fernet = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("FERNET_KEY", valid_fernet)
    from fluxgate.config import get_settings

    get_settings.cache_clear()
    cfg = get_settings()

    class _StubAuth(KeyAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, raw_key: str) -> AuthContext:
            return AUTH_CTX

    release_refunds: list[int] = []

    class _SpyLimiter(Limiter):
        def __init__(self) -> None:
            self._settings = cfg
            self._pending = set()

        async def acquire(self, ctx: AuthContext, request_id: str, est_tokens: int) -> Lease:
            lease = Lease(
                None,
                member=request_id,
                conc_key=f"conc:tenant:{ctx.tenant_id}",
                tpm_key=f"rl:tpm:{ctx.api_key_id}",
                capacity=ctx.tpm_limit,
                est_tokens=est_tokens,
                lease_ttl_ms=120_000,
                renew_interval_s=30.0,
            )
            orig_release = lease.release

            async def spy_release(refund_tokens: int = 0) -> None:
                if not lease.release_claimed:
                    release_refunds.append(refund_tokens)
                await orig_release(refund_tokens)

            lease.release = spy_release  # type: ignore[method-assign]
            return lease

    pricing_map: dict[str, PricingFact] = {}
    pricing_cache = PricingCache(cfg)

    async def fake_pricing_get(model_name: str, _sf: Any = None, **_kw: Any) -> PricingFact | None:
        return pricing_map.get(model_name)

    monkeypatch.setattr(pricing_cache, "get", fake_pricing_get)

    fake_redis = _ScriptedQuotaRedis()
    qm = QuotaManager(fake_redis, _noop_session_factory(), cfg)

    app = create_app()
    app.state.key_authenticator = _StubAuth()
    app.state.limiter = _SpyLimiter()
    app.state.pricing_cache = pricing_cache
    app.state.quota_manager = qm
    app.state.upstream_client = httpx.AsyncClient()
    app.state.mysql_sessionmaker = _noop_session_factory()
    headers = {"Authorization": "Bearer fg-validtoken123456"}

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            # 1) 无渠道且无定价 -> 404 model_not_found（绝不是 503 pricing_not_configured）
            async def no_channel(_s: Any, _m: str) -> ChannelSelection:
                raise NotFoundError("Model not found", code="model_not_found")

            monkeypatch.setattr(chat_module, "select_channel", no_channel)
            r_404 = await client.post(
                "/v1/chat/completions",
                json={"model": "ghost", "messages": [{"role": "user", "content": "hi"}]},
                headers=headers,
            )
            assert r_404.status_code == 404
            assert r_404.json()["error"]["code"] == "model_not_found"
            assert len(release_refunds) == 1 and release_refunds[0] > 1000

            # 2) 有渠道但未配定价 -> 503 pricing_not_configured，释放租约且不调用 prefreeze
            chan = UpstreamChannel(
                id=1,
                name="ch",
                provider_type="openai_compat",
                base_url="http://127.0.0.1:9999",
                api_key_enc=encrypt_secret("sk-secret", settings=cfg),
                timeout_ms=3000,
            )

            async def has_channel(_s: Any, _m: str) -> ChannelSelection:
                return ChannelSelection(channel=chan, upstream_model="up-m")

            monkeypatch.setattr(chat_module, "select_channel", has_channel)
            r_503 = await client.post(
                "/v1/chat/completions",
                json={"model": "unpriced", "messages": [{"role": "user", "content": "hi"}]},
                headers=headers,
            )
            assert r_503.status_code == 503
            assert r_503.json()["error"]["code"] == "pricing_not_configured"
            assert len(release_refunds) == 2
            assert not fake_redis.prefreeze_entered.is_set()

            # 3) 有渠道且已配定价，但余额不足 -> 402 insufficient_quota，同样释放租约
            pricing_map["priced"] = PricingFact("priced", 100_000, 200_000, 256)
            fake_redis.prefreeze_result = [0, 10]
            r_402 = await client.post(
                "/v1/chat/completions",
                json={"model": "priced", "messages": [{"role": "user", "content": "hi"}]},
                headers=headers,
            )
            assert r_402.status_code == 402
            err_402 = r_402.json()["error"]
            assert err_402["type"] == "insufficient_quota"
            assert err_402["code"] == "insufficient_quota"
            assert len(release_refunds) == 3
    finally:
        await app.state.upstream_client.aclose()


# ========================================================= 5. Analytics Schema 与路由聚合注册


def test_analytics_registered_and_schemas_validate() -> None:
    assert "analytics" in ADMIN_SUBMODULES

    now = datetime.now(UTC)
    item = LedgerOut(
        id=42,
        request_id="consume:abc-123",
        tenant_id=7,
        change_type=LedgerChangeType.CONSUME,
        amount_micros=150,
        balance_after_micros=999_850,
        created_at=now,
    )
    page = LedgerListOut(items=[item], next_cursor=42, has_more=True)
    dumped = page.model_dump(mode="json")
    assert dumped["items"][0]["change_type"] == "CONSUME"
    assert dumped["next_cursor"] == 42
    assert dumped["has_more"] is True

    bad_type: Any = "REFUND"
    with pytest.raises(ValidationError):
        LedgerOut(
            id=1,
            request_id="r",
            tenant_id=1,
            change_type=bad_type,
            amount_micros=10,
            balance_after_micros=10,
            created_at=now,
        )
    assert issubclass(QuotaExceededError, Exception)


# ==================================== 6. 冷启动扫描基于 inflight_zset 与 Stream 上界对齐


async def test_quota_manager_lazy_scans_use_inflight_zset_and_stream_last_generated_id() -> None:
    class _SpyLazyScanRedis:
        def __init__(self) -> None:
            self.scan_called = False
            self.xrange_calls: list[tuple[str, str, str, int]] = []

        async def scan_iter(self, **_kwargs: Any) -> Any:
            self.scan_called = True
            if False:  # pragma: no cover
                yield "never"

        async def zrange(self, key: str, start: int, end: int) -> list[str]:
            assert (key, start, end) == ("quota:inflight_zset", 0, -1)
            return ["req-t11-a", "req-t99-b", "req-t11-c", "req-t11-a"]

        async def hmget(self, key: str, *fields: str) -> list[str | None]:
            assert fields == ("tenant_id", "max_freeze")
            data: dict[str, list[str | None]] = {
                "quota:reservation:req-t11-a": ["11", "320"],
                "quota:reservation:req-t99-b": ["99", "999"],
                "quota:reservation:req-t11-c": ["11", "180"],
            }
            return data.get(key, [None, None])

        async def xinfo_stream(self, key: str) -> dict[str, Any]:
            assert key == "stream:billing_ledger"
            return {"last-generated-id": "1700000000099-0"}

        async def xrange(
            self,
            key: str,
            *,
            min: str = "-",
            max: str = "+",
            count: int = 500,
        ) -> list[tuple[str, dict[str, str]]]:
            self.xrange_calls.append((key, min, max, count))
            return [
                (
                    "1700000000001-0",
                    {
                        "request_id": "consume:valid-1",
                        "tenant_id": "11",
                        "amount_micros": "250",
                    },
                ),
                (
                    "1700000000002-0",
                    {
                        "request_id": "consume:valid-1",  # 重复投递去重
                        "tenant_id": "11",
                        "amount_micros": "999",
                    },
                ),
                (
                    "1700000000003-0",
                    {
                        "request_id": "bad-no-consume-prefix",  # 非 consume: 前缀忽略
                        "tenant_id": "11",
                        "amount_micros": "500",
                    },
                ),
                (
                    "1700000000004-0",
                    {
                        "request_id": "consume:zero-amt",  # 非正整数忽略
                        "tenant_id": "11",
                        "amount_micros": "0",
                    },
                ),
                (
                    "1700000000005-0",
                    {
                        "request_id": "consume:other-tenant",
                        "tenant_id": "99",
                        "amount_micros": "400",
                    },
                ),
                (
                    "1700000000099-0",
                    {
                        "request_id": "consume:valid-2",
                        "tenant_id": "11",
                        "amount_micros": "150",
                    },
                ),
            ]

    spy_redis = _SpyLazyScanRedis()
    qm = QuotaManager(spy_redis, _noop_session_factory(), Settings(_env_file=None))

    inflight_sum = await qm._scan_tenant_inflight_sum(11)
    assert inflight_sum == 320 + 180
    assert spy_redis.scan_called is False

    consumes = await qm._scan_tenant_stream_consumptions(11)
    assert consumes == {"consume:valid-1": 250, "consume:valid-2": 150}
    assert spy_redis.xrange_calls == [("stream:billing_ledger", "-", "1700000000099-0", 500)]
