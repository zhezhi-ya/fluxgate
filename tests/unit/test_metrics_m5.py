"""M5 任务 A Prometheus ``/metrics`` 可观测指标与低基数防护单元测试（不触碰真实 MySQL / Redis）。

覆盖：
1. ``GET /metrics`` 公开免鉴权、Prometheus 标准文本格式解析与核心指标家族注册检查；
2. 404 随机扫描路径统一归并 ``route="unmatched"``、动态参数路由提取静态模板
   ``/admin/tenants/{tenant_id}``、413 超大请求体按路由分类、异常 Method 规整为 ``OTHER``，
   绝不将 ``request_id`` / ``tenant_id`` / ``api_key_id`` / 原始随机 URL 写入任何 Label；
3. Redis 未初始化 / 连接异常 / 抓取超时 ``> 1.0s`` 时 ``GET /metrics`` 均快速返回 200 且
   ``fluxgate_redis_scrape_up == 0``；
4. ``metrics:reconciler`` 跨进程对账 Hash、Stream ``XLEN`` 积压、``XPENDING``（含 ``NOGROUP`` 容错）
   及 ``cb:channel:*`` 熔断状态扫描与过期归零测试；
5. ``Limiter`` 四维拒绝埋点与 ``QuotaManager`` / ``chat.py`` 配额/未定价拒绝埋点校验。
"""

import asyncio
from typing import Any

import httpx
import pytest
from prometheus_client import CONTENT_TYPE_LATEST
from prometheus_client.parser import text_string_to_metric_families
from pydantic import SecretStr
from redis.exceptions import RedisError, ResponseError

from fluxgate.api.v1 import chat as chat_module
from fluxgate.config import Settings
from fluxgate.core.auth.key_authenticator import AuthContext, KeyAuthenticator
from fluxgate.core.billing.pricing import PricingCache, PricingFact
from fluxgate.core.billing.quota_manager import QuotaManager
from fluxgate.core.crypto import encrypt_secret
from fluxgate.core.ratelimit.limiter import Limiter, RateLimitExceededError
from fluxgate.core.router.channel_selector import ChannelSelection
from fluxgate.errors import QuotaExceededError
from fluxgate.main import create_app
from fluxgate.storage.mysql.models import UpstreamChannel

pytestmark = pytest.mark.unit


def _parse_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """将 Prometheus 文本格式解析为 ``{sample_name: [(labels_dict, value), ...]}``。"""
    parsed: dict[str, list[tuple[dict[str, str], float]]] = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            parsed.setdefault(sample.name, []).append((dict(sample.labels), float(sample.value)))
    return parsed


def _sample_value(
    parsed: dict[str, list[tuple[dict[str, str], float]]],
    sample_name: str,
    labels: dict[str, str] | None = None,
) -> float:
    expected = labels or {}
    for sample_labels, val in parsed.get(sample_name, []):
        if sample_labels == expected:
            return val
    return 0.0


async def test_metrics_endpoint_text_format_and_anti_high_cardinality_labels() -> None:
    app = create_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        before_resp = await client.get("/metrics")
        assert before_resp.status_code == 200
        assert before_resp.headers["content-type"] == CONTENT_TYPE_LATEST
        before = _parse_metrics(before_resp.text)

        # 1) 正常探针请求 -> 命中静态模板 /healthz
        r_ok = await client.get("/healthz", headers={"X-Request-ID": "trace-secret-id-999"})
        assert r_ok.status_code == 200

        # 2) 攻击者随机扫描 30 个不存在路径 -> 全部归并至 route="unmatched"，绝不污染标签
        for idx in range(30):
            r_scan = await client.get(f"/wp-admin/evil-scanner-{idx}/config.env")
            assert r_scan.status_code == 404

        # 3) 带参数的管理端路由（未授权 401）-> 归并至 /admin/tenants/{tenant_id}，不含 987654321
        r_admin = await client.get("/admin/tenants/987654321")
        assert r_admin.status_code == 401

        # 4) 413 请求体超限（匹配路由 vs 随机路径）与非标准 HTTP Method
        r_413_v1 = await client.post(
            "/v1/chat/completions",
            content=b"x",
            headers={"Content-Length": str(9 * 1024 * 1024)},
        )
        assert r_413_v1.status_code == 413

        r_413_unmatched = await client.post(
            "/random-upload-attack-777",
            content=b"x",
            headers={"Content-Length": str(2 * 1024 * 1024)},
        )
        assert r_413_unmatched.status_code == 413

        r_weird_method = await client.request("PROPFIND", "/random-webdav-path")
        assert r_weird_method.status_code in (404, 405)

        after_resp = await client.get("/metrics")
        assert after_resp.status_code == 200
        raw_text = after_resp.text
        after = _parse_metrics(raw_text)

    # 低基数断言：随机路径、租户 ID、链路 X-Request-ID 均不得出现在 /metrics 文本中
    for forbidden in (
        "evil-scanner",
        "wp-admin",
        "987654321",
        "trace-secret-id-999",
        "random-upload-attack",
        "random-webdav-path",
        "PROPFIND",
    ):
        assert forbidden not in raw_text

    assert (
        _sample_value(
            after,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "/healthz", "status": "200"},
        )
        - _sample_value(
            before,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "/healthz", "status": "200"},
        )
        == 1.0
    )
    assert (
        _sample_value(
            after,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "unmatched", "status": "404"},
        )
        - _sample_value(
            before,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "unmatched", "status": "404"},
        )
        == 30.0
    )
    assert (
        _sample_value(
            after,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "/admin/tenants/{tenant_id}", "status": "401"},
        )
        - _sample_value(
            before,
            "fluxgate_http_requests_total",
            {"method": "GET", "route": "/admin/tenants/{tenant_id}", "status": "401"},
        )
        == 1.0
    )
    assert (
        _sample_value(
            after,
            "fluxgate_http_requests_total",
            {"method": "POST", "route": "/v1/chat/completions", "status": "413"},
        )
        - _sample_value(
            before,
            "fluxgate_http_requests_total",
            {"method": "POST", "route": "/v1/chat/completions", "status": "413"},
        )
        == 1.0
    )
    assert (
        _sample_value(
            after,
            "fluxgate_http_requests_total",
            {"method": "POST", "route": "unmatched", "status": "413"},
        )
        - _sample_value(
            before,
            "fluxgate_http_requests_total",
            {"method": "POST", "route": "unmatched", "status": "413"},
        )
        == 1.0
    )
    assert (
        _sample_value(
            after,
            "fluxgate_http_request_duration_seconds_count",
            {"method": "OTHER", "route": "unmatched"},
        )
        - _sample_value(
            before,
            "fluxgate_http_request_duration_seconds_count",
            {"method": "OTHER", "route": "unmatched"},
        )
        == 1.0
    )
    # 未挂载 Redis 时 /metrics 仍返回 200 且 fluxgate_redis_scrape_up == 0
    assert _sample_value(after, "fluxgate_redis_scrape_up") == 0.0


async def test_metrics_redis_scrape_reconciler_streams_cb_states_and_down_degradation() -> None:
    class _FakeMetricsRedis:
        def __init__(self) -> None:
            self.fail_exc: BaseException | None = None
            self.hang_s: float = 0.0
            self.xlens = {
                "stream:billing_ledger": 15,
                "stream:request_logs": 240,
                "stream:billing_dlq": 2,
            }
            self.reconciler_hash = {
                "reclaimed_total": "19",
                "drift_detected_total": "4",
                "drift_repaired_total": "3",
                "last_max_abs_drift_micros": "850",
                "last_run_timestamp_ms": "1764485581000",
            }
            self.cb_states: dict[str, str] = {
                "cb:channel:10": "open",
                "cb:channel:20": "half_open",
                "cb:channel:evil-label": "open",  # 非数字后缀必须被过滤，防高基数污染
            }

        async def xlen(self, key: str) -> int:
            if self.hang_s > 0:
                await asyncio.sleep(self.hang_s)
            if self.fail_exc is not None:
                raise self.fail_exc
            return self.xlens.get(key, 0)

        async def xpending(self, key: str, group: str) -> dict[str, Any]:
            if (key, group) == ("stream:billing_ledger", "fluxgate_billing"):
                return {"pending": 7, "min": "1-0", "max": "7-0", "consumers": []}
            # 模拟日志 Worker 尚未创建消费者组 -> NOGROUP 不得影响 scrape_up
            raise ResponseError(f"NOGROUP No such key '{key}' or consumer group '{group}'")

        async def hgetall(self, key: str) -> dict[str, str]:
            assert key == "metrics:reconciler"
            return dict(self.reconciler_hash)

        async def scan_iter(self, *, match: str = "*", count: int = 200) -> Any:
            _ = (match, count)
            for k in list(self.cb_states):
                yield k

        async def hget(self, key: str, field: str) -> str | None:
            assert field == "state"
            return self.cb_states.get(key)

    fake_redis = _FakeMetricsRedis()
    app = create_app()
    app.state.redis = fake_redis

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        # 1) 正常抓取 Redis 实时指标
        resp_up = await client.get("/metrics")
        assert resp_up.status_code == 200
        assert "evil-label" not in resp_up.text
        m_up = _parse_metrics(resp_up.text)

        assert _sample_value(m_up, "fluxgate_redis_scrape_up") == 1.0
        assert (
            _sample_value(m_up, "fluxgate_stream_backlog_entries", {"stream": "billing_ledger"})
            == 15.0
        )
        assert (
            _sample_value(m_up, "fluxgate_stream_backlog_entries", {"stream": "request_logs"})
            == 240.0
        )
        assert (
            _sample_value(m_up, "fluxgate_stream_backlog_entries", {"stream": "billing_dlq"}) == 2.0
        )
        assert (
            _sample_value(
                m_up,
                "fluxgate_stream_pending_entries",
                {"stream": "billing_ledger", "group": "fluxgate_billing"},
            )
            == 7.0
        )
        assert (
            _sample_value(
                m_up,
                "fluxgate_stream_pending_entries",
                {"stream": "request_logs", "group": "fluxgate_request_logs"},
            )
            == 0.0
        )
        assert _sample_value(m_up, "fluxgate_reconciler_reclaimed_total") == 19.0
        assert _sample_value(m_up, "fluxgate_reconciler_drift_detected_total") == 4.0
        assert _sample_value(m_up, "fluxgate_reconciler_drift_repaired_total") == 3.0
        assert _sample_value(m_up, "fluxgate_reconciler_last_max_drift_micros") == 850.0
        assert _sample_value(m_up, "fluxgate_circuit_breaker_state", {"channel_id": "10"}) == 2.0
        assert _sample_value(m_up, "fluxgate_circuit_breaker_state", {"channel_id": "20"}) == 1.0

        # 2) cb:channel:10 过期消失后，再次抓取应自动归零为 0 (closed)
        del fake_redis.cb_states["cb:channel:10"]
        m_healed = _parse_metrics((await client.get("/metrics")).text)
        assert (
            _sample_value(m_healed, "fluxgate_circuit_breaker_state", {"channel_id": "10"}) == 0.0
        )

        # 3) Redis 抛出连接异常 -> /metrics 仍返回 200 且 fluxgate_redis_scrape_up == 0
        fake_redis.fail_exc = RedisError("redis down")
        resp_err = await client.get("/metrics")
        assert resp_err.status_code == 200
        m_err = _parse_metrics(resp_err.text)
        assert _sample_value(m_err, "fluxgate_redis_scrape_up") == 0.0

        # 4) Redis 挂起超过 1.0s 超时 -> 1.0s 截止不阻塞，返回 200 且 fluxgate_redis_scrape_up == 0
        fake_redis.fail_exc = None
        fake_redis.hang_s = 5.0
        resp_timeout = await client.get("/metrics")
        assert resp_timeout.status_code == 200
        assert _sample_value(_parse_metrics(resp_timeout.text), "fluxgate_redis_scrape_up") == 0.0


async def test_ratelimit_and_quota_rejection_counters_increment_accurately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fluxgate.core.observability.metrics import render_prometheus_metrics

    auth_ctx = AuthContext(
        tenant_id=5, api_key_id=8, rpm_limit=10, tpm_limit=1000, concurrency_limit=2
    )
    code_holder = {"code": 1}

    class _StubRedis:
        async def script_load(self, _s: str) -> str:
            return "b" * 40

        async def evalsha(self, _sha: str, numkeys: int, *args: Any) -> Any:
            if numkeys == 3 and len(args) == 12:
                # quota_prefreeze.lua (3 keys + 9 argv)
                return [0, 5]
            return [code_holder["code"], 1000]

    stub_redis = _StubRedis()
    cfg = Settings(
        _env_file=None,
        fernet_key=SecretStr("MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="),
    )
    limiter = Limiter(stub_redis, cfg)

    before = _parse_metrics(render_prometheus_metrics()[0].decode())

    for reject_code, dim in [
        (1, "requests"),
        (2, "tokens"),
        (3, "concurrency"),
        (4, "request_too_large"),
    ]:
        code_holder["code"] = reject_code
        with pytest.raises(RateLimitExceededError):
            await limiter.acquire(auth_ctx, f"req-{reject_code}", 100)
        now_parsed = _parse_metrics(render_prometheus_metrics()[0].decode())
        assert (
            _sample_value(now_parsed, "fluxgate_ratelimit_rejected_total", {"dimension": dim})
            - _sample_value(before, "fluxgate_ratelimit_rejected_total", {"dimension": dim})
            == 1.0
        )

    # 验证 QuotaManager insufficient_quota 与 chat.py pricing_not_configured
    class _DummySessionCtx:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_: object) -> None:
            return None

    dummy_sf: Any = lambda: _DummySessionCtx()  # noqa: E731
    qm = QuotaManager(stub_redis, dummy_sf, cfg)
    code_holder["code"] = 0
    ok_lease = await limiter.acquire(auth_ctx, "req-ok", 50)
    with pytest.raises(QuotaExceededError):
        await qm.prefreeze(
            auth=auth_ctx,
            internal_request_id="req-q-402",
            request_id="tr-1",
            model="gpt-x",
            pricing=PricingFact("gpt-x", 100_000, 200_000, 128),
            prompt_tokens_est=10,
            effective_max_tokens=40,
            est_tokens=50,
            lease=ok_lease,
        )

    class _StubAuth(KeyAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, _raw_key: str) -> AuthContext:
            return auth_ctx

    chan = UpstreamChannel(
        id=1,
        name="c1",
        provider_type="openai_compat",
        base_url="http://127.0.0.1:9",
        api_key_enc=encrypt_secret("sk-secret-1234", settings=cfg),
        timeout_ms=1000,
    )

    async def fake_select(_s: Any, _m: str) -> ChannelSelection:
        return ChannelSelection(channel=chan, upstream_model="up")

    pricing_cache = PricingCache(cfg)

    async def no_pricing(_m: str, _sf: Any = None, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(chat_module, "select_channel", fake_select)
    monkeypatch.setattr(pricing_cache, "get", no_pricing)

    app = create_app()
    app.state.key_authenticator = _StubAuth()
    app.state.limiter = limiter
    app.state.pricing_cache = pricing_cache
    app.state.quota_manager = qm
    app.state.mysql_sessionmaker = dummy_sf
    app.state.upstream_client = httpx.AsyncClient()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            r_unpriced = await client.post(
                "/v1/chat/completions",
                json={"model": "unpriced-m", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": "Bearer fg-valid1234567890"},
            )
            assert r_unpriced.status_code == 503
            assert r_unpriced.json()["error"]["code"] == "pricing_not_configured"
    finally:
        await app.state.upstream_client.aclose()

    after = _parse_metrics(render_prometheus_metrics()[0].decode())
    assert (
        _sample_value(after, "fluxgate_quota_rejected_total", {"reason": "insufficient_quota"})
        - _sample_value(before, "fluxgate_quota_rejected_total", {"reason": "insufficient_quota"})
        == 1.0
    )
    assert (
        _sample_value(after, "fluxgate_quota_rejected_total", {"reason": "pricing_not_configured"})
        - _sample_value(
            before, "fluxgate_quota_rejected_total", {"reason": "pricing_not_configured"}
        )
        == 1.0
    )
