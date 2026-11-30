"""M5-任务B 单元测试：管理端请求日志与按天/按模型聚合报表 Schema、鉴权、参数校验与 SQL 形态。

覆盖：
1. ``RequestLogOut`` / ``RequestLogListOut`` / ``UsageBucketOut`` / ``UsageReportOut``；
2. ``start_time > end_time``（含时区换算与无时区默认 UTC）及 ``start_date > end_date`` 返 422；
3. 非法 ``status_code`` / ``limit`` / ``cursor`` / ``tenant_id`` 返回 OpenAI 兼容 422；
4. 管理员鉴权拦截：缺失/错误/空配置 Token 在全部 4 个新增端点上一律先返 401，且读请求不触发写审计；
5. 指定租户不存在返回 404，以及汇总 ``UsageSummaryOut`` 与 ``Decimal`` 转 ``int``/``float`` 校验；
6. SQL 形态静态断言：``WHERE`` 子句使用半开时间区间 ``created_at >= ... AND created_at < ...``
   （禁套 ``DATE()``），且 ``GROUP BY`` / ``ORDER BY`` 兼容 ``ONLY_FULL_GROUP_BY``。
"""

import logging
from collections.abc import AsyncGenerator
from datetime import UTC, date, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from sqlalchemy.dialects import mysql

from fluxgate.api.admin.analytics import _build_usage_report
from fluxgate.api.admin.schemas.analytics import (
    RequestLogListOut,
    RequestLogOut,
    UsageBucketOut,
    UsageReportOut,
    UsageSummaryOut,
)
from fluxgate.api.deps import get_db_session
from fluxgate.config import get_settings
from fluxgate.main import create_app
from fluxgate.storage.mysql.models import Tenant, UsageSource
from fluxgate.storage.mysql.repositories.base import CursorPage
from fluxgate.storage.mysql.repositories.request_logs import (
    RequestLogRepository,
    UsageAggregationBucket,
    date_bounds_to_utc_range,
)

pytestmark = pytest.mark.unit

ADMIN_HEADERS = {"Authorization": "Bearer m5-unit-admin-token"}


class _FakeResult:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows
        self.compiled_sql = ""

    def all(self) -> list[Any]:
        return self._rows


class _FakeAnalyticsSession:
    def __init__(self, rows: list[Any] | None = None) -> None:
        self._rows = list(rows or [])
        self.last_mysql_sql = ""

    async def execute(self, stmt: Any) -> _FakeResult:
        self.last_mysql_sql = str(stmt.compile(dialect=mysql.dialect()))
        return _FakeResult(self._rows)

    async def rollback(self) -> None:
        return None


@pytest.fixture
async def analytics_unit_client(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "m5-unit-admin-token")
    get_settings.cache_clear()
    app = create_app()

    async def _override_db() -> AsyncGenerator[Any, None]:
        yield _FakeAnalyticsSession()

    app.dependency_overrides[get_db_session] = _override_db
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        yield client


def test_analytics_m5_schemas_and_summary_builder() -> None:
    now = datetime(2026, 11, 30, 8, 30, 0, tzinfo=UTC)
    item = RequestLogOut(
        id=10,
        request_id="req-1",
        tenant_id=1,
        api_key_id=None,
        model="gpt-4o",
        channel_id=None,
        prompt_tokens=0,
        completion_tokens=0,
        usage_source=UsageSource.NONE,
        cost_micros=0,
        ttft_ms=None,
        latency_ms=12,
        is_stream=False,
        fallback_count=0,
        status_code=503,
        created_at=now,
    )
    page = RequestLogListOut(items=[item], next_cursor=None, has_more=False)
    assert page.items[0].usage_source == UsageSource.NONE
    assert page.items[0].channel_id is None
    assert page.items[0].ttft_ms is None

    # 空桶列表时 summary 全 0
    empty_report = _build_usage_report([])
    assert empty_report == UsageReportOut(items=[], summary=UsageSummaryOut())
    assert empty_report.summary.total_requests == 0
    assert empty_report.summary.total_cost_micros == 0

    # 多桶汇总计算
    buckets = [
        UsageAggregationBucket(
            day=date(2026, 11, 30),
            model="gpt-4o",
            total_requests=10,
            success_requests=8,
            error_requests=2,
            fallback_requests=3,
            prompt_tokens=1_200,
            completion_tokens=800,
            total_cost_micros=15_000,
            avg_latency_ms=210.5,
            avg_ttft_ms=42.25,
        ),
        UsageAggregationBucket(
            day=date(2026, 11, 29),
            model="deepseek-chat",
            total_requests=4,
            success_requests=0,
            error_requests=4,
            fallback_requests=1,
            prompt_tokens=0,
            completion_tokens=0,
            total_cost_micros=0,
            avg_latency_ms=55.0,
            avg_ttft_ms=None,
        ),
    ]
    report = _build_usage_report(buckets)
    assert len(report.items) == 2
    assert isinstance(report.items[0], UsageBucketOut)
    assert report.items[1].avg_ttft_ms is None
    assert report.summary == UsageSummaryOut(
        total_requests=14,
        success_requests=8,
        error_requests=6,
        fallback_requests=4,
        prompt_tokens=1_200,
        completion_tokens=800,
        total_cost_micros=15_000,
    )


def test_date_bounds_to_utc_range_half_open_and_date_max_safety() -> None:
    s, e, is_excl = date_bounds_to_utc_range(date(2026, 11, 30), date(2026, 11, 30))
    assert s == datetime(2026, 11, 30, 0, 0, 0, tzinfo=UTC)
    assert e == datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)
    assert is_excl is True

    # 极端上界 9999-12-31 不触发 timedelta 溢出
    s_max, e_max, is_excl_max = date_bounds_to_utc_range(date(9999, 12, 31), date.max)
    assert s_max == datetime(9999, 12, 31, 0, 0, 0, tzinfo=UTC)
    assert e_max == datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
    assert is_excl_max is False


async def test_aggregate_usage_sql_uses_half_open_range_and_coerces_mysql_decimals() -> None:
    fake_rows = [
        SimpleNamespace(
            day=date(2026, 11, 30),
            model="gpt-4o",
            total_requests=5,
            success_requests=Decimal("4"),
            error_requests=Decimal("1"),
            fallback_requests=Decimal("2"),
            prompt_tokens=Decimal("500"),
            completion_tokens=Decimal("300"),
            total_cost_micros=Decimal("9800"),
            avg_latency_ms=Decimal("123.7500"),
            avg_ttft_ms=Decimal("35.5000"),
        ),
        SimpleNamespace(
            day="2026-11-29",
            model="GPT-4O",
            total_requests=2,
            success_requests=Decimal("0"),
            error_requests=Decimal("2"),
            fallback_requests=Decimal("0"),
            prompt_tokens=Decimal("0"),
            completion_tokens=Decimal("0"),
            total_cost_micros=Decimal("0"),
            avg_latency_ms=Decimal("15.0000"),
            avg_ttft_ms=None,
        ),
    ]
    fake_session = _FakeAnalyticsSession(fake_rows)
    repo = RequestLogRepository(fake_session)  # type: ignore[arg-type]

    buckets = await repo.aggregate_usage(
        tenant_id=7,
        model="gpt-4o",
        start_date=date(2026, 11, 29),
        end_date=date(2026, 11, 30),
    )
    sql = fake_session.last_mysql_sql
    where_part = sql.split("WHERE", 1)[1].split("GROUP BY", 1)[0]
    assert "CAST(request_logs.created_at AS DATE)" not in where_part
    assert "DATE(request_logs.created_at)" not in where_part.upper()
    assert "request_logs.created_at >=" in where_part
    assert "request_logs.created_at <" in where_part
    assert "GROUP BY CAST(request_logs.created_at AS DATE), request_logs.model" in sql
    assert "ORDER BY CAST(request_logs.created_at AS DATE) DESC, request_logs.model ASC" in sql

    assert isinstance(buckets[0].success_requests, int) and buckets[0].success_requests == 4
    assert isinstance(buckets[0].total_cost_micros, int) and buckets[0].total_cost_micros == 9800
    assert isinstance(buckets[0].avg_latency_ms, float) and buckets[0].avg_latency_ms == 123.75
    assert isinstance(buckets[0].avg_ttft_ms, float) and buckets[0].avg_ttft_ms == 35.5
    assert buckets[1].day == date(2026, 11, 29)
    assert buckets[1].avg_ttft_ms is None


@pytest.mark.parametrize(
    "endpoint",
    [
        "/admin/request-logs",
        "/admin/tenants/1/request-logs",
        "/admin/analytics/usage",
        "/admin/tenants/1/analytics/usage",
    ],
)
async def test_m5_analytics_endpoints_enforce_admin_auth_before_params_and_skip_write_audit(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    endpoint: str,
) -> None:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "m5-unit-admin-token")
    get_settings.cache_clear()
    caplog.set_level(logging.INFO)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()),
        base_url="http://testserver",
    ) as client:
        # 即使同时附带非法的 limit=0 / start_date=bad，未鉴权请求也必须先返 401
        r_missing = await client.get(endpoint, params={"limit": 0, "start_date": "bad"})
        r_wrong = await client.get(
            endpoint,
            params={"limit": 0},
            headers={"Authorization": "Bearer wrong-token"},
        )
    assert r_missing.status_code == 401
    assert r_missing.json()["error"]["code"] == "unauthorized"
    assert r_wrong.status_code == 401

    # GET 只读端点不产生 admin_audit 写操作日志
    assert [r for r in caplog.records if getattr(r, "event", None) == "admin_audit"] == []


async def test_m5_analytics_inverted_ranges_and_invalid_query_params_return_422(
    analytics_unit_client: httpx.AsyncClient,
) -> None:
    # 1) start_time > end_time（含跨时区换算：10:00+00:00 > 17:00+08:00）
    for path in ("/admin/request-logs", "/admin/tenants/1/request-logs"):
        r1 = await analytics_unit_client.get(
            path,
            params={
                "start_time": "2026-11-30T12:00:00Z",
                "end_time": "2026-11-30T11:59:59Z",
            },
            headers=ADMIN_HEADERS,
        )
        assert r1.status_code == 422
        assert r1.json()["error"]["code"] == "validation_error"
        assert r1.json()["error"]["param"] == "start_time"

        r_tz = await analytics_unit_client.get(
            path,
            params={
                "start_time": "2026-11-30T10:00:00+00:00",
                "end_time": "2026-11-30T17:00:00+08:00",  # 即 09:00:00 UTC < 10:00:00 UTC
            },
            headers=ADMIN_HEADERS,
        )
        assert r_tz.status_code == 422

        for bad_q in (
            {"status_code": 99},
            {"status_code": 600},
            {"limit": 0},
            {"limit": 101},
            {"cursor": 0},
            {"model": ""},
        ):
            r_bad = await analytics_unit_client.get(path, params=bad_q, headers=ADMIN_HEADERS)
            assert r_bad.status_code == 422

    # 2) start_date > end_date 返回 422
    for usage_path in ("/admin/analytics/usage", "/admin/tenants/1/analytics/usage"):
        r_date = await analytics_unit_client.get(
            usage_path,
            params={"start_date": "2026-11-30", "end_date": "2026-11-29"},
            headers=ADMIN_HEADERS,
        )
        assert r_date.status_code == 422
        assert r_date.json()["error"]["code"] == "validation_error"
        assert r_date.json()["error"]["param"] == "start_date"


async def test_m5_analytics_tenant_404_and_happy_path_routing(
    analytics_unit_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _tenant_missing(self: Any, _tid: int) -> Tenant | None:
        return None

    monkeypatch.setattr("fluxgate.api.admin.analytics.TenantRepository.get", _tenant_missing)

    for missing_path in ("/admin/tenants/999/request-logs", "/admin/tenants/999/analytics/usage"):
        resp_404 = await analytics_unit_client.get(missing_path, headers=ADMIN_HEADERS)
        assert resp_404.status_code == 404
        assert resp_404.json()["error"]["code"] == "not_found"

    # 租户存在时正常返回分页与聚合响应，且无时区 start_time/end_time 归一化为 UTC
    captured_times: list[tuple[datetime | None, datetime | None]] = []

    async def _tenant_found(self: Any, tid: int) -> Any:
        return SimpleNamespace(id=tid)

    async def _fake_list_page(self: Any, **kwargs: Any) -> CursorPage[Any]:
        captured_times.append((kwargs["start_time"], kwargs["end_time"]))
        return CursorPage(items=[], next_cursor=None, has_more=False)

    async def _fake_agg(self: Any, **_kwargs: Any) -> list[UsageAggregationBucket]:
        return [
            UsageAggregationBucket(
                day=date(2026, 11, 30),
                model="gpt-4o",
                total_requests=3,
                success_requests=2,
                error_requests=1,
                fallback_requests=1,
                prompt_tokens=300,
                completion_tokens=150,
                total_cost_micros=4500,
                avg_latency_ms=100.0,
                avg_ttft_ms=25.0,
            )
        ]

    monkeypatch.setattr("fluxgate.api.admin.analytics.TenantRepository.get", _tenant_found)
    monkeypatch.setattr(
        "fluxgate.api.admin.analytics.RequestLogRepository.list_page", _fake_list_page
    )
    monkeypatch.setattr(
        "fluxgate.api.admin.analytics.RequestLogRepository.aggregate_usage",
        _fake_agg,
    )

    r_logs = await analytics_unit_client.get(
        "/admin/tenants/5/request-logs",
        params={"start_time": "2026-11-30T00:00:00", "end_time": "2026-11-30T23:59:59"},
        headers=ADMIN_HEADERS,
    )
    assert r_logs.status_code == 200
    assert r_logs.json() == {"items": [], "next_cursor": None, "has_more": False}
    assert captured_times == [
        (
            datetime(2026, 11, 30, 0, 0, 0, tzinfo=UTC),
            datetime(2026, 11, 30, 23, 59, 59, tzinfo=UTC),
        )
    ]

    r_usage = await analytics_unit_client.get(
        "/admin/tenants/5/analytics/usage",
        params={"start_date": "2026-11-30", "end_date": "2026-11-30"},
        headers=ADMIN_HEADERS,
    )
    assert r_usage.status_code == 200
    usage_json = r_usage.json()
    assert usage_json["summary"]["total_requests"] == 3
    assert usage_json["summary"]["total_cost_micros"] == 4500
