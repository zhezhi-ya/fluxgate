"""M5-任务B 集成测试：管理端请求日志游标分页、跨 UTC 日边界/二进制大小写聚合与 EXPLAIN 索引验收。

覆盖验收门禁：
1. 多租户、跨 UTC 自然日微秒边界（``23:59:59.999999`` vs 次日 ``00:00:00``）与大小写敏感模型
   （``gpt-4o`` vs ``GPT-4O``）下的请求日志多页游标遍历与多维过滤；
2. ``/admin/analytics/usage`` 与租户级报表按天/按模型聚合准确性（含 ``ONLY_FULL_GROUP_BY``、
   ``Decimal`` 转换、全桶 ``ttft_ms=NULL`` 时 ``avg_ttft_ms=None``、大小写独立分桶及汇总）；
3. MySQL 8.0 ``EXPLAIN`` 验证 ``(tenant_id, created_at)`` 半开区间命中 ``idx_tenant_created``。
"""

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime
from typing import Any

import httpx
import pytest
import sqlalchemy as sa

from fluxgate.config import Settings, get_settings
from fluxgate.main import create_app
from fluxgate.storage.mysql.models import RequestLog
from fluxgate.storage.mysql.repositories.request_logs import (
    RequestLogInsertRow,
    RequestLogRepository,
    date_bounds_to_utc_range,
)
from fluxgate.storage.mysql.repositories.tenants import TenantRepository
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker

pytestmark = pytest.mark.integration

ADMIN_TOKEN = "m5-analytics-itest-token"
ADMIN_AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}


@pytest.fixture
async def analytics_itest_env(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[httpx.AsyncClient, Any]]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", ADMIN_TOKEN)
    get_settings.cache_clear()
    settings = get_settings()
    engine = create_mysql_engine(settings)
    session_factory = create_sessionmaker(engine)
    app = create_app()
    app.state.mysql_sessionmaker = session_factory

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            yield client, session_factory
    finally:
        await close_mysql(engine)


def _row(
    *,
    request_id: str,
    tenant_id: int,
    model: str,
    created_at: datetime,
    prompt_tokens: int = 100,
    completion_tokens: int = 50,
    usage_source: str = "upstream",
    cost_micros: int = 1000,
    ttft_ms: int | None = 40,
    latency_ms: int = 200,
    is_stream: bool = True,
    fallback_count: int = 0,
    status_code: int = 200,
    api_key_id: int | None = 1,
    channel_id: int | None = 1,
) -> RequestLogInsertRow:
    return RequestLogInsertRow(
        request_id=request_id,
        tenant_id=tenant_id,
        api_key_id=api_key_id,
        model=model,
        channel_id=channel_id,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        usage_source=usage_source,
        cost_micros=cost_micros,
        ttft_ms=ttft_ms,
        latency_ms=latency_ms,
        is_stream=is_stream,
        fallback_count=fallback_count,
        status_code=status_code,
        created_at=created_at,
    )


async def test_request_logs_cursor_pagination_and_usage_analytics_utc_and_binary_collation(
    analytics_itest_env: tuple[httpx.AsyncClient, Any],
) -> None:
    client, session_factory = analytics_itest_env

    async with session_factory() as session:
        t1 = (await TenantRepository(session).create(name="m5-ana-t1")).id
        t2 = (await TenantRepository(session).create(name="m5-ana-t2")).id
        await session.commit()

    # 精心构造跨 UTC 自然日微秒边界与二进制大小写敏感模型名（gpt-4o vs GPT-4O）数据集
    seed_rows: list[RequestLogInsertRow] = [
        # --- 2026-11-29 23:59:59.999999 UTC（必须归入 2026-11-29 桶！）---
        _row(
            request_id="t1-d1-gpt4o-ok",
            tenant_id=t1,
            model="gpt-4o",
            created_at=datetime(2026, 11, 29, 23, 59, 59, 999999, tzinfo=UTC),
            prompt_tokens=100,
            completion_tokens=40,
            cost_micros=2000,
            ttft_ms=30,
            latency_ms=150,
            fallback_count=0,
            status_code=200,
        ),
        # --- 2026-11-30 00:00:00.000000 UTC（必须归入 2026-11-30 桶！）---
        _row(
            request_id="t1-d2-gpt4o-ok",
            tenant_id=t1,
            model="gpt-4o",
            created_at=datetime(2026, 11, 30, 0, 0, 0, 0, tzinfo=UTC),
            prompt_tokens=200,
            completion_tokens=80,
            cost_micros=4000,
            ttft_ms=50,
            latency_ms=250,
            fallback_count=1,
            status_code=200,
        ),
        # 同日同模型第 2 条（非流式失败 503，ttft_ms=None，channel_id=None，fallback_count=2）
        _row(
            request_id="t1-d2-gpt4o-503",
            tenant_id=t1,
            model="gpt-4o",
            created_at=datetime(2026, 11, 30, 12, 0, 0, 0, tzinfo=UTC),
            prompt_tokens=0,
            completion_tokens=0,
            usage_source="none",
            cost_micros=0,
            ttft_ms=None,
            latency_ms=50,
            is_stream=False,
            fallback_count=2,
            status_code=503,
            channel_id=None,
        ),
        # 同日大写模型名 GPT-4O（全部 ttft_ms=None，验证二进制排序规则分桶与 avg_ttft_ms=None）
        _row(
            request_id="t1-d2-UPPER-sync",
            tenant_id=t1,
            model="GPT-4O",
            created_at=datetime(2026, 11, 30, 15, 30, 0, 0, tzinfo=UTC),
            prompt_tokens=50,
            completion_tokens=25,
            cost_micros=900,
            ttft_ms=None,
            latency_ms=120,
            is_stream=False,
            fallback_count=0,
            status_code=200,
        ),
        # 租户 T2 的日志
        _row(
            request_id="t2-d2-ds-429",
            tenant_id=t2,
            model="deepseek-chat",
            created_at=datetime(2026, 11, 30, 18, 0, 0, 0, tzinfo=UTC),
            prompt_tokens=0,
            completion_tokens=0,
            usage_source="none",
            cost_micros=0,
            ttft_ms=None,
            latency_ms=20,
            is_stream=True,
            fallback_count=0,
            status_code=429,
        ),
    ]

    async with session_factory() as session:
        inserted = await RequestLogRepository(session).bulk_insert(seed_rows, commit=True)
        assert inserted == 5

    # 1) 验证全局 /admin/request-logs 游标分页（limit=2 -> 2 + 2 + 1 = 5 条，严格按 id DESC）
    seen_reqs: list[str] = []
    seen_ids: list[int] = []
    cursor: int | None = None
    while True:
        params: dict[str, Any] = {"limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get("/admin/request-logs", params=params, headers=ADMIN_AUTH)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        seen_reqs.extend(item["request_id"] for item in body["items"])
        seen_ids.extend(item["id"] for item in body["items"])
        cursor = body["next_cursor"]
        if not body["has_more"]:
            assert cursor is None
            break
    assert len(seen_reqs) == 5
    assert seen_ids == sorted(seen_ids, reverse=True)

    # 2) 验证大小写敏感 model 过滤与 status_code / start_time / end_time 过滤
    r_lower = await client.get(
        f"/admin/tenants/{t1}/request-logs",
        params={"model": "gpt-4o"},
        headers=ADMIN_AUTH,
    )
    assert r_lower.status_code == 200
    assert [i["request_id"] for i in r_lower.json()["items"]] == [
        "t1-d2-gpt4o-503",
        "t1-d2-gpt4o-ok",
        "t1-d1-gpt4o-ok",
    ]

    r_upper = await client.get(
        f"/admin/tenants/{t1}/request-logs",
        params={"model": "GPT-4O"},
        headers=ADMIN_AUTH,
    )
    assert [i["request_id"] for i in r_upper.json()["items"]] == ["t1-d2-UPPER-sync"]

    r_status = await client.get(
        "/admin/request-logs",
        params={"status_code": 503},
        headers=ADMIN_AUTH,
    )
    assert [i["request_id"] for i in r_status.json()["items"]] == ["t1-d2-gpt4o-503"]

    r_window = await client.get(
        f"/admin/tenants/{t1}/request-logs",
        params={
            "start_time": "2026-11-30T00:00:00Z",
            "end_time": "2026-11-30T13:00:00Z",
        },
        headers=ADMIN_AUTH,
    )
    assert [i["request_id"] for i in r_window.json()["items"]] == [
        "t1-d2-gpt4o-503",
        "t1-d2-gpt4o-ok",
    ]

    # 3) 验证 /admin/tenants/{t1}/analytics/usage 跨日边界、大小写分桶排序与汇总
    r_usage_t1 = await client.get(
        f"/admin/tenants/{t1}/analytics/usage",
        params={"start_date": "2026-11-29", "end_date": "2026-11-30"},
        headers=ADMIN_AUTH,
    )
    assert r_usage_t1.status_code == 200, r_usage_t1.text
    u_t1 = r_usage_t1.json()
    assert [(b["day"], b["model"]) for b in u_t1["items"]] == [
        ("2026-11-30", "GPT-4O"),
        ("2026-11-30", "gpt-4o"),
        ("2026-11-29", "gpt-4o"),
    ]

    b_upper, b_d2_lower, b_d1_lower = u_t1["items"]
    assert b_upper["total_requests"] == 1
    assert b_upper["avg_ttft_ms"] is None
    assert b_upper["avg_latency_ms"] == pytest.approx(120.0)

    assert b_d2_lower["total_requests"] == 2
    assert b_d2_lower["success_requests"] == 1
    assert b_d2_lower["error_requests"] == 1
    assert b_d2_lower["fallback_requests"] == 2
    assert b_d2_lower["prompt_tokens"] == 200
    assert b_d2_lower["completion_tokens"] == 80
    assert b_d2_lower["total_cost_micros"] == 4000
    assert b_d2_lower["avg_latency_ms"] == pytest.approx(150.0)  # (250 + 50) / 2
    assert b_d2_lower["avg_ttft_ms"] == pytest.approx(50.0)  # NULL 被 AVG 自动忽略

    assert b_d1_lower["total_requests"] == 1
    assert b_d1_lower["total_cost_micros"] == 2000

    assert u_t1["summary"] == {
        "total_requests": 4,
        "success_requests": 3,
        "error_requests": 1,
        "fallback_requests": 2,
        "prompt_tokens": 350,
        "completion_tokens": 145,
        "total_cost_micros": 6900,
    }

    # 单日过滤 start_date=end_date=2026-11-30 绝不混入 2026-11-29 23:59:59.999999
    r_usage_single_day = await client.get(
        "/admin/analytics/usage",
        params={"start_date": "2026-11-30", "end_date": "2026-11-30"},
        headers=ADMIN_AUTH,
    )
    assert r_usage_single_day.status_code == 200
    u_single = r_usage_single_day.json()
    assert all(b["day"] == "2026-11-30" for b in u_single["items"])
    assert u_single["summary"]["total_requests"] == 4  # t1 的 3 条 + t2 的 1 条
    assert u_single["summary"]["error_requests"] == 2  # 503 + 429

    # 未知租户返 404，倒置日期返 422
    assert (
        await client.get("/admin/tenants/999999/analytics/usage", headers=ADMIN_AUTH)
    ).status_code == 404
    assert (
        await client.get(
            "/admin/analytics/usage",
            params={"start_date": "2026-12-01", "end_date": "2026-11-30"},
            headers=ADMIN_AUTH,
        )
    ).status_code == 422


async def test_mysql_explain_confirms_idx_tenant_created_range_scan(
    analytics_itest_env: tuple[httpx.AsyncClient, Any],
) -> None:
    _client, session_factory = analytics_itest_env
    settings = Settings()
    engine = create_mysql_engine(settings)

    try:
        async with session_factory() as session:
            t_target = (await TenantRepository(session).create(name="explain-t1")).id
            t_other = (await TenantRepository(session).create(name="explain-t2")).id
            await session.commit()

        # 灌入多租户与窗口外历史日期样本，使 [2026-11-30, 2026-12-01) 具备显著时间过滤选择性
        base_dt = datetime(2026, 11, 30, 6, 0, 0, tzinfo=UTC)
        bulk_rows = (
            [
                _row(
                    request_id=f"exp-t1-hist-{i}",
                    tenant_id=t_target,
                    model="gpt-4o",
                    created_at=datetime(2026, 11, (i % 25) + 1, (i % 24), 0, 0, tzinfo=UTC),
                )
                for i in range(200)
            ]
            + [
                _row(
                    request_id=f"exp-t1-{i}",
                    tenant_id=t_target,
                    model="gpt-4o",
                    created_at=base_dt,
                )
                for i in range(10)
            ]
            + [
                _row(
                    request_id=f"exp-t2-{i}",
                    tenant_id=t_other,
                    model="gpt-4o",
                    created_at=base_dt,
                )
                for i in range(30)
            ]
        )
        async with session_factory() as session:
            await RequestLogRepository(session).bulk_insert(bulk_rows, commit=True)

        start_dt, end_dt, _ = date_bounds_to_utc_range(date(2026, 11, 30), date(2026, 11, 30))
        day_expr = sa.cast(RequestLog.created_at, sa.Date)
        agg_stmt = (
            sa.select(day_expr.label("day"), RequestLog.model, sa.func.count(RequestLog.id))
            .where(
                RequestLog.tenant_id == t_target,
                RequestLog.created_at >= start_dt,
                RequestLog.created_at < end_dt,
            )
            .group_by(day_expr, RequestLog.model)
            .order_by(day_expr.desc(), RequestLog.model.asc())
        )
        compiled = agg_stmt.compile(
            engine.sync_engine,
            compile_kwargs={"literal_binds": True},
        )
        async with engine.connect() as conn:
            await conn.execute(sa.text("ANALYZE TABLE request_logs"))
            explain_row = (await conn.execute(sa.text(f"EXPLAIN {compiled}"))).mappings().one()

        possible_keys = str(explain_row.get("possible_keys") or "")
        chosen_key = str(explain_row.get("key") or "")
        access_type = str(explain_row.get("type") or "")
        assert "idx_tenant_created" in possible_keys
        assert chosen_key == "idx_tenant_created"
        assert access_type == "range"
    finally:
        await close_mysql(engine)
