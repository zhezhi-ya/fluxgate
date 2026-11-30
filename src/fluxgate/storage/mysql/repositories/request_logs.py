"""请求审计日志仓储：批量落库、游标分页与按天/按模型聚合（DEV_SPEC 6.5、6.6、6.11.3、6.12.1、7.1）。

设计要点：
1. ``bulk_insert`` 使用 SQLAlchemy ``insert(RequestLog).values(rows)`` 构造单条多值
   ``INSERT INTO request_logs (...) VALUES (...), ...`` 批量写入，仅白名单接收 ``request_logs``
   表的 15 个非自增列，避免任何流扩展字段穿透至 SQL 层。
2. ``list_page`` 复用 ``WHERE id < cursor ORDER BY id DESC LIMIT limit + 1`` 游标分页；
   租户请求日志游标分页无时间条件时命中 ``idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)``，
   消除 ``Using filesort``。
3. ``aggregate_usage`` 将 ``start_date`` / ``end_date`` 转换为 UTC 半开时间区间
   ``[start_dt, end_next_day_dt)``（严禁在 ``WHERE`` 子句对 ``created_at`` 套 ``DATE()`` 函数）：
   指定 ``tenant_id`` 命中 ``idx_tenant_created (tenant_id ASC, created_at DESC)`` 范围扫描，
   全局跨租户命中 ``idx_reqlog_created_model (created_at ASC, model ASC)`` 范围扫描；并在
   ``SELECT`` / ``GROUP BY`` / ``ORDER BY`` 中复用同一 ``CAST(created_at AS DATE)`` 表达式以严格兼容
   MySQL 8.0 ``ONLY_FULL_GROUP_BY``。
"""

import contextlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from typing import Any, TypedDict, cast

import sqlalchemy as sa
from sqlalchemy import insert, select
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.storage.mysql.models import RequestLog
from fluxgate.storage.mysql.repositories.base import (
    DEFAULT_PAGE_LIMIT,
    BaseRepository,
    CursorPage,
)

_MAX_MULTI_VALUES_CHUNK = 1000


class RequestLogInsertRow(TypedDict):
    """``request_logs`` 表 15 个非自增列精确写入契约。"""

    request_id: str
    tenant_id: int
    api_key_id: int | None
    model: str
    channel_id: int | None
    prompt_tokens: int
    completion_tokens: int
    usage_source: str
    cost_micros: int
    ttft_ms: int | None
    latency_ms: int
    is_stream: bool
    fallback_count: int
    status_code: int
    created_at: datetime


REQUEST_LOG_INSERT_COLUMNS: frozenset[str] = frozenset(RequestLogInsertRow.__annotations__.keys())


@dataclass(frozen=True, slots=True)
class UsageAggregationBucket:
    """按 ``(UTC 日期, model)`` 分组的单桶聚合结果（已转为原生 Python ``int`` / ``float``）。"""

    day: date
    model: str
    total_requests: int
    success_requests: int
    error_requests: int
    fallback_requests: int
    prompt_tokens: int
    completion_tokens: int
    total_cost_micros: int
    avg_latency_ms: float
    avg_ttft_ms: float | None


def _coerce_date(raw: object) -> date:
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    if isinstance(raw, str):
        return date.fromisoformat(raw)
    raise TypeError(f"Unsupported date column value: {raw!r}")


def date_bounds_to_utc_range(
    start_date: date | None,
    end_date: date | None,
) -> tuple[datetime | None, datetime | None, bool]:
    """将包含式 UTC 日期 ``[start_date, end_date]`` 转为 ``created_at`` 索引友好的时间边界。

    返回 ``(start_inclusive, end_bound, end_is_exclusive)``：
    - 常规日期返回 ``end_bound = datetime(end_date + 1 day, 00:00:00, UTC)``，
      且 ``end_is_exclusive=True``；
    - 极端边界 ``end_date == date.max``（``9999-12-31``）避免 ``timedelta(days=1)`` 溢出，
      返回 ``9999-12-31 23:59:59.999999+00:00`` 且 ``end_is_exclusive=False``。
    """
    start_dt = (
        datetime.combine(start_date, dt_time.min, tzinfo=UTC) if start_date is not None else None
    )
    if end_date is None:
        return start_dt, None, True
    if end_date == date.max:
        end_dt = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
        return start_dt, end_dt, False
    end_dt = datetime.combine(end_date + timedelta(days=1), dt_time.min, tzinfo=UTC)
    return start_dt, end_dt, True


def _normalize_insert_row(raw: Mapping[str, Any]) -> RequestLogInsertRow:
    unknown = set(raw.keys()) - REQUEST_LOG_INSERT_COLUMNS
    if unknown:
        raise ValueError(f"Unexpected columns for request_logs insert: {sorted(unknown)}")
    missing = REQUEST_LOG_INSERT_COLUMNS - set(raw.keys())
    if missing:
        raise ValueError(f"Missing columns for request_logs insert: {sorted(missing)}")

    return RequestLogInsertRow(
        request_id=str(raw["request_id"]),
        tenant_id=int(raw["tenant_id"]),
        api_key_id=int(raw["api_key_id"]) if raw["api_key_id"] is not None else None,
        model=str(raw["model"]),
        channel_id=int(raw["channel_id"]) if raw["channel_id"] is not None else None,
        prompt_tokens=int(raw["prompt_tokens"]),
        completion_tokens=int(raw["completion_tokens"]),
        usage_source=str(raw["usage_source"]),
        cost_micros=int(raw["cost_micros"]),
        ttft_ms=int(raw["ttft_ms"]) if raw["ttft_ms"] is not None else None,
        latency_ms=int(raw["latency_ms"]),
        is_stream=bool(raw["is_stream"]),
        fallback_count=int(raw["fallback_count"]),
        status_code=int(raw["status_code"]),
        created_at=raw["created_at"],
    )


class RequestLogRepository(BaseRepository[RequestLog]):
    """``request_logs`` 异步仓储（支持多值批量写入、游标分页与按天/按模型聚合统计）。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, RequestLog)

    async def _safe_rollback(self) -> None:
        if self.session.in_transaction():
            with contextlib.suppress(Exception):
                await self.session.rollback()

    async def bulk_insert(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        commit: bool = True,
    ) -> int:
        """执行单条多值 ``INSERT INTO request_logs (...) VALUES ...`` 批量落库。"""
        if not rows:
            return 0

        normalized_rows = [_normalize_insert_row(row) for row in rows]
        try:
            inserted_total = 0
            for idx in range(0, len(normalized_rows), _MAX_MULTI_VALUES_CHUNK):
                chunk = normalized_rows[idx : idx + _MAX_MULTI_VALUES_CHUNK]
                stmt = insert(RequestLog).values(chunk)
                result = cast(CursorResult[Any], await self.session.execute(stmt))
                rowcount = result.rowcount
                inserted_total += int(rowcount) if rowcount and rowcount > 0 else len(chunk)

            if commit:
                await self.session.commit()
            return inserted_total
        except BaseException:
            if commit:
                await self._safe_rollback()
            raise

    async def list_page(
        self,
        *,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: int | None = None,
        tenant_id: int | None = None,
        model: str | None = None,
        status_code: int | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> CursorPage[RequestLog]:
        """按 ``id`` 降序执行请求审计日志游标分页查询。"""
        stmt = select(RequestLog)
        if tenant_id is not None:
            stmt = stmt.where(RequestLog.tenant_id == tenant_id)
        if model is not None:
            stmt = stmt.where(RequestLog.model == model)
        if status_code is not None:
            stmt = stmt.where(RequestLog.status_code == status_code)
        if start_time is not None:
            stmt = stmt.where(RequestLog.created_at >= start_time)
        if end_time is not None:
            stmt = stmt.where(RequestLog.created_at <= end_time)
        return await self.list_by_cursor(limit=limit, cursor=cursor, stmt=stmt)

    async def aggregate_usage(
        self,
        *,
        tenant_id: int | None = None,
        model: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[UsageAggregationBucket]:
        """按 ``(CAST(created_at AS DATE), model)`` 聚合用量、成功率、延迟与费用。"""
        day_expr = sa.cast(RequestLog.created_at, sa.Date)
        stmt = select(
            day_expr.label("day"),
            RequestLog.model.label("model"),
            sa.func.count(RequestLog.id).label("total_requests"),
            sa.func.coalesce(
                sa.func.sum(sa.case((RequestLog.status_code == 200, 1), else_=0)),
                0,
            ).label("success_requests"),
            sa.func.coalesce(
                sa.func.sum(sa.case((RequestLog.status_code != 200, 1), else_=0)),
                0,
            ).label("error_requests"),
            sa.func.coalesce(
                sa.func.sum(sa.case((RequestLog.fallback_count > 0, 1), else_=0)),
                0,
            ).label("fallback_requests"),
            sa.func.coalesce(sa.func.sum(RequestLog.prompt_tokens), 0).label("prompt_tokens"),
            sa.func.coalesce(sa.func.sum(RequestLog.completion_tokens), 0).label(
                "completion_tokens"
            ),
            sa.func.coalesce(sa.func.sum(RequestLog.cost_micros), 0).label("total_cost_micros"),
            sa.func.coalesce(sa.func.avg(RequestLog.latency_ms), 0.0).label("avg_latency_ms"),
            sa.func.avg(RequestLog.ttft_ms).label("avg_ttft_ms"),
        )

        if tenant_id is not None:
            stmt = stmt.where(RequestLog.tenant_id == tenant_id)
        if model is not None:
            stmt = stmt.where(RequestLog.model == model)

        start_dt, end_dt, end_is_exclusive = date_bounds_to_utc_range(start_date, end_date)
        if start_dt is not None:
            stmt = stmt.where(RequestLog.created_at >= start_dt)
        if end_dt is not None:
            if end_is_exclusive:
                stmt = stmt.where(RequestLog.created_at < end_dt)
            else:
                stmt = stmt.where(RequestLog.created_at <= end_dt)

        stmt = stmt.group_by(day_expr, RequestLog.model).order_by(
            day_expr.desc(),
            RequestLog.model.asc(),
        )

        rows = (await self.session.execute(stmt)).all()
        buckets: list[UsageAggregationBucket] = []
        for row in rows:
            buckets.append(
                UsageAggregationBucket(
                    day=_coerce_date(row.day),
                    model=str(row.model),
                    total_requests=int(row.total_requests),
                    success_requests=int(row.success_requests),
                    error_requests=int(row.error_requests),
                    fallback_requests=int(row.fallback_requests),
                    prompt_tokens=int(row.prompt_tokens),
                    completion_tokens=int(row.completion_tokens),
                    total_cost_micros=int(row.total_cost_micros),
                    avg_latency_ms=float(row.avg_latency_ms),
                    avg_ttft_ms=(float(row.avg_ttft_ms) if row.avg_ttft_ms is not None else None),
                )
            )
        return buckets


__all__ = [
    "REQUEST_LOG_INSERT_COLUMNS",
    "RequestLogInsertRow",
    "RequestLogRepository",
    "UsageAggregationBucket",
    "date_bounds_to_utc_range",
]
