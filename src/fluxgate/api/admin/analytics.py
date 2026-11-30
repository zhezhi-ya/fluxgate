"""控制面账单流水、请求日志与用量统计报表接口（DEV_SPEC 6.6、6.10.4、6.11.3、6.12.1、7.1）。

路由约定：
- 本模块不带 ``/admin`` 前缀，由 ``fluxgate.api.admin`` 聚合器统一附加 ``prefix="/admin"``
  与管理员鉴权依赖，并使用 ``AdminAPIRoute`` 支持路由匹配后填充 ``tenant_id`` 审计字段。
- 游标分页查询统一走 ``WHERE id < cursor ORDER BY id DESC LIMIT limit + 1``：
  租户账单分页带 ``change_type`` 命中 ``idx_tenant_type_id``（无 ``change_type`` 命中
  ``idx_tenant_id_id``）；租户请求日志游标分页无时间条件命中 ``idx_reqlog_tenant_id_id``。
- 用量聚合报表将 ``start_date`` / ``end_date`` 转写为 UTC 半开区间 ``[start_dt, end_next_day_dt)``：
  指定 ``tenant_id`` 命中 ``idx_tenant_created``，全局跨租户命中 ``idx_reqlog_created_model``。
"""

from datetime import UTC, date, datetime
from typing import Annotated

from fastapi import APIRouter, Query

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.schemas.analytics import (
    LedgerListOut,
    LedgerOut,
    RequestLogListOut,
    RequestLogOut,
    UsageBucketOut,
    UsageReportOut,
    UsageSummaryOut,
)
from fluxgate.api.deps import MAX_BIGINT, CursorQuery, DbSessionDep, PositiveBigIntPath
from fluxgate.errors import ErrorResponse, NotFoundError, ValidationFailedError
from fluxgate.storage.mysql.models import LedgerChangeType
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.request_logs import (
    RequestLogRepository,
    UsageAggregationBucket,
)
from fluxgate.storage.mysql.repositories.tenants import TenantRepository

router = APIRouter(tags=["admin-analytics"], route_class=AdminAPIRoute)

_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    401: {"model": ErrorResponse, "description": "管理员鉴权失败"},
    404: {"model": ErrorResponse, "description": "租户不存在"},
    422: {"model": ErrorResponse, "description": "查询参数校验失败"},
}


def _normalize_utc_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _validate_datetime_range(
    start_time: datetime | None,
    end_time: datetime | None,
) -> tuple[datetime | None, datetime | None]:
    norm_start = _normalize_utc_datetime(start_time)
    norm_end = _normalize_utc_datetime(end_time)
    if norm_start is not None and norm_end is not None and norm_start > norm_end:
        raise ValidationFailedError(
            "start_time must be less than or equal to end_time",
            param="start_time",
        )
    return norm_start, norm_end


def _validate_date_range(start_date: date | None, end_date: date | None) -> None:
    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValidationFailedError(
            "start_date must be less than or equal to end_date",
            param="start_date",
        )


def _build_usage_report(buckets: list[UsageAggregationBucket]) -> UsageReportOut:
    items = [
        UsageBucketOut(
            day=b.day,
            model=b.model,
            total_requests=b.total_requests,
            success_requests=b.success_requests,
            error_requests=b.error_requests,
            fallback_requests=b.fallback_requests,
            prompt_tokens=b.prompt_tokens,
            completion_tokens=b.completion_tokens,
            total_cost_micros=b.total_cost_micros,
            avg_latency_ms=b.avg_latency_ms,
            avg_ttft_ms=b.avg_ttft_ms,
        )
        for b in buckets
    ]
    summary = UsageSummaryOut(
        total_requests=sum(b.total_requests for b in buckets),
        success_requests=sum(b.success_requests for b in buckets),
        error_requests=sum(b.error_requests for b in buckets),
        fallback_requests=sum(b.fallback_requests for b in buckets),
        prompt_tokens=sum(b.prompt_tokens for b in buckets),
        completion_tokens=sum(b.completion_tokens for b in buckets),
        total_cost_micros=sum(b.total_cost_micros for b in buckets),
    )
    return UsageReportOut(items=items, summary=summary)


@router.get(
    "/tenants/{tenant_id}/ledgers",
    response_model=LedgerListOut,
    summary="指定租户资金流水游标分页查询",
    responses={401: _ERROR_RESPONSES[401], 404: _ERROR_RESPONSES[404]},
)
async def list_tenant_ledgers(
    tenant_id: PositiveBigIntPath,
    session: DbSessionDep,
    change_type: Annotated[
        LedgerChangeType | None,
        Query(description="按资金变动类型过滤（RECHARGE / CONSUME / ADJUST）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> LedgerListOut:
    """查询指定租户的账单流水（租户不存在时返回 404）。"""
    tenant = await TenantRepository(session).get(tenant_id)
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")

    page = await LedgerRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        change_type=change_type,
    )
    return LedgerListOut(
        items=[LedgerOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/ledgers",
    response_model=LedgerListOut,
    summary="全局资金流水游标分页查询",
    responses={401: _ERROR_RESPONSES[401]},
)
async def list_ledgers(
    session: DbSessionDep,
    tenant_id: Annotated[
        int | None,
        Query(ge=1, le=MAX_BIGINT, description="按租户 ID 过滤"),
    ] = None,
    change_type: Annotated[
        LedgerChangeType | None,
        Query(description="按资金变动类型过滤（RECHARGE / CONSUME / ADJUST）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> LedgerListOut:
    """全局游标分页查询资金变动流水（支持可选 ``tenant_id`` 与 ``change_type`` 过滤）。"""
    page = await LedgerRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        change_type=change_type,
    )
    return LedgerListOut(
        items=[LedgerOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/tenants/{tenant_id}/request-logs",
    response_model=RequestLogListOut,
    summary="指定租户请求调用审计日志游标分页查询",
    responses=_ERROR_RESPONSES,
)
async def list_tenant_request_logs(
    tenant_id: PositiveBigIntPath,
    session: DbSessionDep,
    model: Annotated[
        str | None,
        Query(min_length=1, max_length=128, description="按逻辑模型名精确过滤"),
    ] = None,
    status_code: Annotated[
        int | None,
        Query(ge=100, le=599, description="按 HTTP 状态码过滤"),
    ] = None,
    start_time: Annotated[
        datetime | None,
        Query(description="起始时间（UTC ISO8601，含；无时区时间按 UTC 解释）"),
    ] = None,
    end_time: Annotated[
        datetime | None,
        Query(description="结束时间（UTC ISO8601，含；无时区时间按 UTC 解释）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> RequestLogListOut:
    """游标分页查询指定租户的请求审计日志（租户不存在返 404，起止时间倒置返 422）。"""
    norm_start, norm_end = _validate_datetime_range(start_time, end_time)
    tenant = await TenantRepository(session).get(tenant_id)
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")

    page = await RequestLogRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        model=model,
        status_code=status_code,
        start_time=norm_start,
        end_time=norm_end,
    )
    return RequestLogListOut(
        items=[RequestLogOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/request-logs",
    response_model=RequestLogListOut,
    summary="全局请求调用审计日志游标分页查询",
    responses={401: _ERROR_RESPONSES[401], 422: _ERROR_RESPONSES[422]},
)
async def list_request_logs(
    session: DbSessionDep,
    tenant_id: Annotated[
        int | None,
        Query(ge=1, le=MAX_BIGINT, description="按租户 ID 过滤"),
    ] = None,
    model: Annotated[
        str | None,
        Query(min_length=1, max_length=128, description="按逻辑模型名精确过滤"),
    ] = None,
    status_code: Annotated[
        int | None,
        Query(ge=100, le=599, description="按 HTTP 状态码过滤"),
    ] = None,
    start_time: Annotated[
        datetime | None,
        Query(description="起始时间（UTC ISO8601，含；无时区时间按 UTC 解释）"),
    ] = None,
    end_time: Annotated[
        datetime | None,
        Query(description="结束时间（UTC ISO8601，含；无时区时间按 UTC 解释）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> RequestLogListOut:
    """全局游标分页查询请求审计日志（支持按租户、模型、状态码与时间范围过滤）。"""
    norm_start, norm_end = _validate_datetime_range(start_time, end_time)
    page = await RequestLogRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        model=model,
        status_code=status_code,
        start_time=norm_start,
        end_time=norm_end,
    )
    return RequestLogListOut(
        items=[RequestLogOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/tenants/{tenant_id}/analytics/usage",
    response_model=UsageReportOut,
    summary="指定租户按天/按模型用量与费用聚合统计报表",
    responses=_ERROR_RESPONSES,
)
async def get_tenant_usage_analytics(
    tenant_id: PositiveBigIntPath,
    session: DbSessionDep,
    model: Annotated[
        str | None,
        Query(min_length=1, max_length=128, description="按逻辑模型名精确过滤"),
    ] = None,
    start_date: Annotated[
        date | None,
        Query(description="起始 UTC 日期（YYYY-MM-DD，含）"),
    ] = None,
    end_date: Annotated[
        date | None,
        Query(description="结束 UTC 日期（YYYY-MM-DD，含）"),
    ] = None,
) -> UsageReportOut:
    """查询指定租户按 UTC 自然日与逻辑模型分组的调用量、Token、延迟与费用报表。"""
    _validate_date_range(start_date, end_date)
    tenant = await TenantRepository(session).get(tenant_id)
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")

    buckets = await RequestLogRepository(session).aggregate_usage(
        tenant_id=tenant_id,
        model=model,
        start_date=start_date,
        end_date=end_date,
    )
    return _build_usage_report(buckets)


@router.get(
    "/analytics/usage",
    response_model=UsageReportOut,
    summary="全局按天/按模型用量与费用聚合统计报表",
    responses={401: _ERROR_RESPONSES[401], 422: _ERROR_RESPONSES[422]},
)
async def get_usage_analytics(
    session: DbSessionDep,
    tenant_id: Annotated[
        int | None,
        Query(ge=1, le=MAX_BIGINT, description="按租户 ID 过滤"),
    ] = None,
    model: Annotated[
        str | None,
        Query(min_length=1, max_length=128, description="按逻辑模型名精确过滤"),
    ] = None,
    start_date: Annotated[
        date | None,
        Query(description="起始 UTC 日期（YYYY-MM-DD，含）"),
    ] = None,
    end_date: Annotated[
        date | None,
        Query(description="结束 UTC 日期（YYYY-MM-DD，含）"),
    ] = None,
) -> UsageReportOut:
    """查询全局（或可选指定 ``tenant_id``）按 UTC 自然日与逻辑模型分组的统计报表。"""
    _validate_date_range(start_date, end_date)
    buckets = await RequestLogRepository(session).aggregate_usage(
        tenant_id=tenant_id,
        model=model,
        start_date=start_date,
        end_date=end_date,
    )
    return _build_usage_report(buckets)


__all__ = ["router"]
