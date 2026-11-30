"""管理端账单流水、请求日志与统计报表 Schema（pydantic v2，对应 DEV_SPEC 6.6、6.10.4、6.11.3）。"""

from datetime import date, datetime

from pydantic import BaseModel, ConfigDict

from fluxgate.storage.mysql.models import LedgerChangeType, UsageSource


class LedgerOut(BaseModel):
    """单条资金变动审计流水响应。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    request_id: str
    tenant_id: int
    change_type: LedgerChangeType
    amount_micros: int
    balance_after_micros: int
    created_at: datetime


class LedgerListOut(BaseModel):
    """资金变动审计流水游标分页响应。"""

    items: list[LedgerOut]
    next_cursor: int | None
    has_more: bool


class RequestLogOut(BaseModel):
    """单条请求调用审计日志响应。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    request_id: str
    tenant_id: int
    api_key_id: int | None
    model: str
    channel_id: int | None
    prompt_tokens: int
    completion_tokens: int
    usage_source: UsageSource
    cost_micros: int
    ttft_ms: int | None
    latency_ms: int
    is_stream: bool
    fallback_count: int
    status_code: int
    created_at: datetime


class RequestLogListOut(BaseModel):
    """请求调用审计日志游标分页响应。"""

    items: list[RequestLogOut]
    next_cursor: int | None
    has_more: bool


class UsageBucketOut(BaseModel):
    """按 ``(UTC 日期, 模型)`` 聚合的单桶用量、成功率、延迟与费用指标。"""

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


class UsageSummaryOut(BaseModel):
    """跨所有聚合桶的全量汇总统计。"""

    total_requests: int = 0
    success_requests: int = 0
    error_requests: int = 0
    fallback_requests: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_cost_micros: int = 0


class UsageReportOut(BaseModel):
    """管理端按天/按模型聚合统计报表响应。"""

    items: list[UsageBucketOut]
    summary: UsageSummaryOut


__all__ = [
    "LedgerListOut",
    "LedgerOut",
    "RequestLogListOut",
    "RequestLogOut",
    "UsageBucketOut",
    "UsageReportOut",
    "UsageSummaryOut",
]
