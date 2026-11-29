"""管理端账单流水查询响应 Schema（pydantic v2，对应 DEV_SPEC 6.6、6.10.4、7.1）。"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict

from fluxgate.storage.mysql.models import LedgerChangeType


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


__all__ = ["LedgerListOut", "LedgerOut"]
