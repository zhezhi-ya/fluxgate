"""租户与充值接口的请求/响应 Schema（pydantic v2，对应 DEV_SPEC 6.6.1）。

校验原则：金额/整数一律 ``StrictInt``（拒绝 bool/float/字符串形式的数字）；所有请求体禁止多余字段。
"""

from datetime import datetime
from typing import Annotated, Any, Self

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, model_validator

from fluxgate.storage.mysql.models import TenantStatus

MAX_TENANT_NAME_LEN = 128
MAX_CONCURRENCY_LIMIT = 10_000
MAX_RECHARGE_MICROS = 10**15  # 10 亿元，远小于 BIGINT 上限，防溢出
MAX_IDEMPOTENCY_KEY_LEN = 128
IDEMPOTENCY_KEY_PATTERN = r"^[A-Za-z0-9_\-:.]+$"

TenantName = Annotated[StrictStr, Field(min_length=1, max_length=MAX_TENANT_NAME_LEN)]
ConcurrencyLimit = Annotated[StrictInt, Field(ge=1, le=MAX_CONCURRENCY_LIMIT)]


class _StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class TenantCreate(_StrictRequest):
    """``POST /admin/tenants``：开户（初始余额恒为 0，不接受余额字段）。"""

    name: TenantName
    concurrency_limit: ConcurrencyLimit | None = None


class TenantUpdate(_StrictRequest):
    """``PATCH /admin/tenants/{id}``：必须携带 ``version``（乐观锁），且至少修改一个字段。"""

    version: Annotated[StrictInt, Field(ge=1)]
    name: TenantName | None = None
    status: TenantStatus | None = None
    concurrency_limit: ConcurrencyLimit | None = None

    @model_validator(mode="after")
    def _validate_changes(self) -> Self:
        provided = self.model_fields_set - {"version"}
        if not provided:
            raise ValueError("at least one of name, status, concurrency_limit is required")
        for field_name in provided:
            if getattr(self, field_name) is None:
                raise ValueError(f"{field_name} must not be null")
        return self

    def changes(self) -> dict[str, Any]:
        """返回需写库的字段（status 转为字符串值）。"""
        result: dict[str, Any] = {}
        for field_name in self.model_fields_set - {"version"}:
            value = getattr(self, field_name)
            result[field_name] = value.value if isinstance(value, TenantStatus) else value
        return result


class RechargeRequest(_StrictRequest):
    """``POST /admin/tenants/{id}/recharges`` 请求体。"""

    amount_micros: Annotated[StrictInt, Field(gt=0, le=MAX_RECHARGE_MICROS)]


class TenantOut(BaseModel):
    """租户响应。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    balance_micros: int
    total_recharged_micros: int
    concurrency_limit: int
    status: str
    version: int
    created_at: datetime
    updated_at: datetime


class TenantListOut(BaseModel):
    """租户游标分页响应。"""

    items: list[TenantOut]
    next_cursor: int | None
    has_more: bool


class RechargeOut(BaseModel):
    """充值响应：首次（201）与同键重放（200）内容完全一致。"""

    ledger_id: int
    tenant_id: int
    request_id: str
    change_type: str = "RECHARGE"
    amount_micros: int
    balance_after_micros: int
    created_at: datetime
