"""管理端模型定价配置请求与响应 Pydantic 模型（对应 DEV_SPEC 第 6.3、6.6.1 章）。"""

import re
from datetime import datetime
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from fluxgate.errors import ValidationFailedError
from fluxgate.storage.mysql.models import ModelPricing

MAX_MODEL_NAME_LENGTH = 128
# 上限取 10^12 微元/百万 Token（即 100 万元/1M Token），确保 M4 预冻结计算
# max_tokens(<=10^6) * price_per_1m(<=10^12) <= 10^18 < INT64_MAX(9.22*10^18) 永不溢出。
MAX_MICROS_PER_1M = 1_000_000_000_000
MIN_DEFAULT_MAX_TOKENS = 1
MAX_DEFAULT_MAX_TOKENS = 1_000_000
DEFAULT_MODEL_MAX_TOKENS = 4096

MODEL_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def validate_pricing_model_name(raw_model_name: str) -> str:
    """校验路径参数中的 ``model_name`` 字符集与长度（非法时抛出 422 ValidationFailedError）。"""
    if len(raw_model_name) < 1 or len(raw_model_name) > MAX_MODEL_NAME_LENGTH:
        raise ValidationFailedError(
            f"model_name length must be between 1 and {MAX_MODEL_NAME_LENGTH}",
            param="model_name",
        )
    if not MODEL_NAME_PATTERN.fullmatch(raw_model_name):
        raise ValidationFailedError(
            "model_name must start with an ASCII letter or digit and contain only "
            "ASCII letters, digits, '.', '_', ':', or '-'",
            param="model_name",
        )
    return raw_model_name


class PricingUpsertRequest(BaseModel):
    """创建或更新模型单价请求体（StrictInt 严格拒绝 bool 与 float 输入）。"""

    model_config = ConfigDict(extra="forbid")

    input_micros_per_1m: StrictInt = Field(..., ge=0, le=MAX_MICROS_PER_1M)
    output_micros_per_1m: StrictInt = Field(..., ge=0, le=MAX_MICROS_PER_1M)
    default_max_tokens: StrictInt = Field(
        default=DEFAULT_MODEL_MAX_TOKENS,
        ge=MIN_DEFAULT_MAX_TOKENS,
        le=MAX_DEFAULT_MAX_TOKENS,
    )


class PricingResponse(BaseModel):
    """模型计费单价响应体。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    model_name: str
    input_micros_per_1m: int
    output_micros_per_1m: int
    default_max_tokens: int
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm_model(cls, pricing: ModelPricing) -> Self:
        return cls(
            id=pricing.id,
            model_name=pricing.model_name,
            input_micros_per_1m=pricing.input_micros_per_1m,
            output_micros_per_1m=pricing.output_micros_per_1m,
            default_max_tokens=pricing.default_max_tokens,
            created_at=pricing.created_at,
            updated_at=pricing.updated_at,
        )


class PricingListResponse(BaseModel):
    """模型计费单价游标分页响应体。"""

    items: list[PricingResponse]
    next_cursor: int | None
    has_more: bool


__all__ = [
    "DEFAULT_MODEL_MAX_TOKENS",
    "MAX_DEFAULT_MAX_TOKENS",
    "MAX_MICROS_PER_1M",
    "MAX_MODEL_NAME_LENGTH",
    "MIN_DEFAULT_MAX_TOKENS",
    "MODEL_NAME_PATTERN",
    "PricingListResponse",
    "PricingResponse",
    "PricingUpsertRequest",
    "validate_pricing_model_name",
]
