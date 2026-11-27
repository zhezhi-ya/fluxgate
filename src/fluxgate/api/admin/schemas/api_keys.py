"""管理端 API Key 请求与响应 Pydantic 模型（对应 DEV_SPEC 第 6.1、6.6.1 章）。"""

from datetime import UTC, datetime
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator

from fluxgate.storage.mysql.models import ApiKey

MAX_KEY_NAME_LENGTH = 64
DEFAULT_RPM_LIMIT = 60
MAX_RPM_LIMIT = 1_000_000
DEFAULT_TPM_LIMIT = 100_000
MAX_TPM_LIMIT = 1_000_000_000


def _parse_and_validate_future_utc(value: datetime) -> datetime:
    """要求 expires_at 必须携带时区信息并归一化为未来的 UTC 时间。"""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("expires_at must include timezone offset (UTC ISO8601)")
    utc_dt = value.astimezone(UTC)
    if utc_dt <= datetime.now(UTC):
        raise ValueError("expires_at must be a future UTC timestamp")
    return utc_dt


class ApiKeyCreateRequest(BaseModel):
    """签发租户 API Key 请求体。"""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1, max_length=MAX_KEY_NAME_LENGTH)
    rpm_limit: StrictInt = Field(default=DEFAULT_RPM_LIMIT, ge=1, le=MAX_RPM_LIMIT)
    tpm_limit: StrictInt = Field(default=DEFAULT_TPM_LIMIT, ge=1, le=MAX_TPM_LIMIT)
    expires_at: datetime | None = Field(default=None)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("expires_at", mode="before")
    @classmethod
    def _reject_numeric_expires_at(cls, value: object) -> object:
        if value is not None and not isinstance(value, (str, datetime)):
            raise ValueError("expires_at must be an ISO8601 datetime string")
        return value

    @field_validator("expires_at", mode="after")
    @classmethod
    def _ensure_future_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _parse_and_validate_future_utc(value)


class ApiKeyUpdateRequest(BaseModel):
    """修改 API Key 名称、限额或过期时间请求体（expires_at 显式传 null 可清除过期时间）。"""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=MAX_KEY_NAME_LENGTH)
    rpm_limit: StrictInt | None = Field(default=None, ge=1, le=MAX_RPM_LIMIT)
    tpm_limit: StrictInt | None = Field(default=None, ge=1, le=MAX_TPM_LIMIT)
    expires_at: datetime | None = Field(default=None)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("expires_at", mode="before")
    @classmethod
    def _reject_numeric_expires_at(cls, value: object) -> object:
        if value is not None and not isinstance(value, (str, datetime)):
            raise ValueError("expires_at must be an ISO8601 datetime string")
        return value

    @field_validator("expires_at", mode="after")
    @classmethod
    def _ensure_future_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _parse_and_validate_future_utc(value)

    @model_validator(mode="after")
    def _validate_patch_fields(self) -> Self:
        if not self.model_fields_set:
            raise ValueError("At least one field must be provided for update")
        for non_nullable in ("name", "rpm_limit", "tpm_limit"):
            if non_nullable in self.model_fields_set and getattr(self, non_nullable) is None:
                raise ValueError(f"{non_nullable} cannot be null")
        return self


class ApiKeyResponse(BaseModel):
    """API Key 标准响应体（严禁包含明文 key 或 key_hash）。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    tenant_id: int
    name: str
    key_prefix: str
    rpm_limit: int
    tpm_limit: int
    expires_at: datetime | None
    is_active: bool
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm_model(cls, api_key: ApiKey) -> Self:
        return cls(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            rpm_limit=api_key.rpm_limit,
            tpm_limit=api_key.tpm_limit,
            expires_at=api_key.expires_at,
            is_active=api_key.is_active,
            created_at=api_key.created_at,
            updated_at=api_key.updated_at,
        )


class ApiKeyCreatedResponse(ApiKeyResponse):
    """签发 API Key 一次性响应体（包含仅展示一次的明文 ``key``，不含 ``key_hash``）。"""

    key: str

    @classmethod
    def from_created(cls, api_key: ApiKey, *, raw_key: str) -> Self:
        return cls(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            rpm_limit=api_key.rpm_limit,
            tpm_limit=api_key.tpm_limit,
            expires_at=api_key.expires_at,
            is_active=api_key.is_active,
            created_at=api_key.created_at,
            updated_at=api_key.updated_at,
            key=raw_key,
        )


class ApiKeyListResponse(BaseModel):
    """API Key 游标分页响应体。"""

    items: list[ApiKeyResponse]
    next_cursor: int | None
    has_more: bool


__all__ = [
    "ApiKeyCreateRequest",
    "ApiKeyCreatedResponse",
    "ApiKeyListResponse",
    "ApiKeyResponse",
    "ApiKeyUpdateRequest",
    "DEFAULT_RPM_LIMIT",
    "DEFAULT_TPM_LIMIT",
    "MAX_KEY_NAME_LENGTH",
    "MAX_RPM_LIMIT",
    "MAX_TPM_LIMIT",
]
