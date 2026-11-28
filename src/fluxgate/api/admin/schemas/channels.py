"""管理端上游渠道与模型映射请求/响应 Pydantic 模型（对应 DEV_SPEC 第 6.4、6.6.1 章）。"""

from datetime import datetime
from enum import StrEnum
from typing import Self
from urllib.parse import unquote, urlsplit, urlunsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    field_validator,
    model_validator,
)

from fluxgate.config import get_settings
from fluxgate.core.model_names import MODEL_NAME_MAX_LENGTH, validate_model_name
from fluxgate.core.proxy.url_policy import normalize_host_to_ascii, validate_upstream_host
from fluxgate.storage.mysql.models import ChannelModel, UpstreamChannel

MAX_CHANNEL_NAME_LENGTH = 128
MAX_BASE_URL_LENGTH = 512
MAX_API_KEY_LENGTH = 4096
MAX_PRIORITY = 10_000
MAX_WEIGHT = 10_000
MIN_TIMEOUT_MS = 1
MAX_TIMEOUT_MS = 600_000
MAX_MODEL_IDENTIFIER_LENGTH = MODEL_NAME_MAX_LENGTH
MAX_CHANNEL_MODELS_BATCH = 500


class ProviderType(StrEnum):
    """上游供应商协议适配器枚举。"""

    OPENAI_COMPAT = "openai_compat"
    MOCK = "mock"


def normalize_http_base_url(value: str, *, allow_private: bool | None = None) -> str:
    """校验 http/https URL 合法性（含 SSRF 静态防护）并去除末尾斜杠。

    ``allow_private`` 为 None 时取 ``Settings.allow_private_upstream_urls``；链路本地/元数据地址、
    歧义数字主机与含 ``..`` 的路径在任何环境下都会被拒绝。
    """
    raw = value.strip()
    if not raw:
        raise ValueError("base_url must not be empty")
    if any(ch.isspace() or ord(ch) < 0x21 for ch in raw):
        raise ValueError("base_url must not contain whitespace or control characters")

    parts = urlsplit(raw)
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError("base_url must use http or https scheme")
    if not parts.hostname:
        raise ValueError("base_url must include a valid host")
    if parts.username is not None or parts.password is not None:
        raise ValueError("base_url must not contain embedded user credentials")
    if parts.query or parts.fragment:
        raise ValueError("base_url must not contain query parameters or fragments")
    try:
        _ = parts.port
    except ValueError as exc:
        raise ValueError("base_url contains an invalid port") from exc
    if any(unquote(segment) == ".." for segment in parts.path.split("/")):
        raise ValueError("base_url path must not contain '..' segments")
    if allow_private is None:
        allow_private = get_settings().allow_private_upstream_urls
    # 与连接时校验使用同一套归一化与策略函数（validate_upstream_host 内部也会归一化）。
    # 非 ASCII 主机名（含全角句号 ``。``）先 IDNA 归一化再校验，并以 ASCII 形式入库：
    # 否则 urlsplit 不会还原 ``169。254。169。254``，而 httpx 实际连接时会，二者不一致。
    host = parts.hostname
    ascii_host = normalize_host_to_ascii(host)
    validate_upstream_host(ascii_host, allow_private=allow_private)

    netloc = parts.netloc
    if not host.isascii():
        port = parts.port
        netloc = f"[{ascii_host}]" if ":" in ascii_host else ascii_host
        if port is not None:
            netloc = f"{netloc}:{port}"
    cleaned_path = parts.path.rstrip("/")
    normalized = urlunsplit((scheme, netloc, cleaned_path, "", ""))
    if len(normalized) > MAX_BASE_URL_LENGTH:
        raise ValueError(f"base_url must be at most {MAX_BASE_URL_LENGTH} characters")
    return normalized


class ChannelCreateRequest(BaseModel):
    """创建上游渠道请求体（``api_key`` 仅用于写入加密，禁止日志与响应回显）。"""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    name: str = Field(..., min_length=1, max_length=MAX_CHANNEL_NAME_LENGTH)
    provider_type: ProviderType
    base_url: str = Field(..., min_length=1, max_length=MAX_BASE_URL_LENGTH + 32)
    api_key: str = Field(..., min_length=1, max_length=MAX_API_KEY_LENGTH, repr=False)
    priority: StrictInt = Field(default=0, ge=0, le=MAX_PRIORITY)
    weight: StrictInt = Field(default=100, ge=1, le=MAX_WEIGHT)
    is_enabled: StrictBool = Field(default=True)
    timeout_ms: StrictInt = Field(default=30_000, ge=MIN_TIMEOUT_MS, le=MAX_TIMEOUT_MS)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("base_url")
    @classmethod
    def _validate_base_url(cls, value: str) -> str:
        return normalize_http_base_url(value)

    @field_validator("api_key")
    @classmethod
    def _validate_api_key_non_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("api_key must not be empty or whitespace")
        return value


class ChannelUpdateRequest(BaseModel):
    """部分更新上游渠道请求体（支持软禁用 ``is_enabled=false`` 与轮换 ``api_key``）。"""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    name: str | None = Field(default=None, min_length=1, max_length=MAX_CHANNEL_NAME_LENGTH)
    provider_type: ProviderType | None = Field(default=None)
    base_url: str | None = Field(default=None, min_length=1, max_length=MAX_BASE_URL_LENGTH + 32)
    api_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=MAX_API_KEY_LENGTH,
        repr=False,
    )
    priority: StrictInt | None = Field(default=None, ge=0, le=MAX_PRIORITY)
    weight: StrictInt | None = Field(default=None, ge=1, le=MAX_WEIGHT)
    is_enabled: StrictBool | None = Field(default=None)
    timeout_ms: StrictInt | None = Field(default=None, ge=MIN_TIMEOUT_MS, le=MAX_TIMEOUT_MS)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("base_url")
    @classmethod
    def _validate_base_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return normalize_http_base_url(value)

    @field_validator("api_key")
    @classmethod
    def _validate_api_key_non_blank(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("api_key must not be empty or whitespace")
        return value

    @model_validator(mode="after")
    def _validate_patch_fields(self) -> Self:
        if not self.model_fields_set:
            raise ValueError("At least one field must be provided for update")
        for field_name in self.model_fields_set:
            if getattr(self, field_name) is None:
                raise ValueError(f"{field_name} cannot be null")
        return self


class ChannelResponse(BaseModel):
    """上游渠道响应体（仅返回脱敏 ``api_key_masked``，永不回显明文或密文）。"""

    id: int
    name: str
    provider_type: ProviderType
    base_url: str
    api_key_masked: str
    priority: int
    weight: int
    is_enabled: bool
    timeout_ms: int
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm_model(cls, channel: UpstreamChannel, *, api_key_masked: str) -> Self:
        return cls(
            id=channel.id,
            name=channel.name,
            provider_type=ProviderType(channel.provider_type),
            base_url=channel.base_url,
            api_key_masked=api_key_masked,
            priority=channel.priority,
            weight=channel.weight,
            is_enabled=channel.is_enabled,
            timeout_ms=channel.timeout_ms,
            created_at=channel.created_at,
            updated_at=channel.updated_at,
        )


class ChannelListResponse(BaseModel):
    """上游渠道游标分页响应体。"""

    items: list[ChannelResponse]
    next_cursor: int | None
    has_more: bool


class ChannelModelItemRequest(BaseModel):
    """渠道模型映射单项输入 ``{logical_model, upstream_model}``。"""

    model_config = ConfigDict(extra="forbid")

    logical_model: str = Field(..., min_length=1, max_length=MAX_MODEL_IDENTIFIER_LENGTH)
    upstream_model: str = Field(..., min_length=1, max_length=MAX_MODEL_IDENTIFIER_LENGTH)

    @field_validator("logical_model", "upstream_model", mode="before")
    @classmethod
    def _strip_model_identifier(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("logical_model", "upstream_model")
    @classmethod
    def _validate_model_identifier(cls, value: str) -> str:
        # 与 pricing 共用公共模型名校验器（fluxgate.core.model_names）
        return validate_model_name(value)


class ChannelModelResponse(BaseModel):
    """渠道模型映射响应项。"""

    model_config = ConfigDict(from_attributes=True)

    id: int
    channel_id: int
    logical_model: str
    upstream_model: str
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm_model(cls, item: ChannelModel) -> Self:
        return cls(
            id=item.id,
            channel_id=item.channel_id,
            logical_model=item.logical_model,
            upstream_model=item.upstream_model,
            created_at=item.created_at,
            updated_at=item.updated_at,
        )


__all__ = [
    "ChannelCreateRequest",
    "ChannelListResponse",
    "ChannelModelItemRequest",
    "ChannelModelResponse",
    "ChannelResponse",
    "ChannelUpdateRequest",
    "MAX_API_KEY_LENGTH",
    "MAX_BASE_URL_LENGTH",
    "MAX_CHANNEL_MODELS_BATCH",
    "MAX_CHANNEL_NAME_LENGTH",
    "MAX_MODEL_IDENTIFIER_LENGTH",
    "MAX_PRIORITY",
    "MAX_TIMEOUT_MS",
    "MAX_WEIGHT",
    "MIN_TIMEOUT_MS",
    "ProviderType",
    "normalize_http_base_url",
]
