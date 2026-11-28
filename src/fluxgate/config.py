"""应用全局配置模块，统一从环境变量或 .env 加载（对应 DEV_SPEC 第 5、6.6.1、8 章）。"""

import base64
import binascii
from functools import lru_cache
from typing import Literal, Self

from cryptography.fernet import Fernet
from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

AppEnv = Literal["dev", "test", "prod"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

# .env.example / 文档中的公开示例占位值前缀；prod 一律拒绝（防止“复制 .env 只改 APP_ENV”上线）
_PLACEHOLDER_PREFIX = "change-me"


def _is_placeholder_secret(value: str) -> bool:
    return value.strip().lower().startswith(_PLACEHOLDER_PREFIX)


def _is_all_zero_fernet_key(raw_key: str) -> bool:
    """合法 Fernet Key 解码后是否为全零 32 字节（``.env.example`` 的示例密钥）。"""
    try:
        return base64.urlsafe_b64decode(raw_key.encode("ascii")) == b"\x00" * 32
    except (UnicodeEncodeError, binascii.Error, ValueError):
        return False


def _is_valid_fernet_key(raw_key: str) -> bool:
    """校验字符串是否为合法的 32 字节 URL-safe Base64 编码 Fernet 密钥。"""
    if not raw_key or raw_key != raw_key.strip() or "+" in raw_key or "/" in raw_key:
        return False
    try:
        key_bytes = raw_key.encode("ascii")
        decoded = base64.urlsafe_b64decode(key_bytes)
        if len(decoded) != 32:
            return False
        if base64.urlsafe_b64encode(decoded) != key_bytes:
            return False
        Fernet(key_bytes)
    except (UnicodeEncodeError, binascii.Error, ValueError):
        return False
    return True


class Settings(BaseSettings):
    """FluxGate 运行时配置（所有配置项均来源于环境变量或 .env 文件）。"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        hide_input_in_errors=True,
    )

    # 运行环境：dev / test / prod（见 DEV_SPEC 6.6.1）
    app_env: AppEnv = Field(
        default="dev",
        description="应用运行环境（dev / test / prod）；prod 强制校验管理端 Token 与 Fernet 密钥",
    )

    # 核心存储连接
    mysql_dsn: str = Field(
        default="mysql+asyncmy://fluxgate:fluxgate@127.0.0.1:23306/fluxgate?charset=utf8mb4",
        description="MySQL 8.0 SQLAlchemy 异步连接串（asyncmy 驱动）",
    )
    mysql_pool_size: int = Field(
        default=10,
        ge=1,
        description="MySQL 异步连接池常驻连接数",
    )
    mysql_max_overflow: int = Field(
        default=20,
        ge=0,
        description="MySQL 异步连接池最大溢出连接数",
    )
    mysql_pool_timeout: int = Field(
        default=30,
        ge=1,
        description="MySQL 连接池获取连接超时时间（秒）",
    )
    mysql_pool_recycle: int = Field(
        default=1800,
        ge=1,
        description="MySQL 连接自动回收秒数（防止服务端 wait_timeout 断开空闲连接）",
    )
    mysql_echo: bool = Field(
        default=False,
        description="是否输出 SQLAlchemy 执行 SQL 日志（仅调试使用）",
    )

    redis_url: str = Field(
        default="redis://127.0.0.1:26379/0",
        description="Redis 7 连接 URL（v1 单实例部署）",
    )
    redis_max_connections: int = Field(
        default=50,
        ge=1,
        description="Redis 异步连接池最大连接数",
    )
    redis_socket_timeout: float = Field(
        default=5.0,
        gt=0,
        description="Redis 读写超时时间（秒）",
    )
    redis_socket_connect_timeout: float = Field(
        default=5.0,
        gt=0,
        description="Redis 建立连接超时时间（秒）",
    )

    # 安全与密钥配置（使用 SecretStr 防止日志或 repr 泄露明文）
    admin_bootstrap_token: SecretStr = Field(
        default=SecretStr(""),
        description="管理端启动引导 Token（见 DEV_SPEC 6.6.1 / D3）",
    )
    fernet_key: SecretStr = Field(
        default=SecretStr(""),
        description="渠道上游 API Key 对称加密主密钥（32 字节 URL-safe Base64，见 DEV_SPEC 6.1）",
    )

    # 上游渠道 SSRF 防护：是否允许 base_url 指向回环/私网/localhost
    # （dev/test 默认 True，prod 默认 False）；链路本地/云元数据网段
    # （169.254.0.0/16、fe80::/10）在任何环境下都被拒绝。
    allow_private_upstream_urls: bool = Field(
        default=True,
        description="是否允许渠道 base_url 使用回环/私网/localhost 主机（prod 默认 False）",
    )

    # 请求体大小上限（字节）：纯 ASGI 中间件对 Content-Length 与流式分块累计计数，超限返回 413
    max_request_body_bytes: int = Field(
        default=1024 * 1024,
        ge=1,
        description="请求体大小上限（字节，默认 1 MiB；管理端请求体足够，M2 可按需调大）",
    )

    # 数据面（/v1/*）请求体上限：chat 请求可能携带长上下文，独立于管理端的 max_request_body_bytes
    max_chat_body_bytes: int = Field(
        default=8 * 1024 * 1024,
        ge=1,
        description="数据面 /v1/* 请求体大小上限（字节，默认 8 MiB，见 DEV_SPEC 6.8）",
    )

    # 上游出站 HTTP 客户端（M2 数据面，见 DEV_SPEC 6.8）
    upstream_pool_max_connections: int = Field(
        default=1000,
        ge=1,
        description="上游 httpx 连接池最大连接数（全进程共享）",
    )
    upstream_pool_max_keepalive: int = Field(
        default=200,
        ge=0,
        description="上游 httpx 连接池最大保活（空闲）连接数",
    )
    upstream_keepalive_expiry_seconds: float = Field(
        default=30.0,
        gt=0,
        description="上游空闲保活连接的过期时间（秒）",
    )
    upstream_pool_timeout_seconds: float = Field(
        default=10.0,
        gt=0,
        description="等待上游连接池空闲连接的超时时间（秒），超时返回 503",
    )
    upstream_stream_read_timeout_seconds: float = Field(
        default=120.0,
        gt=0,
        description="流式响应中相邻两个 chunk 之间的读超时（秒，首包超时由渠道 timeout_ms 决定）",
    )
    upstream_client_write_timeout_seconds: float = Field(
        default=60.0,
        gt=0,
        description=(
            "向客户端写出流式响应的写超时（秒）；客户端慢读/半开死连接超时后按 "
            "client_disconnected 收尾并立即释放上游连接"
        ),
    )
    upstream_max_sse_line_bytes: int = Field(
        default=1024 * 1024,
        ge=1024,
        description="单条 SSE 行/单个 SSE 事件的字节上限（超限视为上游协议错误并安全结束流）",
    )
    upstream_max_response_bytes: int = Field(
        default=16 * 1024 * 1024,
        ge=1024,
        description="非流式上游响应体的字节上限（超限返回 502）",
    )

    # 可观测配置
    log_level: LogLevel = Field(
        default="INFO",
        description="全局日志级别",
    )

    # 缓存与租约 TTL 默认值（秒，对应 DEV_SPEC 第 6、7 章）
    auth_l1_ttl_seconds: int = Field(
        default=5,
        ge=1,
        description="鉴权 L1 本地缓存 TTL（秒）",
    )
    auth_l2_ttl_seconds: int = Field(
        default=1800,
        ge=1,
        description="鉴权 L2 Redis 缓存基础 TTL（秒）",
    )
    auth_null_ttl_seconds: int = Field(
        default=60,
        ge=1,
        description="鉴权防穿透空值哨兵 TTL（秒）",
    )
    concurrency_lease_ttl_seconds: int = Field(
        default=120,
        ge=1,
        description="租户并发活跃流租约过期时间（秒）",
    )
    quota_reservation_ttl_seconds: int = Field(
        default=600,
        ge=1,
        description="额度预冻结凭证 TTL（秒）",
    )

    @model_validator(mode="before")
    @classmethod
    def _default_allow_private_upstream_urls(cls, data: object) -> object:
        """未显式配置（含 compose 透传的空字符串）时：prod 默认 False，其余环境默认 True。"""
        if isinstance(data, dict) and data.get("allow_private_upstream_urls") in (None, ""):
            env = str(data.get("app_env", "dev")).strip().lower()
            data = {**data, "allow_private_upstream_urls": env != "prod"}
        return data

    @field_validator("app_env", mode="before")
    @classmethod
    def _normalize_app_env(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @model_validator(mode="after")
    def _validate_prod_security_settings(self) -> Self:
        if self.app_env != "prod":
            return self

        if not self.admin_bootstrap_token.get_secret_value().strip():
            raise ValueError("ADMIN_BOOTSTRAP_TOKEN must not be empty when APP_ENV=prod")
        if _is_placeholder_secret(self.admin_bootstrap_token.get_secret_value()):
            raise ValueError(
                "ADMIN_BOOTSTRAP_TOKEN must not be an example placeholder (change-me-*) "
                "when APP_ENV=prod"
            )

        raw_fernet = self.fernet_key.get_secret_value()
        if not raw_fernet.strip():
            raise ValueError("FERNET_KEY must not be empty when APP_ENV=prod")

        if _is_placeholder_secret(raw_fernet):
            raise ValueError(
                "FERNET_KEY must not be an example placeholder (change-me-*) when APP_ENV=prod"
            )
        if not _is_valid_fernet_key(raw_fernet):
            raise ValueError(
                "FERNET_KEY must be a valid 32-byte urlsafe-base64 encoded key when APP_ENV=prod"
            )
        if _is_all_zero_fernet_key(raw_fernet):
            raise ValueError(
                "FERNET_KEY must not be the all-zero example key from .env.example "
                "when APP_ENV=prod"
            )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """获取进程级缓存的 Settings 单例。"""
    return Settings()
