"""应用全局配置模块，统一从环境变量或 .env 加载（对应 DEV_SPEC 第 5、8 章）。"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    """FluxGate 运行时配置（所有配置项均来源于环境变量或 .env 文件）。"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # 核心存储连接
    mysql_dsn: str = Field(
        default="mysql+asyncmy://fluxgate:fluxgate@127.0.0.1:23306/fluxgate?charset=utf8mb4",
        description="MySQL 8.0 SQLAlchemy 异步连接串",
    )
    redis_url: str = Field(
        default="redis://127.0.0.1:26379/0",
        description="Redis 7 连接 URL（v1 单实例部署）",
    )

    # 安全与密钥配置（使用 SecretStr 防止日志或 repr 泄露明文）
    admin_bootstrap_token: SecretStr = Field(
        default=SecretStr(""),
        description="管理端首次启动引导 Token（见 DEV_SPEC 6.6 / D3）",
    )
    fernet_key: SecretStr = Field(
        default=SecretStr(""),
        description="渠道上游 API Key 对称加密主密钥（见 DEV_SPEC 6.1）",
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

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """获取进程级缓存的 Settings 单例。"""
    return Settings()
