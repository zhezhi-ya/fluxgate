"""应用全局配置模块，统一从环境变量或 .env 加载（对应 DEV_SPEC 第 5、6.6.1、6.11.5、8 章）。"""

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

# M3 缓存、租约、限流与分词参数合理上界（防止 PEXPIRE 毫秒转换溢出及异常超大预估冻结）
MAX_TTL_SECONDS = 86_400 * 365  # 1 年（31,536,000 秒）
MAX_AUTH_L1_ENTRIES = 10_000_000
# 与数据面 MAX_TOKENS_LIMIT 及定价 MAX_DEFAULT_MAX_TOKENS 对齐
MAX_RATE_LIMIT_DEFAULT_TOKENS = 1_000_000
MAX_TOKENIZER_OFFLOAD_CHARS = 100_000_000

# M4 异步账务消费与对账回收 Worker 参数边界（见 DEV_SPEC 6.10.4）
MAX_BILLING_STREAM_BATCH_SIZE = 1000
MIN_BILLING_BLOCK_MS = 50
MAX_BILLING_BLOCK_MS = 60_000
MIN_BILLING_CLAIM_IDLE_MS = 100
MAX_BILLING_CLAIM_IDLE_MS = 3_600_000
MAX_BILLING_DELIVERIES = 100

# M5 加权路由、分布式三态熔断与请求日志异步批写 Worker 参数边界（见 DEV_SPEC 6.11.5）
MAX_CB_FAILURE_THRESHOLD = 10_000
MAX_ROUTER_RETRIES = 10
MAX_ROUTER_FAILOVER_TIMEOUT_SECONDS = 3600.0
MAX_LOG_WRITER_BATCH_SIZE = 2000
MIN_LOG_WRITER_FLUSH_INTERVAL_MS = 50
MAX_LOG_WRITER_FLUSH_INTERVAL_MS = 60_000
MIN_LOG_WRITER_CLAIM_IDLE_MS = 100
MAX_LOG_WRITER_CLAIM_IDLE_MS = 3_600_000
MAX_LOG_WRITER_DELIVERIES = 100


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

    # 缓存、限流与租约配置（对应 DEV_SPEC 第 6.9.1、6.9.2、7.2 章）
    auth_l1_ttl_seconds: int = Field(
        default=5,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="鉴权 L1 本地缓存 TTL（秒，一致性兜底上界）",
    )
    auth_l1_max_entries: int = Field(
        default=10000,
        ge=1,
        le=MAX_AUTH_L1_ENTRIES,
        description="鉴权 L1 本地缓存最大条目数（Key 事实与租户事实缓存各自容量上限）",
    )
    auth_l2_ttl_seconds: int = Field(
        default=1800,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="鉴权 L2 Redis 缓存基础 TTL（秒）",
    )
    auth_l2_jitter_seconds: int = Field(
        default=300,
        ge=0,
        le=MAX_TTL_SECONDS,
        description="鉴权 L2 Redis 缓存随机正抖动上限（秒，0 表示不加抖动，防缓存雪崩）",
    )
    auth_null_ttl_seconds: int = Field(
        default=60,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="鉴权防穿透空值哨兵 __NULL__ 的 TTL（秒）",
    )
    auth_fill_lock_ttl_seconds: int = Field(
        default=5,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="鉴权回源防击穿 Redis 短租约互斥锁 TTL（秒）",
    )
    auth_tombstone_ttl_seconds: int = Field(
        default=60,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="鉴权失效防旧值回填墓碑 Key 的 TTL（秒）",
    )
    concurrency_lease_ttl_seconds: int = Field(
        default=120,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="租户并发活跃流租约过期时间（秒，进程强杀后自愈上界）",
    )
    concurrency_lease_renew_interval_seconds: int = Field(
        default=30,
        ge=1,
        le=MAX_TTL_SECONDS,
        description=(
            "流式期间并发租约续租间隔（秒，必须严格小于 concurrency_lease_ttl_seconds 的一半）"
        ),
    )
    rate_limit_default_max_tokens: int = Field(
        default=1024,
        ge=1,
        le=MAX_RATE_LIMIT_DEFAULT_TOKENS,
        description="请求未显式指定 max_tokens 时用于限流 Token 预估的默认最大输出 Token 数",
    )
    rate_limit_fail_open: bool = Field(
        default=True,
        description="限流 Redis 后端不可用时的降级策略（True 放行并限频告警，False 返回 503）",
    )
    tokenizer_offload_threshold_chars: int = Field(
        default=20000,
        ge=1,
        le=MAX_TOKENIZER_OFFLOAD_CHARS,
        description="输入字符数超过该阈值时将分词估算卸载至线程池执行，避免阻塞事件循环",
    )
    quota_reservation_ttl_seconds: int = Field(
        default=600,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="额度预冻结凭证 TTL（秒）",
    )

    # M4 异步账务消费与对账回收配置（对应 DEV_SPEC 第 6.10.4 章）
    billing_stream_batch_size: int = Field(
        default=50,
        ge=1,
        le=MAX_BILLING_STREAM_BATCH_SIZE,
        description="账务 Stream 单次读取或 XAUTOCLAIM 认领的最大消息条数",
    )
    billing_block_ms: int = Field(
        default=2000,
        ge=MIN_BILLING_BLOCK_MS,
        le=MAX_BILLING_BLOCK_MS,
        description="账务消费者 XREADGROUP 阻塞等待新消息的超时时间（毫秒）",
    )
    billing_claim_idle_ms: int = Field(
        default=60000,
        ge=MIN_BILLING_CLAIM_IDLE_MS,
        le=MAX_BILLING_CLAIM_IDLE_MS,
        description="账务 Pending 消息可被 XAUTOCLAIM 接管的最小空闲时间（毫秒）",
    )
    billing_autoclaim_interval_seconds: int = Field(
        default=30,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="账务消费者运行期定期执行 XAUTOCLAIM 扫描的间隔（秒）",
    )
    billing_max_deliveries: int = Field(
        default=5,
        ge=1,
        le=MAX_BILLING_DELIVERIES,
        description="账务消息最大投递/重试次数，达到上限仍失败则转入死信队列 stream:billing_dlq",
    )
    reconciler_interval_seconds: int = Field(
        default=60,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="对账与僵尸预占回收器定时执行的周期（秒）",
    )

    # M5 加权路由、分布式三态熔断与请求日志异步批写配置（对应 DEV_SPEC 第 6.11.5 章）
    cb_window_seconds: int = Field(
        default=60,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="分布式三态熔断器 CLOSED 态失败计数滑动窗口时长（秒）",
    )
    cb_failure_threshold: int = Field(
        default=5,
        ge=1,
        le=MAX_CB_FAILURE_THRESHOLD,
        description="分布式三态熔断器滑动窗口内触发 OPEN 熔断的失败次数阈值",
    )
    cb_open_cooldown_seconds: int = Field(
        default=30,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="分布式三态熔断器 OPEN 态冷却时长（秒），到期后转入 HALF_OPEN 单探测",
    )
    router_max_retries: int = Field(
        default=2,
        ge=0,
        le=MAX_ROUTER_RETRIES,
        description="首包前跨渠道故障转移最大重试次数（0 表示禁用故障转移重试）",
    )
    router_failover_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=MAX_ROUTER_FAILOVER_TIMEOUT_SECONDS,
        description="单次请求首包前跨渠道故障转移总超时预算（秒）",
    )
    log_writer_batch_size: int = Field(
        default=200,
        ge=1,
        le=MAX_LOG_WRITER_BATCH_SIZE,
        description="请求日志批写 Worker 单批攒批条数上限",
    )
    log_writer_flush_interval_ms: int = Field(
        default=1000,
        ge=MIN_LOG_WRITER_FLUSH_INTERVAL_MS,
        le=MAX_LOG_WRITER_FLUSH_INTERVAL_MS,
        description="请求日志批写 Worker 内存缓冲最大等待刷盘间隔（毫秒）",
    )
    log_writer_claim_idle_ms: int = Field(
        default=60000,
        ge=MIN_LOG_WRITER_CLAIM_IDLE_MS,
        le=MAX_LOG_WRITER_CLAIM_IDLE_MS,
        description="请求日志 Pending 消息可被 XAUTOCLAIM 接管的最小空闲时间（毫秒）",
    )
    log_writer_autoclaim_interval_seconds: int = Field(
        default=30,
        ge=1,
        le=MAX_TTL_SECONDS,
        description="请求日志批写 Worker 运行期定期执行 XAUTOCLAIM 扫描的间隔（秒）",
    )
    log_writer_max_deliveries: int = Field(
        default=3,
        ge=1,
        le=MAX_LOG_WRITER_DELIVERIES,
        description="请求日志批次最大投递/重试次数，超过上限则告警丢弃并 XACK",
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

    @field_validator(
        "auth_l1_ttl_seconds",
        "auth_l1_max_entries",
        "auth_l2_ttl_seconds",
        "auth_l2_jitter_seconds",
        "auth_null_ttl_seconds",
        "auth_fill_lock_ttl_seconds",
        "auth_tombstone_ttl_seconds",
        "concurrency_lease_ttl_seconds",
        "concurrency_lease_renew_interval_seconds",
        "rate_limit_default_max_tokens",
        "tokenizer_offload_threshold_chars",
        "quota_reservation_ttl_seconds",
        "billing_stream_batch_size",
        "billing_block_ms",
        "billing_claim_idle_ms",
        "billing_autoclaim_interval_seconds",
        "billing_max_deliveries",
        "reconciler_interval_seconds",
        "cb_window_seconds",
        "cb_failure_threshold",
        "cb_open_cooldown_seconds",
        "router_max_retries",
        "log_writer_batch_size",
        "log_writer_flush_interval_ms",
        "log_writer_claim_idle_ms",
        "log_writer_autoclaim_interval_seconds",
        "log_writer_max_deliveries",
        mode="before",
    )
    @classmethod
    def _reject_bool_for_int_fields(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Input should be a valid integer, not a boolean")
        return value

    @field_validator(
        "redis_socket_timeout",
        "redis_socket_connect_timeout",
        "upstream_keepalive_expiry_seconds",
        "upstream_pool_timeout_seconds",
        "upstream_stream_read_timeout_seconds",
        "upstream_client_write_timeout_seconds",
        "router_failover_timeout_seconds",
        mode="before",
    )
    @classmethod
    def _reject_bool_for_float_fields(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Input should be a valid number, not a boolean")
        return value

    @model_validator(mode="after")
    def _validate_concurrency_lease_settings(self) -> Self:
        if self.concurrency_lease_renew_interval_seconds * 2 >= self.concurrency_lease_ttl_seconds:
            raise ValueError(
                "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS must be strictly less than "
                "half of CONCURRENCY_LEASE_TTL_SECONDS"
            )
        return self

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
