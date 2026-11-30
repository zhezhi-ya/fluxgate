"""MySQL 8.0 核心 7 张表 SQLAlchemy 2.0 ORM 模型定义（对应 DEV_SPEC 第 6.6.1、7.1 章）。

工程约定：
- 所有金额单位均为整数微元（BIGINT，1 元 = 1,000,000 微元），列名以 ``_micros`` 结尾。
- 所有时间统一为带 ``UTC`` 时区的 ``datetime``（底层存储为 MySQL ``DATETIME(6)`` UTC）。
- ``tenants.version`` 仅用于管理端并发更新租户资料的乐观锁校验，不在 ORM 层开启自动版本递增，
  以确保异步账务 Worker 与充值的原子增量 SQL 不受影响。
- 所有表统一使用 ``InnoDB`` 引擎与 ``utf8mb4`` 字符集。
- 标识符列（``request_id``、模型名、``key_hash``）一律使用二进制排序规则（大小写敏感），
  与 Redis Key 语义一致（迁移 ``0002_binary_identifier_collation``，DEV_SPEC 9 章强约束 7）；
  其余文本列沿用表级 ``utf8mb4_unicode_ci``。
"""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import BigInteger, Boolean, DateTime, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects import mysql
from sqlalchemy.engine import Dialect
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import TypeDecorator


def utcnow() -> datetime:
    """返回当前 UTC 时间（带 tzinfo=UTC）。"""
    return datetime.now(UTC)


class UTCDateTime(TypeDecorator[datetime]):
    """确保存取 MySQL DATETIME(6) 时始终归一化并还原为 UTC aware datetime。"""

    impl = DateTime().with_variant(mysql.DATETIME(fsp=6), "mysql")
    cache_ok = True

    def process_bind_param(self, value: datetime | None, _dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value
        return value.astimezone(UTC).replace(tzinfo=None)

    def process_result_value(self, value: datetime | None, _dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


class TenantStatus(StrEnum):
    """租户状态常量。"""

    ACTIVE = "active"
    SUSPENDED = "suspended"


class LedgerChangeType(StrEnum):
    """资金流水变动类型（见 DEV_SPEC 7.1，净额结算不含 REFUND）。"""

    RECHARGE = "RECHARGE"
    CONSUME = "CONSUME"
    ADJUST = "ADJUST"


class UsageSource(StrEnum):
    """Token 用量统计来源（见 DEV_SPEC 6.3）。"""

    UPSTREAM = "upstream"
    ESTIMATED = "estimated"
    NONE = "none"


# 标识符列：大小写敏感的二进制排序规则
BINARY_COLLATION = "utf8mb4_bin"


def _binary_identifier(length: int) -> sa.String:
    """大小写敏感（utf8mb4_bin）的 VARCHAR 标识符列类型。"""
    return sa.String(length, collation=BINARY_COLLATION)


def _hash_hex_char(length: int) -> sa.CHAR:
    """十六进制摘要列类型：MySQL 下为 ``CHAR(n) CHARACTER SET ascii COLLATE ascii_bin``。"""
    return sa.CHAR(length).with_variant(
        mysql.CHAR(length, charset="ascii", collation="ascii_bin"), "mysql"
    )


_MYSQL_TABLE_KWARGS: dict[str, Any] = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_unicode_ci",
}


class Base(DeclarativeBase):
    """FluxGate SQLAlchemy 2.0 声明式 ORM 基类。"""


class Tenant(Base):
    """租户与资金账户表（tenants）。"""

    __tablename__ = "tenants"
    __table_args__ = (_MYSQL_TABLE_KWARGS,)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    balance_micros: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    total_recharged_micros: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    concurrency_limit: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=10,
        server_default=sa.text("10"),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TenantStatus.ACTIVE.value,
        server_default=sa.text("'active'"),
    )
    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default=sa.text("1"),
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        onupdate=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )


class ApiKey(Base):
    """租户 API 密钥与限流策略表（api_keys）。"""

    __tablename__ = "api_keys"
    __table_args__ = (
        UniqueConstraint("key_hash", name="uk_key_hash"),
        Index("idx_tenant_id", "tenant_id"),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    tenant_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    key_prefix: Mapped[str] = mapped_column(String(16), nullable=False)
    key_hash: Mapped[str] = mapped_column(_hash_hex_char(64), nullable=False)
    rpm_limit: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=60,
        server_default=sa.text("60"),
    )
    tpm_limit: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=100000,
        server_default=sa.text("100000"),
    )
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=sa.text("1"),
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        onupdate=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )


class UpstreamChannel(Base):
    """上游模型供应商渠道配置表（upstream_channels）。"""

    __tablename__ = "upstream_channels"
    __table_args__ = (
        Index("idx_is_enabled_priority", "is_enabled", "priority"),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    provider_type: Mapped[str] = mapped_column(String(64), nullable=False)
    base_url: Mapped[str] = mapped_column(String(512), nullable=False)
    api_key_enc: Mapped[str] = mapped_column(Text, nullable=False)
    priority: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    weight: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=100,
        server_default=sa.text("100"),
    )
    is_enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=sa.text("1"),
    )
    timeout_ms: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=30000,
        server_default=sa.text("30000"),
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        onupdate=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )


class ChannelModel(Base):
    """渠道与逻辑模型名映射表（channel_models）。"""

    __tablename__ = "channel_models"
    __table_args__ = (
        UniqueConstraint("channel_id", "logical_model", name="uk_channel_logical_model"),
        Index("idx_logical_model", "logical_model"),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    logical_model: Mapped[str] = mapped_column(_binary_identifier(128), nullable=False)
    upstream_model: Mapped[str] = mapped_column(_binary_identifier(128), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        onupdate=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )


class ModelPricing(Base):
    """模型计费单价配置表（model_pricings，单价为每百万 Token 微元数）。"""

    __tablename__ = "model_pricings"
    __table_args__ = (
        UniqueConstraint("model_name", name="uk_model_name"),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    model_name: Mapped[str] = mapped_column(_binary_identifier(128), nullable=False)
    input_micros_per_1m: Mapped[int] = mapped_column(BigInteger, nullable=False)
    output_micros_per_1m: Mapped[int] = mapped_column(BigInteger, nullable=False)
    default_max_tokens: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=4096,
        server_default=sa.text("4096"),
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        onupdate=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )


class QuotaLedger(Base):
    """资金变动审计流水表（quota_ledgers，只追加不修改，request_id 唯一幂等）。"""

    __tablename__ = "quota_ledgers"
    __table_args__ = (
        UniqueConstraint("request_id", name="uk_request_id"),
        Index("idx_tenant_id_id", "tenant_id", sa.desc("id")),
        Index("idx_tenant_type_id", "tenant_id", "change_type", sa.desc("id")),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    request_id: Mapped[str] = mapped_column(_binary_identifier(191), nullable=False)
    tenant_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    change_type: Mapped[str] = mapped_column(String(32), nullable=False)
    amount_micros: Mapped[int] = mapped_column(BigInteger, nullable=False)
    balance_after_micros: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )


class RequestLog(Base):
    """请求调用审计日志表（request_logs，只追加不修改）。"""

    __tablename__ = "request_logs"
    __table_args__ = (
        Index("idx_tenant_created", "tenant_id", sa.desc("created_at")),
        Index("idx_request_id", "request_id"),
        Index("idx_reqlog_tenant_id_id", "tenant_id", sa.desc("id")),
        Index("idx_reqlog_created_model", "created_at", "model"),
        _MYSQL_TABLE_KWARGS,
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    request_id: Mapped[str] = mapped_column(_binary_identifier(191), nullable=False)
    tenant_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    api_key_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    model: Mapped[str] = mapped_column(_binary_identifier(128), nullable=False)
    channel_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    prompt_tokens: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    completion_tokens: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    usage_source: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=UsageSource.UPSTREAM.value,
        server_default=sa.text("'upstream'"),
    )
    cost_micros: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    ttft_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    latency_ms: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    is_stream: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=sa.text("0"),
    )
    fallback_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=sa.text("0"),
    )
    status_code: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        nullable=False,
        default=utcnow,
        server_default=sa.text("CURRENT_TIMESTAMP(6)"),
    )
