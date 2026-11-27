"""Make identifier columns binary (case-sensitive) collated.

M1 评审【严重-1】：``request_id`` / 模型名等标识符此前继承表级 ``utf8mb4_unicode_ci``
（大小写不敏感），
导致 ``Order-Abc`` 与 ``Order-abc`` 两笔独立充值被 ``uk_request_id`` 误判为重复，且与 Redis Key
导致 ``Order-Abc`` 与 ``Order-abc`` 两笔独立充值被 ``uk_request_id`` 误判为重复，且与 Redis Key
（二进制、大小写敏感）语义不一致。本迁移将下列列改为二进制排序规则（DEV_SPEC 9 章强约束 7）：

- ``quota_ledgers.request_id``、``request_logs.request_id``  -> ``utf8mb4_bin``
- ``model_pricings.model_name``、``channel_models.logical_model``/``upstream_model``、
  ``request_logs.model``                                      -> ``utf8mb4_bin``
- ``api_keys.key_hash``（64 位小写 hex）                       -> ``ascii`` + ``ascii_bin``

``ALTER TABLE ... MODIFY`` 会自动重建依赖这些列的索引（``uk_*``、``idx_logical_model``、
``idx_request_id``）；与这些列无关的降序索引（``idx_tenant_id_id``、``idx_tenant_created``）
不受影响。

降级说明：回退为 ``utf8mb4_unicode_ci`` 后唯一键重新大小写不敏感；若库中已存在仅大小写不同的
标识符（例如 ``Order-Abc`` 与 ``Order-abc`` 两笔流水），降级会因唯一键冲突而失败（fail-loud，
绝不静默合并资金流水），需人工处理后再降级。

Revision ID: 0002_binary_identifier_collation
Revises: 0001_initial
Create Date: 2026-11-27 21:00:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

# revision identifiers, used by Alembic.
revision: str = "0002_binary_identifier_collation"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_BIN = "utf8mb4_bin"
_CI = "utf8mb4_unicode_ci"


def _varchar(length: int, collation: str) -> sa.types.TypeEngine[str]:
    return mysql.VARCHAR(length, charset="utf8mb4", collation=collation)


# (表, 列, 长度)：改为 utf8mb4_bin 的 VARCHAR 标识符列
_BINARY_VARCHAR_COLUMNS: tuple[tuple[str, str, int], ...] = (
    ("quota_ledgers", "request_id", 191),
    ("request_logs", "request_id", 191),
    ("request_logs", "model", 128),
    ("model_pricings", "model_name", 128),
    ("channel_models", "logical_model", 128),
    ("channel_models", "upstream_model", 128),
)


def upgrade() -> None:
    for table, column, length in _BINARY_VARCHAR_COLUMNS:
        op.alter_column(
            table,
            column,
            existing_type=_varchar(length, _CI),
            type_=_varchar(length, _BIN),
            existing_nullable=False,
        )
    op.alter_column(
        "api_keys",
        "key_hash",
        existing_type=mysql.CHAR(64, charset="utf8mb4", collation=_CI),
        type_=mysql.CHAR(64, charset="ascii", collation="ascii_bin"),
        existing_nullable=False,
    )


def downgrade() -> None:
    op.alter_column(
        "api_keys",
        "key_hash",
        existing_type=mysql.CHAR(64, charset="ascii", collation="ascii_bin"),
        type_=mysql.CHAR(64, charset="utf8mb4", collation=_CI),
        existing_nullable=False,
    )
    for table, column, length in reversed(_BINARY_VARCHAR_COLUMNS):
        op.alter_column(
            table,
            column,
            existing_type=_varchar(length, _BIN),
            type_=_varchar(length, _CI),
            existing_nullable=False,
        )
