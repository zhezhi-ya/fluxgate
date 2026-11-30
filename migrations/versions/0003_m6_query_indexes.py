"""Add M6 composite query indexes for ledgers and request logs.

针对 M4/M5 跨模块评审识别的三类大数据量慢查询退化路径，新增 3 个 MySQL 8.0 复合索引
（对应 DEV_SPEC 6.12.1）：

1. ``quota_ledgers.idx_tenant_type_id (tenant_id ASC, change_type ASC, id DESC)``：
   消除海量 ``CONSUME`` 流水下充值水位 ``MAX(id)`` 点查与按 ``change_type`` 游标分页的全消费行扫描。
2. ``request_logs.idx_reqlog_tenant_id_id (tenant_id ASC, id DESC)``：
   消除低频租户请求日志按 ``id DESC`` 游标分页走主键逆序过滤或 ``idx_tenant_created`` 触发
   ``Using filesort`` 的退化。
3. ``request_logs.idx_reqlog_created_model (created_at ASC, model ASC)``：
   消除全局跨租户按天/按模型聚合报表在无 ``tenant_id`` 等值前缀时的 ``type=ALL`` 全表扫描。

Revision ID: 0003_m6_query_indexes
Revises: 0002_binary_identifier_collation
Create Date: 2026-11-30 18:30:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003_m6_query_indexes"
down_revision: str | None = "0002_binary_identifier_collation"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "idx_tenant_type_id",
        "quota_ledgers",
        ["tenant_id", "change_type", sa.desc("id")],
        unique=False,
    )
    op.create_index(
        "idx_reqlog_tenant_id_id",
        "request_logs",
        ["tenant_id", sa.desc("id")],
        unique=False,
    )
    op.create_index(
        "idx_reqlog_created_model",
        "request_logs",
        ["created_at", "model"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("idx_reqlog_created_model", table_name="request_logs")
    op.drop_index("idx_reqlog_tenant_id_id", table_name="request_logs")
    op.drop_index("idx_tenant_type_id", table_name="quota_ledgers")
