"""M6-任务A 单元测试：校验 QuotaLedger 与 RequestLog ORM 索引元数据及 0003 离线迁移 SQL。"""

import io
from pathlib import Path
from typing import Any, cast

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy.dialects import mysql
from sqlalchemy.schema import CreateIndex
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import UnaryExpression

from fluxgate.storage.mysql.models import QuotaLedger, RequestLog

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]


def _extract_index_spec(index: sa.Index) -> tuple[list[tuple[str, str]], bool]:
    """提取 SQLAlchemy Index 的 (列名, 排序方向 ASC/DESC) 列表与 unique 标志。"""
    columns_with_dir: list[tuple[str, str]] = []
    for expr in index.expressions:
        if isinstance(expr, UnaryExpression):
            col_name = getattr(expr.element, "name", str(expr.element))
            if expr.modifier is operators.desc_op:
                direction = "DESC"
            elif expr.modifier is operators.asc_op:
                direction = "ASC"
            else:  # pragma: no cover - 防御未知修饰符
                raise AssertionError(f"Unexpected index expression modifier: {expr.modifier!r}")
            columns_with_dir.append((str(col_name), direction))
        else:
            col_name = getattr(expr, "name", str(expr))
            columns_with_dir.append((str(col_name), "ASC"))
    return columns_with_dir, bool(index.unique)


def _table_of(model: type[QuotaLedger] | type[RequestLog]) -> sa.Table:
    return cast(sa.Table, model.__table__)


def _indexes_by_name(model: type[QuotaLedger] | type[RequestLog]) -> dict[str, sa.Index]:
    table = _table_of(model)
    return {str(idx.name): idx for idx in table.indexes if idx.name is not None}


def test_quota_ledger_orm_indexes_match_m6_spec() -> None:
    """QuotaLedger.__table__.indexes 必须精确包含 idx_tenant_id_id 与 idx_tenant_type_id。"""
    indexes = _indexes_by_name(QuotaLedger)
    assert set(indexes) == {"idx_tenant_id_id", "idx_tenant_type_id"}

    assert _extract_index_spec(indexes["idx_tenant_id_id"]) == (
        [("tenant_id", "ASC"), ("id", "DESC")],
        False,
    )
    assert _extract_index_spec(indexes["idx_tenant_type_id"]) == (
        [("tenant_id", "ASC"), ("change_type", "ASC"), ("id", "DESC")],
        False,
    )

    unique_names = {
        uc.name: [c.name for c in uc.columns]
        for uc in _table_of(QuotaLedger).constraints
        if isinstance(uc, sa.UniqueConstraint)
    }
    assert unique_names == {"uk_request_id": ["request_id"]}

    compiled = str(CreateIndex(indexes["idx_tenant_type_id"]).compile(dialect=mysql.dialect()))
    assert compiled == (
        "CREATE INDEX idx_tenant_type_id ON quota_ledgers (tenant_id, change_type, id DESC)"
    )


def test_request_log_orm_indexes_match_m6_spec() -> None:
    """RequestLog.__table__.indexes 必须精确包含既有 2 个索引与 0003 新增的 2 个复合索引。"""
    indexes = _indexes_by_name(RequestLog)
    assert set(indexes) == {
        "idx_tenant_created",
        "idx_request_id",
        "idx_reqlog_tenant_id_id",
        "idx_reqlog_created_model",
    }

    assert _extract_index_spec(indexes["idx_tenant_created"]) == (
        [("tenant_id", "ASC"), ("created_at", "DESC")],
        False,
    )
    assert _extract_index_spec(indexes["idx_request_id"]) == (
        [("request_id", "ASC")],
        False,
    )
    assert _extract_index_spec(indexes["idx_reqlog_tenant_id_id"]) == (
        [("tenant_id", "ASC"), ("id", "DESC")],
        False,
    )
    assert _extract_index_spec(indexes["idx_reqlog_created_model"]) == (
        [("created_at", "ASC"), ("model", "ASC")],
        False,
    )

    ddl_tenant_id_id = str(
        CreateIndex(indexes["idx_reqlog_tenant_id_id"]).compile(dialect=mysql.dialect())
    )
    ddl_created_model = str(
        CreateIndex(indexes["idx_reqlog_created_model"]).compile(dialect=mysql.dialect())
    )
    assert ddl_tenant_id_id == (
        "CREATE INDEX idx_reqlog_tenant_id_id ON request_logs (tenant_id, id DESC)"
    )
    assert ddl_created_model == (
        "CREATE INDEX idx_reqlog_created_model ON request_logs (created_at, model)"
    )


def test_migration_0003_offline_upgrade_and_downgrade_sql() -> None:
    """离线编译 0002 <-> 0003 迁移，确认 CREATE INDEX / DROP INDEX 顺序与降序语法精确无误。"""
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))

    up_buf = io.StringIO()
    cfg.output_buffer = up_buf
    command.upgrade(cfg, "0002_binary_identifier_collation:0003_m6_query_indexes", sql=True)
    up_sql = up_buf.getvalue()

    assert (
        "CREATE INDEX idx_tenant_type_id ON quota_ledgers (tenant_id, change_type, id DESC) "
        "ALGORITHM=INPLACE LOCK=NONE" in up_sql
    )
    assert (
        "CREATE INDEX idx_reqlog_tenant_id_id ON request_logs (tenant_id, id DESC) "
        "ALGORITHM=INPLACE LOCK=NONE" in up_sql
    )
    assert (
        "CREATE INDEX idx_reqlog_created_model ON request_logs (created_at, model) "
        "ALGORITHM=INPLACE LOCK=NONE" in up_sql
    )

    down_buf = io.StringIO()
    cfg.output_buffer = down_buf
    command.downgrade(cfg, "0003_m6_query_indexes:0002_binary_identifier_collation", sql=True)
    down_sql = down_buf.getvalue()

    pos_created_model = down_sql.index("DROP INDEX idx_reqlog_created_model ON request_logs")
    pos_tenant_id_id = down_sql.index("DROP INDEX idx_reqlog_tenant_id_id ON request_logs")
    pos_ledger_type = down_sql.index("DROP INDEX idx_tenant_type_id ON quota_ledgers")
    assert pos_created_model < pos_tenant_id_id < pos_ledger_type


def _load_explain_audit_module() -> object:
    import importlib.util
    import sys

    script_path = REPO_ROOT / "scripts" / "explain_audit.py"
    spec = importlib.util.spec_from_file_location("explain_audit_mod", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_parse_explain_analyze_supports_decimal_and_scientific_notation() -> None:
    """校验 scripts/explain_audit.py 的 EXPLAIN ANALYZE 解析兼容普通小数与科学计数法耗时。"""
    mod: Any = _load_explain_audit_module()
    parse_explain_analyze = mod.parse_explain_analyze

    tree_text = (
        "-> Limit: 21 row(s)  (cost=15.2 rows=21) (actual time=0.0412..0.0685 rows=21 loops=1)\n"
        "    -> Index range scan on quota_ledgers using idx_tenant_type_id  "
        "(cost=15.2 rows=60000) (actual time=0.0400..0.0660 rows=60000 loops=1)\n"
    )
    parsed = parse_explain_analyze(tree_text)
    assert parsed.actual_first_ms == pytest.approx(0.0412)
    assert parsed.actual_ms == pytest.approx(0.0685)
    assert parsed.actual_rows == 21
    assert parsed.actual_loops == 1
    assert parsed.max_rows_examined == 60000

    sci_text = (
        "-> Rows fetched before execution  (cost=0..0 rows=1) "
        "(actual time=100e-6..300e-6 rows=1 loops=1)\n"
    )
    sci_parsed = parse_explain_analyze(sci_text)
    assert sci_parsed.actual_ms == pytest.approx(0.0003)
    assert sci_parsed.actual_rows == 1
