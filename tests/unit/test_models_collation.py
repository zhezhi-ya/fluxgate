"""models.py 与迁移 0002 的二进制排序规则声明保持一致（避免 Alembic autogenerate 漂移）。"""

import pytest
from sqlalchemy.dialects import mysql
from sqlalchemy.schema import CreateTable

from fluxgate.storage.mysql.models import (
    ApiKey,
    ChannelModel,
    ModelPricing,
    QuotaLedger,
    RequestLog,
    Tenant,
    UsageSource,
)

pytestmark = pytest.mark.unit


def _ddl(model: type) -> str:
    table = model.__table__  # type: ignore[attr-defined]
    return str(CreateTable(table).compile(dialect=mysql.dialect()))


@pytest.mark.parametrize(
    ("model", "column", "length"),
    [
        (QuotaLedger, "request_id", 191),
        (RequestLog, "request_id", 191),
        (RequestLog, "model", 128),
        (ModelPricing, "model_name", 128),
        (ChannelModel, "logical_model", 128),
        (ChannelModel, "upstream_model", 128),
    ],
)
def test_identifier_columns_are_utf8mb4_bin(model: type, column: str, length: int) -> None:
    assert f"{column} VARCHAR({length}) COLLATE utf8mb4_bin NOT NULL" in _ddl(model)


def test_key_hash_is_ascii_bin() -> None:
    assert "key_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL" in _ddl(ApiKey)


def test_non_identifier_text_columns_keep_table_collation() -> None:
    assert "COLLATE utf8mb4_bin" not in _ddl(Tenant).split("PRIMARY KEY")[0]


def test_usage_source_enum_includes_none_for_pre_first_byte_failures() -> None:
    assert UsageSource.NONE.value == "none"
    assert UsageSource("none") is UsageSource.NONE
    assert {member.value for member in UsageSource} == {"upstream", "estimated", "none"}
