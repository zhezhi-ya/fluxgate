"""M1 存储与基础设施真实 MySQL 8.0 + Redis 7 集成测试。

覆盖验收项：
1. Alembic ``upgrade head`` → 校验 7 张表、字符集、字段与索引 → ``downgrade base``。
2. ``/readyz`` 在真实 MySQL 与 Redis 就绪时返回 200（验证 decode_responses=True）。
3. ``quota_ledgers.request_id`` 重复插入触发数据库唯一键冲突（``IntegrityError``）。
"""

from collections.abc import AsyncIterator
from datetime import UTC

import httpx
import pytest
from sqlalchemy import inspect as sa_inspect
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

from fluxgate.config import get_settings
from fluxgate.main import create_app
from fluxgate.storage.mysql.models import (
    LedgerChangeType,
    QuotaLedger,
    Tenant,
)
from fluxgate.storage.mysql.repositories.base import BaseRepository
from fluxgate.storage.mysql.session import create_mysql_engine, create_sessionmaker
from itest_support import run_alembic

pytestmark = pytest.mark.integration

EXPECTED_TABLES: set[str] = {
    "tenants",
    "api_keys",
    "upstream_channels",
    "channel_models",
    "model_pricings",
    "quota_ledgers",
    "request_logs",
}


@pytest.fixture
async def migrated_db() -> AsyncIterator[None]:
    """从空库重新迁移到 head 供迁移专项用例使用；结束后重建并保持在 head（不遗留脏数据）。"""
    run_alembic("downgrade", "base")
    run_alembic("upgrade", "head")
    try:
        yield
    finally:
        run_alembic("downgrade", "base")
        run_alembic("upgrade", "head")


def _inspect_schema(sync_conn: Connection) -> dict[str, object]:
    inspector = sa_inspect(sync_conn)
    tables = set(inspector.get_table_names())
    columns_by_table = {
        tbl: {col["name"]: col for col in inspector.get_columns(tbl)}
        for tbl in tables
        if tbl in EXPECTED_TABLES
    }
    uniques_by_table = {
        tbl: {u["name"]: u["column_names"] for u in inspector.get_unique_constraints(tbl)}
        for tbl in tables
        if tbl in EXPECTED_TABLES
    }
    indexes_by_table = {
        tbl: {idx["name"]: idx for idx in inspector.get_indexes(tbl)}
        for tbl in tables
        if tbl in EXPECTED_TABLES
    }
    return {
        "tables": tables,
        "columns": columns_by_table,
        "uniques": uniques_by_table,
        "indexes": indexes_by_table,
    }


async def test_alembic_upgrade_inspect_7_tables_indexes_and_downgrade() -> None:
    """完整验证 alembic upgrade head → 7 张表与索引/唯一键/字符集 → downgrade base。"""
    run_alembic("downgrade", "base")
    run_alembic("upgrade", "head")

    engine = create_mysql_engine(get_settings())
    try:
        async with engine.connect() as conn:
            schema_info = await conn.run_sync(_inspect_schema)
            tables = schema_info["tables"]
            assert isinstance(tables, set)
            assert EXPECTED_TABLES.issubset(tables)

            columns = schema_info["columns"]
            assert isinstance(columns, dict)
            # 所有 7 张表包含 created_at；5 张可变表包含 updated_at；2 张追加表不含 updated_at
            for tbl in EXPECTED_TABLES:
                assert "created_at" in columns[tbl], f"{tbl} missing created_at"
            for mutable_tbl in (
                "tenants",
                "api_keys",
                "upstream_channels",
                "channel_models",
                "model_pricings",
            ):
                assert "updated_at" in columns[mutable_tbl], f"{mutable_tbl} missing updated_at"
            for append_only_tbl in ("quota_ledgers", "request_logs"):
                assert "updated_at" not in columns[append_only_tbl]

            # 补充字段核验
            assert "version" in columns["tenants"]
            assert "concurrency_limit" in columns["tenants"]
            assert "name" in columns["api_keys"]

            # 关键唯一约束与索引核验
            uniques = schema_info["uniques"]
            indexes = schema_info["indexes"]
            assert isinstance(uniques, dict)
            assert isinstance(indexes, dict)

            assert uniques["api_keys"].get("uk_key_hash") == ["key_hash"]
            assert "idx_tenant_id" in indexes["api_keys"]

            assert uniques["channel_models"].get("uk_channel_logical_model") == [
                "channel_id",
                "logical_model",
            ]
            assert uniques["model_pricings"].get("uk_model_name") == ["model_name"]

            assert uniques["quota_ledgers"].get("uk_request_id") == ["request_id"]
            assert "idx_tenant_id_id" in indexes["quota_ledgers"]
            assert "idx_tenant_created" in indexes["request_logs"]

            # 验证 MySQL 8.0 真实降序索引 (tenant_id ASC, id DESC) 与 utf8mb4 字符集
            idx_rows = (
                await conn.execute(
                    text(
                        "SELECT Column_name, Collation FROM information_schema.STATISTICS "
                        "WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = 'quota_ledgers' "
                        "AND INDEX_NAME = 'idx_tenant_id_id' "
                        "ORDER BY SEQ_IN_INDEX"
                    )
                )
            ).all()
            assert [(row[0], row[1]) for row in idx_rows] == [
                ("tenant_id", "A"),
                ("id", "D"),
            ]

            collations = (
                await conn.execute(
                    text(
                        "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES "
                        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ("
                        "'tenants','api_keys','upstream_channels','channel_models',"
                        "'model_pricings','quota_ledgers','request_logs')"
                    )
                )
            ).all()
            assert len(collations) == 7
            for tbl_name, tbl_collation in collations:
                assert str(tbl_collation).startswith("utf8mb4"), f"{tbl_name}: {tbl_collation}"

        # 执行 downgrade base 并确认 7 张业务表已全部移除
        run_alembic("downgrade", "base")
        async with engine.connect() as conn:
            remaining = await conn.run_sync(lambda sc: set(sa_inspect(sc).get_table_names()))
            assert EXPECTED_TABLES.isdisjoint(remaining)
    finally:
        await engine.dispose()
        # 专项迁移测试结束后必须恢复到 head，避免后续业务用例/开发库缺表
        run_alembic("upgrade", "head")


async def test_readyz_200_with_live_lifespan() -> None:
    """在真实 MySQL 与 Redis 运行时启动应用 lifespan，GET /readyz 应返回 200。"""
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as ac:
            resp = await ac.get("/readyz")
            assert resp.status_code == 200
            assert resp.json() == {
                "status": "ok",
                "checks": {"mysql": "ok", "redis": "ok"},
            }

            # 验证 app.state.redis 的 decode_responses=True 行为并清理测试键
            redis_client = app.state.redis
            test_key = "test:m1:decode_probe"
            try:
                await redis_client.set(test_key, "fluxgate-utf8", ex=30)
                val = await redis_client.get(test_key)
                assert isinstance(val, str)
                assert val == "fluxgate-utf8"
            finally:
                await redis_client.delete(test_key)


async def test_quota_ledgers_duplicate_request_id_conflict_and_cursor_repo(
    migrated_db: None,
) -> None:
    """验证 quota_ledgers.request_id 唯一键防重冲突，以及真实 MySQL 上的游标分页。"""
    engine = create_mysql_engine(get_settings())
    session_factory = create_sessionmaker(engine)
    try:
        async with session_factory() as session:
            first_ledger = QuotaLedger(
                request_id="recharge:1:idem-key-001",
                tenant_id=1,
                change_type=LedgerChangeType.RECHARGE.value,
                amount_micros=5_000_000,
                balance_after_micros=5_000_000,
            )
            session.add(first_ledger)
            await session.commit()
            await session.refresh(first_ledger)
            assert first_ledger.created_at.tzinfo == UTC

        # 第二次插入相同 request_id 必须触发唯一键 IntegrityError
        async with session_factory() as session:
            duplicate_ledger = QuotaLedger(
                request_id="recharge:1:idem-key-001",
                tenant_id=1,
                change_type=LedgerChangeType.RECHARGE.value,
                amount_micros=5_000_000,
                balance_after_micros=10_000_000,
            )
            session.add(duplicate_ledger)
            with pytest.raises(IntegrityError):
                await session.commit()
            await session.rollback()

        # 验证真实 MySQL 上 BaseRepository 游标分页顺序与 next_cursor
        async with session_factory() as session:
            repo = BaseRepository(session, Tenant)
            for idx in range(5):
                await repo.add(Tenant(name=f"tenant-{idx}"), flush=True)
            await session.commit()

            page1 = await repo.list_by_cursor(limit=2)
            assert len(page1.items) == 2
            assert page1.items[0].id > page1.items[1].id
            assert page1.has_more is True
            assert page1.next_cursor == page1.items[-1].id

            page2 = await repo.list_by_cursor(limit=2, cursor=page1.next_cursor)
            assert len(page2.items) == 2
            assert page2.items[0].id < page1.items[-1].id
            assert page2.has_more is True

            page3 = await repo.list_by_cursor(limit=2, cursor=page2.next_cursor)
            assert len(page3.items) == 1
            assert page3.has_more is False
            assert page3.next_cursor is None
    finally:
        await engine.dispose()


# --------------------------------------------------------------------------- 0002 迁移专项
BINARY_VARCHAR_COLUMNS: dict[tuple[str, str], str] = {
    ("quota_ledgers", "request_id"): "utf8mb4_bin",
    ("request_logs", "request_id"): "utf8mb4_bin",
    ("request_logs", "model"): "utf8mb4_bin",
    ("model_pricings", "model_name"): "utf8mb4_bin",
    ("channel_models", "logical_model"): "utf8mb4_bin",
    ("channel_models", "upstream_model"): "utf8mb4_bin",
}
KEY_HASH_COLUMN = ("api_keys", "key_hash")

# (表, 索引名) -> [(列, 排序方向 A/D)]，以及是否唯一；两个版本间必须完全一致
EXPECTED_INDEXES: dict[tuple[str, str], tuple[list[tuple[str, str]], bool]] = {
    ("quota_ledgers", "uk_request_id"): ([("request_id", "A")], True),
    ("quota_ledgers", "idx_tenant_id_id"): ([("tenant_id", "A"), ("id", "D")], False),
    ("request_logs", "idx_tenant_created"): ([("tenant_id", "A"), ("created_at", "D")], False),
    ("request_logs", "idx_request_id"): ([("request_id", "A")], False),
    ("model_pricings", "uk_model_name"): ([("model_name", "A")], True),
    ("channel_models", "uk_channel_logical_model"): (
        [("channel_id", "A"), ("logical_model", "A")],
        True,
    ),
    ("channel_models", "idx_logical_model"): ([("logical_model", "A")], False),
    ("api_keys", "uk_key_hash"): ([("key_hash", "A")], True),
    ("api_keys", "idx_tenant_id"): ([("tenant_id", "A")], False),
}


async def _fetch_column_collations() -> dict[tuple[str, str], tuple[str, str]]:
    engine = create_mysql_engine(get_settings())
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        "SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME "
                        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
                        "AND COLLATION_NAME IS NOT NULL"
                    )
                )
            ).all()
    finally:
        await engine.dispose()
    return {(r[0], r[1]): (r[2], r[3]) for r in rows}


async def _fetch_indexes() -> dict[tuple[str, str], tuple[list[tuple[str, str]], bool]]:
    engine = create_mysql_engine(get_settings())
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        "SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, COLLATION, NON_UNIQUE "
                        "FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() "
                        "ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
                    )
                )
            ).all()
    finally:
        await engine.dispose()
    result: dict[tuple[str, str], tuple[list[tuple[str, str]], bool]] = {}
    for table, index, column, direction, non_unique in rows:
        cols, _ = result.setdefault((table, index), ([], not int(non_unique)))
        cols.append((column, direction))
    return result


async def _assert_schema_state(*, binary: bool) -> None:
    collations = await _fetch_column_collations()
    for key, bin_collation in BINARY_VARCHAR_COLUMNS.items():
        expected = ("utf8mb4", bin_collation if binary else "utf8mb4_unicode_ci")
        assert collations[key] == expected, key
    expected_hash = ("ascii", "ascii_bin") if binary else ("utf8mb4", "utf8mb4_unicode_ci")
    assert collations[KEY_HASH_COLUMN] == expected_hash
    # 非标识符列不受影响
    assert collations[("tenants", "name")] == ("utf8mb4", "utf8mb4_unicode_ci")

    indexes = await _fetch_indexes()
    for key, expected_index in EXPECTED_INDEXES.items():
        assert indexes.get(key) == expected_index, key


async def test_migration_0002_upgrade_downgrade_round_trip_on_real_mysql() -> None:
    """0001 -> 0002 -> 0001 -> 0002：排序规则切换、数据保留、唯一/降序索引不丢；结束停在 head。"""
    engine = create_mysql_engine(get_settings())
    try:
        run_alembic("downgrade", "base")
        run_alembic("upgrade", "0001_initial")
        await _assert_schema_state(binary=False)

        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO quota_ledgers (request_id, tenant_id, change_type, "
                    "amount_micros, balance_after_micros) VALUES ('recharge:1:Keep', 1, "
                    "'RECHARGE', 5, 5)"
                )
            )
            await conn.execute(
                text(
                    "INSERT INTO api_keys (tenant_id, name, key_prefix, key_hash) "
                    "VALUES (1, 'k', 'fg-abcdef', :h)"
                ),
                {"h": "ab" * 32},
            )

        run_alembic("upgrade", "head")
        await _assert_schema_state(binary=True)
        async with engine.connect() as conn:
            kept = (
                await conn.execute(
                    text(
                        "SELECT request_id FROM quota_ledgers WHERE request_id = 'recharge:1:Keep'"
                    )
                )
            ).all()
            # 二进制排序规则下大小写不同即不同
            miss = (
                await conn.execute(
                    text(
                        "SELECT request_id FROM quota_ledgers WHERE request_id = 'recharge:1:keep'"
                    )
                )
            ).all()
        assert len(kept) == 1 and miss == []

        run_alembic("downgrade", "0001_initial")
        await _assert_schema_state(binary=False)
        run_alembic("upgrade", "head")
        await _assert_schema_state(binary=True)
    finally:
        await engine.dispose()
        run_alembic("downgrade", "base")
        run_alembic("upgrade", "head")
