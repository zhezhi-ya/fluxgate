"""M6-任务A 真实 MySQL 8.0 集成测试：0003 复合索引迁移、EXPLAIN 断言与审计脚本验收。

覆盖验收项：
1. ``0002 -> 0003 -> 0002 -> 0003`` 往返无损，``information_schema.STATISTICS`` 中 3 个新索引
   的列顺序与升降序（``A`` / ``D``）及非唯一属性精确匹配，既有数据与二进制排序规则不受影响；
2. 灌入数千条多租户倾斜数据并 ``ANALYZE TABLE`` 后，真实 MySQL 8.0 ``EXPLAIN``（含 ``FORMAT=JSON``）
   验证 Q1~Q4 分别精准命中 ``idx_tenant_type_id``、``idx_reqlog_tenant_id_id``、
   ``idx_reqlog_created_model``，无全表扫描 ``type=ALL``，表扫描层无 ``Using filesort``；
3. 子进程真实调用 ``scripts/explain_audit.py --rows 2000 --output <tmp_path>/explain.json``（并覆盖
   非空库拒绝保护断言），验证输出 JSON 完整性且运行结束后业务表清空、迁移停留在 ``head``。
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import text

from fluxgate.config import get_settings
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine
from itest_support import BUSINESS_TABLES, run_alembic

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
AUDIT_SCRIPT = REPO_ROOT / "scripts" / "explain_audit.py"

REV_BEFORE = "0002_binary_identifier_collation"
REV_AFTER = "0003_m6_query_indexes"


def _load_audit_module() -> Any:
    spec = importlib.util.spec_from_file_location("explain_audit_itest_mod", AUDIT_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


M6_NEW_INDEXES: dict[tuple[str, str], tuple[list[tuple[str, str]], bool]] = {
    ("quota_ledgers", "idx_tenant_type_id"): (
        [("tenant_id", "A"), ("change_type", "A"), ("id", "D")],
        False,
    ),
    ("request_logs", "idx_reqlog_tenant_id_id"): (
        [("tenant_id", "A"), ("id", "D")],
        False,
    ),
    ("request_logs", "idx_reqlog_created_model"): (
        [("created_at", "A"), ("model", "A")],
        False,
    ),
}

BASE_M2_INDEXES: dict[tuple[str, str], tuple[list[tuple[str, str]], bool]] = {
    ("quota_ledgers", "uk_request_id"): ([("request_id", "A")], True),
    ("quota_ledgers", "idx_tenant_id_id"): ([("tenant_id", "A"), ("id", "D")], False),
    ("request_logs", "idx_tenant_created"): ([("tenant_id", "A"), ("created_at", "D")], False),
    ("request_logs", "idx_request_id"): ([("request_id", "A")], False),
}


async def _fetch_statistics_indexes() -> dict[tuple[str, str], tuple[list[tuple[str, str]], bool]]:
    """查询 information_schema.STATISTICS 获取非主键索引的列顺序、升降序（A/D）与唯一标志。"""
    engine = create_mysql_engine(get_settings())
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        "SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, COLLATION, NON_UNIQUE "
                        "FROM information_schema.STATISTICS "
                        "WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME != 'PRIMARY' "
                        "ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
                    )
                )
            ).all()
    finally:
        await close_mysql(engine)

    indexes: dict[tuple[str, str], tuple[list[tuple[str, str]], bool]] = {}
    for table_name, index_name, col_name, direction, non_unique in rows:
        cols, _ = indexes.setdefault((str(table_name), str(index_name)), ([], not int(non_unique)))
        cols.append((str(col_name), str(direction)))
    return indexes


async def test_migration_0003_round_trip_preserves_data_and_matches_statistics() -> None:
    """验证 0002 -> 0003 -> 0002 -> 0003 往返迁移无损且 STATISTICS 升降序精确匹配。"""
    engine = create_mysql_engine(get_settings())
    try:
        run_alembic("downgrade", REV_BEFORE)
        idx_at_0002 = await _fetch_statistics_indexes()
        for new_key in M6_NEW_INDEXES:
            assert new_key not in idx_at_0002
        for base_key, expected_spec in BASE_M2_INDEXES.items():
            assert idx_at_0002.get(base_key) == expected_spec

        # 在 0002 版本插入业务样本行，验证往返升级/降级全过程零数据丢失且二进制大小写语义不变
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO quota_ledgers "
                    "(request_id, tenant_id, change_type, amount_micros, balance_after_micros) "
                    "VALUES ('m6-rt:Order-A', 1, 'RECHARGE', 1000, 1000), "
                    "       ('m6-rt:order-a', 1, 'CONSUME', 200, 800)"
                )
            )
            await conn.execute(
                text(
                    "INSERT INTO request_logs "
                    "(request_id, tenant_id, model, cost_micros, status_code, created_at) "
                    "VALUES ('m6-rt:log-1', 1, 'gpt-4o-mini', 200, 200, :ts), "
                    "       ('m6-rt:log-2', 1, 'GPT-4O-MINI', 300, 200, :ts)"
                ),
                {"ts": datetime(2026, 11, 30, 10, 0, 0)},
            )

        # 0) 离线核验 0003 迁移显式生成的 Online DDL 含 ALGORITHM=INPLACE LOCK=NONE
        sql_proc = run_alembic("upgrade", f"{REV_BEFORE}:{REV_AFTER}", "--sql")
        assert "ALGORITHM=INPLACE LOCK=NONE" in sql_proc.stdout
        assert sql_proc.stdout.count("ALGORITHM=INPLACE LOCK=NONE") == 3

        # 1) 0002 -> 0003（真实 MySQL 8.0 执行带数据的 Online DDL 创建复合降序索引）
        run_alembic("upgrade", REV_AFTER)
        idx_at_0003 = await _fetch_statistics_indexes()
        for key, expected_spec in {**BASE_M2_INDEXES, **M6_NEW_INDEXES}.items():
            assert idx_at_0003.get(key) == expected_spec, f"Index mismatch on {key}"

        # 2) 0003 -> 0002
        run_alembic("downgrade", REV_BEFORE)
        idx_back_0002 = await _fetch_statistics_indexes()
        for new_key in M6_NEW_INDEXES:
            assert new_key not in idx_back_0002
        for base_key, expected_spec in BASE_M2_INDEXES.items():
            assert idx_back_0002.get(base_key) == expected_spec

        # 3) 0002 -> head (0003)
        run_alembic("upgrade", "head")
        idx_final = await _fetch_statistics_indexes()
        for key, expected_spec in {**BASE_M2_INDEXES, **M6_NEW_INDEXES}.items():
            assert idx_final.get(key) == expected_spec

        async with engine.connect() as conn:
            ver = await conn.scalar(text("SELECT version_num FROM alembic_version"))
            assert ver == REV_AFTER
            ledger_cnt = await conn.scalar(
                text("SELECT COUNT(*) FROM quota_ledgers WHERE request_id LIKE 'm6-rt:%'")
            )
            log_cnt = await conn.scalar(
                text("SELECT COUNT(*) FROM request_logs WHERE request_id LIKE 'm6-rt:%'")
            )
            assert int(ledger_cnt or 0) == 2
            assert int(log_cnt or 0) == 2
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM quota_ledgers WHERE request_id LIKE 'm6-rt:%'"))
            await conn.execute(text("DELETE FROM request_logs WHERE request_id LIKE 'm6-rt:%'"))
        await close_mysql(engine)
        run_alembic("upgrade", "head")


async def test_real_mysql_explain_q1_to_q4_hit_0003_composite_indexes() -> None:
    """灌入数千条倾斜数据并 ANALYZE TABLE，用真实 MySQL 8.0 EXPLAIN 断言 Q1~Q4 精准走新索引。"""
    audit_mod = _load_audit_module()
    run_alembic("upgrade", "head")
    engine = create_mysql_engine(get_settings())
    run_tag = "m6-itest-explain"

    try:
        bounds = await audit_mod.seed_skewed_dataset(engine, rows=4_000, run_tag=run_tag)
        queries = {q.query_id: q for q in audit_mod.build_audit_queries(bounds)}

        async with engine.connect() as conn:
            await audit_mod.analyze_target_tables(conn)

            # --- Q1: 充值水位点查 ---
            q1 = queries["Q1"]
            q1_row = (await conn.execute(sa.text(f"EXPLAIN {q1.sql}"), q1.params)).mappings().one()
            q1_extra = str(q1_row.get("Extra") or "")
            q1_key = str(q1_row.get("key") or "")
            q1_type = str(q1_row.get("type") or "")
            # MySQL 8.0 在覆盖索引 (tenant_id, change_type, id DESC) 上通过 opt_sum_query 直接
            # 优化阶段单点定位（Select tables optimized away），或显式走 idx_tenant_type_id
            assert q1_key == "idx_tenant_type_id" or "Select tables optimized away" in q1_extra
            assert q1_type != "ALL"
            assert "Using filesort" not in q1_extra

            # 同时校验等价的显式 ORDER BY id DESC LIMIT 1 覆盖点查必命中 idx_tenant_type_id
            q1_equiv_row = (
                (
                    await conn.execute(
                        sa.text(
                            "EXPLAIN SELECT id FROM quota_ledgers "
                            "WHERE tenant_id = 1 AND change_type = 'RECHARGE' "
                            "ORDER BY id DESC LIMIT 1"
                        )
                    )
                )
                .mappings()
                .one()
            )
            assert str(q1_equiv_row.get("key") or "") == "idx_tenant_type_id"
            assert "Using index" in str(q1_equiv_row.get("Extra") or "")
            assert "Using filesort" not in str(q1_equiv_row.get("Extra") or "")

            # --- Q2: 租户按类型账单游标分页 ---
            q2 = queries["Q2"]
            q2_row = (await conn.execute(sa.text(f"EXPLAIN {q2.sql}"), q2.params)).mappings().one()
            q2_extra = str(q2_row.get("Extra") or "")
            assert str(q2_row.get("key") or "") == "idx_tenant_type_id"
            assert str(q2_row.get("type") or "") in {"range", "ref"}
            assert "Using filesort" not in q2_extra

            # --- Q3: 低频租户请求日志游标分页 ---
            q3 = queries["Q3"]
            q3_row = (await conn.execute(sa.text(f"EXPLAIN {q3.sql}"), q3.params)).mappings().one()
            q3_extra = str(q3_row.get("Extra") or "")
            assert str(q3_row.get("key") or "") == "idx_reqlog_tenant_id_id"
            assert str(q3_row.get("type") or "") in {"range", "ref"}
            assert "Using filesort" not in q3_extra

            # --- Q4: 全局跨租户按天按模型聚合报表 ---
            q4 = queries["Q4"]
            q4_row = (await conn.execute(sa.text(f"EXPLAIN {q4.sql}"), q4.params)).mappings().one()
            q4_json_raw = (
                await conn.execute(sa.text(f"EXPLAIN FORMAT=JSON {q4.sql}"), q4.params)
            ).scalar_one()
            q4_json: dict[str, Any] = json.loads(str(q4_json_raw))

            assert str(q4_row.get("key") or "") == "idx_reqlog_created_model"
            assert str(q4_row.get("type") or "") == "range"
            # 校验底层 request_logs 表访问节点本身不发生全表扫描与表级 filesort
            qb = q4_json["query_block"]
            ordering_node = qb.get("ordering_operation", qb)
            grouping_node = ordering_node.get("grouping_operation", ordering_node)
            table_node = grouping_node["table"]
            assert table_node["key"] == "idx_reqlog_created_model"
            assert table_node["access_type"] == "range"
            assert not table_node.get("using_filesort", False)

            # 补充核验：多日历史数据下，指定租户按天聚合仍精准命中 idx_tenant_created (type=range)
            tenant_agg_row = (
                (
                    await conn.execute(
                        sa.text(
                            "EXPLAIN SELECT CAST(created_at AS DATE) AS day, model, COUNT(id) "
                            "FROM request_logs "
                            "WHERE tenant_id = 1 AND created_at >= :start_dt "
                            "AND created_at < :end_dt "
                            "GROUP BY CAST(created_at AS DATE), model "
                            "ORDER BY day DESC, model ASC"
                        ),
                        q4.params,
                    )
                )
                .mappings()
                .one()
            )
            assert str(tenant_agg_row.get("key") or "") == "idx_tenant_created"
            assert str(tenant_agg_row.get("type") or "") == "range"
    finally:
        await audit_mod.cleanup_seeded_rows(engine, run_tag=run_tag)
        await close_mysql(engine)


async def test_explain_audit_script_cli_end_to_end_and_non_empty_safety_guard(
    tmp_path: Path,
) -> None:
    """真实子进程运行 scripts/explain_audit.py (--rows 2000) 并验证非空保护与零脏数据残留。"""
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO_ROOT / "src"), str(REPO_ROOT), *([existing_pp] if existing_pp else [])]
    )

    engine = create_mysql_engine(get_settings())
    try:
        # 1) 非空保护验证：库中已有业务行且未传 --force-clean 时，脚本必须报错退出且不删用户数据
        async with engine.begin() as conn:
            await conn.execute(
                text("INSERT INTO tenants (name, balance_micros) VALUES ('guard-tenant', 500)")
            )

        guarded_out = tmp_path / "should_not_exist.json"
        guarded_proc = subprocess.run(
            [sys.executable, str(AUDIT_SCRIPT), "--rows", "200", "--output", str(guarded_out)],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert guarded_proc.returncode != 0
        assert "--force-clean" in guarded_proc.stderr
        assert not guarded_out.exists()

        async with engine.connect() as conn:
            kept_tenants = await conn.scalar(text("SELECT COUNT(*) FROM tenants"))
            assert int(kept_tenants or 0) == 1

        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM tenants"))

        # 2) 正常端到端运行：--rows 2000 写入 tmp_path / "explain.json"
        out_json_path = tmp_path / "explain.json"
        proc = subprocess.run(
            [
                sys.executable,
                str(AUDIT_SCRIPT),
                "--rows",
                "2000",
                "--warmup",
                "2",
                "--samples",
                "2",
                "--output",
                str(out_json_path),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, (
            f"explain_audit.py failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
        assert "FluxGate M6 EXPLAIN Audit" in proc.stdout
        assert out_json_path.is_file()

        payload = json.loads(out_json_path.read_text(encoding="utf-8"))
        assert str(payload["mysql_version"]).startswith("8.")
        assert payload["before_revision"] == REV_BEFORE
        assert payload["after_revision"] == REV_AFTER
        assert payload["dataset"]["rows_param"] == 2000
        assert payload["dataset"]["quota_ledgers_total"] == 2001
        assert payload["dataset"]["request_logs_total"] == 2050

        queries = {item["id"]: item for item in payload["queries"]}
        assert set(queries) == {"Q1", "Q2", "Q3", "Q4"}
        for qid, qdata in queries.items():
            for phase in ("before", "after"):
                snap = qdata[phase]
                assert set(snap) >= {
                    "key",
                    "type",
                    "rows",
                    "extra",
                    "actual_ms",
                    "explain_json",
                    "explain_analyze",
                }, f"{qid}.{phase} missing keys"
                assert isinstance(snap["actual_ms"], (int, float)) and snap["actual_ms"] >= 0.0
            assert isinstance(qdata["speedup_x"], (int, float)) and qdata["speedup_x"] > 0.0

        # 断言调优前后核心执行计划变化符合预期
        assert "Select tables optimized away" not in queries["Q1"]["before"]["extra"]
        assert (
            queries["Q1"]["after"]["key"] == "idx_tenant_type_id"
            or "Select tables optimized away" in queries["Q1"]["after"]["extra"]
        )
        assert queries["Q2"]["after"]["key"] == "idx_tenant_type_id"
        assert queries["Q3"]["after"]["key"] == "idx_reqlog_tenant_id_id"
        assert queries["Q4"]["before"]["type"] == "ALL"
        assert queries["Q4"]["after"]["key"] == "idx_reqlog_created_model"
        assert queries["Q4"]["after"]["type"] == "range"

        # 3) 校验脚本退出后数据库 100% 干净且停留在 head (0003)
        async with engine.connect() as conn:
            cur_ver = await conn.scalar(text("SELECT version_num FROM alembic_version"))
            assert cur_ver == REV_AFTER
            for table in BUSINESS_TABLES:
                cnt = await conn.scalar(text(f"SELECT COUNT(*) FROM {table}"))
                assert int(cnt or 0) == 0, f"Table {table} left dirty rows: {cnt}"
    finally:
        await close_mysql(engine)
        run_alembic("upgrade", "head")
