"""MySQL 8.0 慢 SQL EXPLAIN / EXPLAIN ANALYZE 实测审计工具（DEV_SPEC 6.12.1）。

用法示例::

    python scripts/explain_audit.py --rows 60000 --output benchmarks/results/explain_audit.json

执行流程：
1. 连接 ``MYSQL_DSN``，校验 7 张业务表为空（非空且未传 ``--force-clean`` 时报错退出）。
2. 高速多值 ``INSERT`` 构造多租户倾斜数据集：
   - ``quota_ledgers``：租户 1 写入最小 ``id`` 的 ``RECHARGE``，紧接 ``rows`` 条 ``CONSUME``；
   - ``request_logs``：写入跨 30 天的 ``rows`` 条租户 1 高频日志，穿插租户 2 的 50 条日志，
     并在最近 2 天窗口内分布 ``gpt-4o-mini`` 与 ``deepseek-chat`` 多模型记录。
3. 先 ``alembic downgrade 0002_binary_identifier_collation`` + ``ANALYZE TABLE``，采集 Q1~Q4 的
   传统 ``EXPLAIN``、``EXPLAIN FORMAT=JSON`` 与 3 次预热后的 ``EXPLAIN ANALYZE``；
4. 再 ``alembic upgrade head``（``0003_m6_query_indexes``）+ ``ANALYZE TABLE``，对相同 4 条 SQL
   与相同绑定参数采集调优后指标；
5. ``finally`` 中清理脚本自身写入的数据并确保数据库停留在 ``alembic upgrade head``，
   输出结构化 JSON 并打印清晰的控制台对比表。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import statistics
import subprocess
import sys
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

REPO_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
SRC_DIR: Final[Path] = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import sqlalchemy as sa  # noqa: E402
from sqlalchemy import inspect as sa_inspect  # noqa: E402
from sqlalchemy.engine import Connection  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine  # noqa: E402

from fluxgate.config import get_settings  # noqa: E402
from fluxgate.storage.mysql.models import (  # noqa: E402
    LedgerChangeType,
    QuotaLedger,
    RequestLog,
    UsageSource,
)
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine  # noqa: E402

REV_BEFORE: Final[str] = "0002_binary_identifier_collation"
REV_AFTER: Final[str] = "0003_m6_query_indexes"

BUSINESS_TABLES: Final[tuple[str, ...]] = (
    "request_logs",
    "quota_ledgers",
    "channel_models",
    "upstream_channels",
    "api_keys",
    "model_pricings",
    "tenants",
)

LOW_FREQ_TENANT2_LOGS: Final[int] = 50
LEDGER_INSERT_CHUNK: Final[int] = 2500
REQLOG_INSERT_CHUNK: Final[int] = 2000
SPAN_DAYS: Final[int] = 30
AGG_WINDOW_DAYS: Final[int] = 2
MODELS_CYCLE: Final[tuple[str, str]] = ("gpt-4o-mini", "deepseek-chat")

_ACTUAL_TIME_RE: Final[re.Pattern[str]] = re.compile(
    r"\(actual time=(?P<first>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)"
    r"\.\.(?P<last>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)"
    r"\s+rows=(?P<rows>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)"
    r"\s+loops=(?P<loops>\d+)\)"
)


@dataclass(frozen=True, slots=True)
class AuditQuerySpec:
    """待审计的核心生产 SQL 定义。"""

    query_id: str
    name: str
    title: str
    target_index: str
    sql: str
    params: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class ParsedAnalyzeOutput:
    """从 MySQL 8.0 ``EXPLAIN ANALYZE`` 文本提取的执行耗时与扫描行数指标。"""

    actual_first_ms: float
    actual_ms: float
    actual_rows: int
    actual_loops: int
    max_rows_examined: int


@dataclass(frozen=True, slots=True)
class PlanSnapshot:
    """单条 SQL 在特定迁移版本下的 EXPLAIN + EXPLAIN ANALYZE 完整快照。"""

    key: str | None
    possible_keys: str | None
    access_type: str | None
    rows: int
    filtered: float | None
    extra: str
    actual_first_ms: float
    actual_ms: float
    actual_rows: int
    actual_loops: int
    max_rows_examined: int
    explain_json: dict[str, Any]
    explain_analyze: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "possible_keys": self.possible_keys,
            "type": self.access_type,
            "rows": self.rows,
            "filtered": self.filtered,
            "extra": self.extra,
            "actual_first_ms": round(self.actual_first_ms, 4),
            "actual_ms": round(self.actual_ms, 4),
            "actual_rows": self.actual_rows,
            "actual_loops": self.actual_loops,
            "max_rows_examined": self.max_rows_examined,
            "explain_json": self.explain_json,
            "explain_analyze": self.explain_analyze,
        }


def parse_explain_analyze(raw_text: str) -> ParsedAnalyzeOutput:
    """解析 MySQL 8.0 ``EXPLAIN ANALYZE`` 输出中的根节点耗时与算子最大扫描行数。"""
    matches = list(_ACTUAL_TIME_RE.finditer(raw_text))
    if not matches:
        raise ValueError(f"Unable to parse 'actual time=...' from EXPLAIN ANALYZE:\n{raw_text}")

    root = matches[0]
    root_first = float(root.group("first"))
    root_last = float(root.group("last"))
    root_rows = round(float(root.group("rows")))
    root_loops = int(root.group("loops"))
    total_ms = root_last * root_loops

    max_examined = max(round(float(m.group("rows")) * int(m.group("loops"))) for m in matches)
    return ParsedAnalyzeOutput(
        actual_first_ms=root_first * root_loops,
        actual_ms=total_ms,
        actual_rows=root_rows,
        actual_loops=root_loops,
        max_rows_examined=max(max_examined, root_rows),
    )


def run_alembic_cmd(*args: str) -> None:
    """在仓库根目录以当前 Python 解释器执行 Alembic 子进程。"""
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    required_entries = [str(SRC_DIR), str(REPO_ROOT)]
    merged_pp = os.pathsep.join([*required_entries, *([existing_pp] if existing_pp else [])])
    env["PYTHONPATH"] = merged_pp

    completed = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"alembic {' '.join(args)} failed (exit={completed.returncode}):\n"
            f"STDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
        )


def _get_existing_tables(sync_conn: Connection) -> set[str]:
    return set(sa_inspect(sync_conn).get_table_names())


async def ensure_empty_or_clean(engine: AsyncEngine, *, force_clean: bool) -> None:
    """确认业务表为空；若缺表则先迁移到 head，若非空且未传 ``--force-clean`` 则拒绝执行。"""
    async with engine.connect() as conn:
        existing_tables = await conn.run_sync(_get_existing_tables)

    if not set(BUSINESS_TABLES).issubset(existing_tables):
        run_alembic_cmd("upgrade", "head")

    non_empty: dict[str, int] = {}
    async with engine.connect() as conn:
        for table in BUSINESS_TABLES:
            count_val = await conn.scalar(sa.text(f"SELECT COUNT(*) FROM {table}"))
            row_count = int(count_val or 0)
            if row_count > 0:
                non_empty[table] = row_count

    if non_empty:
        if not force_clean:
            details = ", ".join(f"{tbl}={cnt}" for tbl, cnt in sorted(non_empty.items()))
            raise RuntimeError(
                f"Refusing to run explain_audit on non-empty database ({details}). "
                "Use an empty test database or pass --force-clean explicitly."
            )
        async with engine.begin() as conn:
            for table in BUSINESS_TABLES:
                await conn.execute(sa.text(f"DELETE FROM {table}"))


@dataclass(frozen=True, slots=True)
class SeededBounds:
    """造数完成后的关键游标与时间窗口边界。"""

    run_tag: str
    ledger_max_id_exclusive: int
    reqlog_max_id_exclusive: int
    agg_start_dt: datetime
    agg_end_dt: datetime
    seed_elapsed_s: float


async def seed_skewed_dataset(engine: AsyncEngine, *, rows: int, run_tag: str) -> SeededBounds:
    """高速多值批量造数：租户 1 海量流水/日志 + 租户 2 稀疏穿插日志 + 近 2 天多模型分布。"""
    t0 = time.perf_counter()
    # 固定对齐 UTC 自然日零点边界，与 RequestLogRepository.date_bounds_to_utc_range 一致
    now_utc = datetime.now(UTC)
    end_day_utc = datetime(now_utc.year, now_utc.month, now_utc.day, tzinfo=UTC)
    base_start_utc = end_day_utc - timedelta(days=SPAN_DAYS)
    agg_start_utc = end_day_utc - timedelta(days=AGG_WINDOW_DAYS)

    # 转为无 tzinfo 的 UTC naive datetime 以直传 SQLAlchemy Core / asyncmy DATETIME(6)
    base_naive = base_start_utc.replace(tzinfo=None)
    agg_start_naive = agg_start_utc.replace(tzinfo=None)
    end_naive = end_day_utc.replace(tzinfo=None)

    initial_balance = (rows + 1) * 1_000

    # 1. quota_ledgers：第 1 条为最小 id 的 RECHARGE，随后紧接 rows 条 CONSUME（单事务减少 fsync）
    total_span_us = SPAN_DAYS * 86_400 * 1_000_000
    async with engine.begin() as conn:
        await conn.execute(
            sa.insert(QuotaLedger).values(
                request_id=f"{run_tag}:recharge:1",
                tenant_id=1,
                change_type=LedgerChangeType.RECHARGE.value,
                amount_micros=initial_balance,
                balance_after_micros=initial_balance,
                created_at=base_naive,
            )
        )
        for start_idx in range(0, rows, LEDGER_INSERT_CHUNK):
            end_idx = min(start_idx + LEDGER_INSERT_CHUNK, rows)
            ledger_batch: list[dict[str, Any]] = [
                {
                    "request_id": f"{run_tag}:consume:{idx}",
                    "tenant_id": 1,
                    "change_type": LedgerChangeType.CONSUME.value,
                    "amount_micros": 1_000,
                    "balance_after_micros": initial_balance - (idx + 1) * 1_000,
                    "created_at": base_naive
                    + timedelta(microseconds=(idx * total_span_us) // rows),
                }
                for idx in range(start_idx, end_idx)
            ]
            await conn.execute(sa.insert(QuotaLedger).values(ledger_batch))

    # 2. request_logs：跨越 30 天的 rows 条租户 1 高频日志 + 等距穿插 50 条租户 2 低频日志
    stride = max(1, rows // LOW_FREQ_TENANT2_LOGS)
    interleaved_rows: list[dict[str, Any]] = []
    t2_inserted = 0

    async with engine.begin() as log_conn:

        async def _flush_reqlogs(batch: list[dict[str, Any]]) -> None:
            if not batch:
                return
            await log_conn.execute(sa.insert(RequestLog).values(batch))
            batch.clear()

        for idx in range(rows):
            ts = base_naive + timedelta(microseconds=(idx * total_span_us) // rows)
            model_name = MODELS_CYCLE[idx % len(MODELS_CYCLE)]
            interleaved_rows.append(
                {
                    "request_id": f"{run_tag}:req:t1:{idx}",
                    "tenant_id": 1,
                    "api_key_id": 1,
                    "model": model_name,
                    "channel_id": 1,
                    "prompt_tokens": 120 + (idx % 30),
                    "completion_tokens": 60 + (idx % 20),
                    "usage_source": UsageSource.UPSTREAM.value,
                    "cost_micros": 1_000 + (idx % 5) * 100,
                    "ttft_ms": 35 + (idx % 15),
                    "latency_ms": 180 + (idx % 40),
                    "is_stream": True,
                    "fallback_count": 1 if idx % 50 == 0 else 0,
                    "status_code": 200,
                    "created_at": ts,
                }
            )

            if t2_inserted < LOW_FREQ_TENANT2_LOGS and (idx + 1) % stride == 0:
                t2_model = MODELS_CYCLE[t2_inserted % len(MODELS_CYCLE)]
                interleaved_rows.append(
                    {
                        "request_id": f"{run_tag}:req:t2:{t2_inserted}",
                        "tenant_id": 2,
                        "api_key_id": 2,
                        "model": t2_model,
                        "channel_id": 1,
                        "prompt_tokens": 90,
                        "completion_tokens": 45,
                        "usage_source": UsageSource.UPSTREAM.value,
                        "cost_micros": 800,
                        "ttft_ms": 40,
                        "latency_ms": 160,
                        "is_stream": True,
                        "fallback_count": 0,
                        "status_code": 200,
                        "created_at": ts,
                    }
                )
                t2_inserted += 1

            if len(interleaved_rows) >= REQLOG_INSERT_CHUNK:
                await _flush_reqlogs(interleaved_rows)

        while t2_inserted < LOW_FREQ_TENANT2_LOGS:
            ts = agg_start_naive + timedelta(minutes=t2_inserted)
            t2_model = MODELS_CYCLE[t2_inserted % len(MODELS_CYCLE)]
            interleaved_rows.append(
                {
                    "request_id": f"{run_tag}:req:t2:{t2_inserted}",
                    "tenant_id": 2,
                    "api_key_id": 2,
                    "model": t2_model,
                    "channel_id": 1,
                    "prompt_tokens": 90,
                    "completion_tokens": 45,
                    "usage_source": UsageSource.UPSTREAM.value,
                    "cost_micros": 800,
                    "ttft_ms": 40,
                    "latency_ms": 160,
                    "is_stream": True,
                    "fallback_count": 0,
                    "status_code": 200,
                    "created_at": ts,
                }
            )
            t2_inserted += 1

        await _flush_reqlogs(interleaved_rows)

    async with engine.connect() as conn:
        max_ledger_id = int((await conn.scalar(sa.text("SELECT MAX(id) FROM quota_ledgers"))) or 0)
        # 取低频租户 2 第 2 页真实分页游标（跳过最新 19 条后的第 20 条 id），使 id < :max_log_id
        # 具备真实游标选择性（30 / 50 行）且仍返回满页 21 条记录
        t2_page2_cursor = await conn.scalar(
            sa.text(
                "SELECT id FROM request_logs WHERE tenant_id = 2 ORDER BY id DESC LIMIT 1 OFFSET 19"
            )
        )
        if t2_page2_cursor is not None:
            reqlog_cursor_id = int(t2_page2_cursor)
        else:
            max_log_id = int((await conn.scalar(sa.text("SELECT MAX(id) FROM request_logs"))) or 0)
            reqlog_cursor_id = max_log_id + 1

    return SeededBounds(
        run_tag=run_tag,
        ledger_max_id_exclusive=max_ledger_id + 1,
        reqlog_max_id_exclusive=reqlog_cursor_id,
        agg_start_dt=agg_start_naive,
        agg_end_dt=end_naive,
        seed_elapsed_s=time.perf_counter() - t0,
    )


def build_audit_queries(bounds: SeededBounds) -> list[AuditQuerySpec]:
    """构造 Q1~Q4 四条核心生产 SQL 与绑定参数。"""
    return [
        AuditQuerySpec(
            query_id="Q1",
            name="q1_recharge_watermark",
            title="充值水位聚合点查",
            target_index="idx_tenant_type_id",
            sql=(
                "SELECT COALESCE(MAX(id), 0) FROM quota_ledgers "
                "WHERE tenant_id = 1 AND change_type = 'RECHARGE'"
            ),
            params={},
        ),
        AuditQuerySpec(
            query_id="Q2",
            name="q2_ledger_type_cursor",
            title="租户按类型账单游标分页",
            target_index="idx_tenant_type_id",
            sql=(
                "SELECT id, request_id, tenant_id, change_type, amount_micros, "
                "balance_after_micros, created_at FROM quota_ledgers "
                "WHERE tenant_id = 1 AND change_type = 'RECHARGE' AND id < :max_id "
                "ORDER BY id DESC LIMIT 21"
            ),
            params={"max_id": bounds.ledger_max_id_exclusive},
        ),
        AuditQuerySpec(
            query_id="Q3",
            name="q3_reqlog_tenant_cursor",
            title="低频租户请求日志游标分页",
            target_index="idx_reqlog_tenant_id_id",
            sql=(
                "SELECT * FROM request_logs "
                "WHERE tenant_id = 2 AND id < :max_log_id "
                "ORDER BY id DESC LIMIT 21"
            ),
            params={"max_log_id": bounds.reqlog_max_id_exclusive},
        ),
        AuditQuerySpec(
            query_id="Q4",
            name="q4_global_usage_agg",
            title="全局跨租户按天按模型聚合报表",
            target_index="idx_reqlog_created_model",
            sql=(
                "SELECT CAST(created_at AS DATE) AS day, model, COUNT(id), "
                "COALESCE(SUM(cost_micros), 0) FROM request_logs "
                "WHERE created_at >= :start_dt AND created_at < :end_dt "
                "GROUP BY CAST(created_at AS DATE), model "
                "ORDER BY day DESC, model ASC"
            ),
            params={
                "start_dt": bounds.agg_start_dt.strftime("%Y-%m-%d %H:%M:%S.%f"),
                "end_dt": bounds.agg_end_dt.strftime("%Y-%m-%d %H:%M:%S.%f"),
            },
        ),
    ]


async def analyze_target_tables(conn: AsyncConnection) -> None:
    """执行 ``ANALYZE TABLE`` 刷新 InnoDB 索引基数统计信息并消费返回结果集。"""
    result = await conn.execute(sa.text("ANALYZE TABLE quota_ledgers, request_logs"))
    _ = result.all()


async def collect_plan_snapshot(
    conn: AsyncConnection,
    query: AuditQuerySpec,
    *,
    warmup_runs: int = 3,
    analyze_runs: int = 3,
) -> PlanSnapshot:
    """对单条查询采集传统 EXPLAIN、EXPLAIN FORMAT=JSON 以及预热后的 EXPLAIN ANALYZE。"""
    explain_rows = (
        (await conn.execute(sa.text(f"EXPLAIN {query.sql}"), query.params)).mappings().all()
    )
    if not explain_rows:
        raise RuntimeError(f"EXPLAIN returned no rows for {query.query_id}")
    first = explain_rows[0]

    raw_extra = str(first.get("Extra") or "")
    optimized_away = "Select tables optimized away" in raw_extra

    raw_key = first.get("key")
    key_str = str(raw_key) if raw_key is not None else None

    raw_possible = first.get("possible_keys")
    possible_str = str(raw_possible) if raw_possible is not None else None

    raw_type = first.get("type")
    type_str = (
        str(raw_type) if raw_type is not None else ("optimized_away" if optimized_away else None)
    )

    raw_rows = first.get("rows")
    rows_est = int(raw_rows) if raw_rows is not None else (1 if optimized_away else 0)

    raw_filtered = first.get("filtered")
    filtered_val = float(raw_filtered) if raw_filtered is not None else None

    json_raw_cell = (
        await conn.execute(sa.text(f"EXPLAIN FORMAT=JSON {query.sql}"), query.params)
    ).scalar_one()
    explain_json_obj = json.loads(str(json_raw_cell))
    if not isinstance(explain_json_obj, dict):
        explain_json_obj = {"raw": explain_json_obj}

    # Buffer Pool 预热
    for _ in range(max(0, warmup_runs)):
        warm_res = await conn.execute(sa.text(query.sql), query.params)
        _ = warm_res.all()

    samples: list[tuple[ParsedAnalyzeOutput, str]] = []
    for _ in range(max(1, analyze_runs)):
        analyze_cell = (
            await conn.execute(sa.text(f"EXPLAIN ANALYZE {query.sql}"), query.params)
        ).scalar_one()
        analyze_str = str(analyze_cell).strip()
        samples.append((parse_explain_analyze(analyze_str), analyze_str))

    samples.sort(key=lambda item: item[0].actual_ms)
    median_parsed, median_raw = samples[len(samples) // 2]
    median_ms = statistics.median([s[0].actual_ms for s in samples])

    return PlanSnapshot(
        key=key_str,
        possible_keys=possible_str,
        access_type=type_str,
        rows=rows_est,
        filtered=filtered_val,
        extra=raw_extra,
        actual_first_ms=median_parsed.actual_first_ms,
        actual_ms=median_ms,
        actual_rows=median_parsed.actual_rows,
        actual_loops=median_parsed.actual_loops,
        max_rows_examined=median_parsed.max_rows_examined,
        explain_json=explain_json_obj,
        explain_analyze=median_raw,
    )


async def cleanup_seeded_rows(engine: AsyncEngine, *, run_tag: str) -> None:
    """仅删除本次审计通过 ``run_tag`` 前缀写入的流水与日志记录。"""
    pattern = f"{run_tag}:%"
    async with engine.begin() as conn:
        await conn.execute(
            sa.text("DELETE FROM quota_ledgers WHERE request_id LIKE :pat"),
            {"pat": pattern},
        )
        await conn.execute(
            sa.text("DELETE FROM request_logs WHERE request_id LIKE :pat"),
            {"pat": pattern},
        )


def _format_plan_brief(snap: PlanSnapshot) -> str:
    if snap.key is not None:
        key_disp = snap.key
    elif snap.access_type == "optimized_away":
        key_disp = "(optimized_away)"
    else:
        key_disp = "NULL"
    type_disp = snap.access_type or "NULL"
    return f"type={type_disp}, key={key_disp}, rows={snap.rows}"


def render_console_report(report: Mapping[str, Any]) -> str:
    """格式化控制台前后对比表。"""
    dataset = report["dataset"]
    lines: list[str] = [
        "=" * 116,
        (
            f"FluxGate M6 EXPLAIN Audit | MySQL {report['mysql_version']} | "
            f"quota_ledgers={dataset['quota_ledgers_total']:,} rows, "
            f"request_logs={dataset['request_logs_total']:,} rows"
        ),
        "=" * 116,
        (
            f"{'ID':<4} {'Query':<26} {'Before (0002)':<36} "
            f"{'After (0003)':<36} {'ms (B->A)':<18} {'Speedup':>8}"
        ),
        "-" * 116,
    ]
    for item in report["queries"]:
        b = item["before"]
        a = item["after"]
        b_key = b["key"] if b["key"] is not None else "NULL"
        a_key = a["key"] if a["key"] is not None else "(opt_away)"
        b_summary = f"{b['type'] or 'NULL'}:{b_key} (r={b['rows']})"
        a_summary = f"{a['type'] or 'NULL'}:{a_key} (r={a['rows']})"
        ms_summary = f"{b['actual_ms']:.3f}->{a['actual_ms']:.3f}"
        lines.append(
            f"{item['id']:<4} {item['name']:<26} {b_summary:<36} "
            f"{a_summary:<36} {ms_summary:<18} {item['speedup_x']:>7.2f}x"
        )
    lines.append("=" * 116)
    return "\n".join(lines)


async def run_explain_audit(
    *,
    rows: int,
    output_path: Path | None,
    clean: bool = True,
    force_clean: bool = False,
    warmup_runs: int = 3,
    analyze_runs: int = 3,
) -> dict[str, Any]:
    """执行完整的前后迁移 EXPLAIN / EXPLAIN ANALYZE 审计并返回结构化字典。"""
    if rows < 1:
        raise ValueError("--rows must be a positive integer")

    settings = get_settings()
    engine = create_mysql_engine(settings)
    run_tag = f"m6audit-{uuid.uuid4().hex[:12]}"
    started_audit = False

    try:
        await ensure_empty_or_clean(engine, force_clean=force_clean)
        started_audit = True

        # 先切到 0002 并高速造数
        run_alembic_cmd("upgrade", "head")
        run_alembic_cmd("downgrade", REV_BEFORE)

        async with engine.connect() as conn:
            mysql_version = str((await conn.scalar(sa.text("SELECT VERSION()"))) or "unknown")

        bounds = await seed_skewed_dataset(engine, rows=rows, run_tag=run_tag)
        queries = build_audit_queries(bounds)

        before_snapshots: dict[str, PlanSnapshot] = {}
        async with engine.connect() as conn:
            await analyze_target_tables(conn)
            for q in queries:
                before_snapshots[q.query_id] = await collect_plan_snapshot(
                    conn,
                    q,
                    warmup_runs=warmup_runs,
                    analyze_runs=analyze_runs,
                )

        # 升级到 head (0003_m6_query_indexes) 后再次采集完全相同的 4 条 SQL
        run_alembic_cmd("upgrade", "head")

        after_snapshots: dict[str, PlanSnapshot] = {}
        async with engine.connect() as conn:
            await analyze_target_tables(conn)
            for q in queries:
                after_snapshots[q.query_id] = await collect_plan_snapshot(
                    conn,
                    q,
                    warmup_runs=warmup_runs,
                    analyze_runs=analyze_runs,
                )

        query_reports: list[dict[str, Any]] = []
        for q in queries:
            b_snap = before_snapshots[q.query_id]
            a_snap = after_snapshots[q.query_id]
            denom = max(a_snap.actual_ms, 0.0001)
            speedup = round(b_snap.actual_ms / denom, 2)
            query_reports.append(
                {
                    "id": q.query_id,
                    "name": q.name,
                    "title": q.title,
                    "target_index": q.target_index,
                    "sql": q.sql,
                    "before": b_snap.to_dict(),
                    "after": a_snap.to_dict(),
                    "speedup_x": speedup,
                    "summary": {
                        "before": _format_plan_brief(b_snap),
                        "after": _format_plan_brief(a_snap),
                    },
                }
            )

        report: dict[str, Any] = {
            "generated_at_utc": datetime.now(UTC).isoformat(),
            "mysql_version": mysql_version,
            "before_revision": REV_BEFORE,
            "after_revision": REV_AFTER,
            "dataset": {
                "rows_param": rows,
                "quota_ledgers_total": rows + 1,
                "quota_ledgers_tenant1_recharge": 1,
                "quota_ledgers_tenant1_consume": rows,
                "request_logs_total": rows + LOW_FREQ_TENANT2_LOGS,
                "request_logs_tenant1": rows,
                "request_logs_tenant2": LOW_FREQ_TENANT2_LOGS,
                "window_days_total": SPAN_DAYS,
                "agg_window_days": AGG_WINDOW_DAYS,
                "seed_elapsed_seconds": round(bounds.seed_elapsed_s, 3),
            },
            "warmup_runs": warmup_runs,
            "analyze_runs": analyze_runs,
            "queries": query_reports,
        }

        if output_path is not None:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(
                json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )

        print(render_console_report(report))
        return report
    finally:
        try:
            if started_audit:
                if clean:
                    await cleanup_seeded_rows(engine, run_tag=run_tag)
                run_alembic_cmd("upgrade", "head")
        finally:
            await close_mysql(engine)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="FluxGate M6 MySQL 8.0 EXPLAIN & EXPLAIN ANALYZE before/after index audit."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=60_000,
        help="Number of high-frequency tenant-1 rows to seed in each append-only table.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("benchmarks/results/explain_audit.json"),
        help="Path to write structured JSON audit output.",
    )
    parser.add_argument(
        "--clean",
        dest="clean",
        action="store_true",
        default=True,
        help="Remove seeded audit rows in finally and restore alembic head (default: True).",
    )
    parser.add_argument(
        "--keep-data",
        dest="clean",
        action="store_false",
        help="Keep seeded rows in database after audit completes.",
    )
    parser.add_argument(
        "--force-clean",
        action="store_true",
        default=False,
        help="Delete existing rows from non-empty business tables before running audit.",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=3,
        help="Number of buffer-pool warmup executions per query before EXPLAIN ANALYZE.",
    )
    parser.add_argument(
        "--samples",
        type=int,
        default=3,
        help="Number of EXPLAIN ANALYZE runs per query (median is reported).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    # 抑制 MySQL EXPLAIN 产生的 1003 Note 在 asyncmy 中输出冗余 WARNING
    logging.getLogger("asyncmy").setLevel(logging.ERROR)
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.rows < 1:
        parser.error("--rows must be >= 1")
    try:
        asyncio.run(
            run_explain_audit(
                rows=args.rows,
                output_path=args.output,
                clean=args.clean,
                force_clean=args.force_clean,
                warmup_runs=args.warmup,
                analyze_runs=args.samples,
            )
        )
    except Exception as exc:
        print(f"[explain_audit] ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
