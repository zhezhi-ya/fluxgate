"""FluxGate 一键可复现全链路性能实测与零超扣证明运行器（DEV_SPEC 第 5、6.12.2、6.12.3、9 节）。

在已启动并迁移（``alembic upgrade head``）的 MySQL 8.0 + Redis 7 基础上，自动拉起本地独立端口的：
- Primary ``mock_upstream``（``priority=0``）
- Backup ``mock_upstream``（``priority=1``）
- ``uvicorn fluxgate.main:app``（网关 ASGI 服务）
- ``python -m fluxgate.workers``（账务消费 + 日志批写 + 对账回收三合一后台进程）

依次执行 4 大实测套件，将完整硬件/环境元数据与原始实测指标写入 JSON 报告（默认
``benchmarks/results/latest_benchmark.json``）。启动前默认校验 MySQL 7 张业务表与 Redis 业务前缀为空
（非空且未显式传入 ``--force-clean`` 时拒绝执行且不触碰原数据），仅在接管空存储或完成
``--force-clean`` 清理后才会在 ``finally`` 中清理压测残留数据。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib.metadata
import json
import os
import platform
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_ROOT = _REPO_ROOT / "src"
for _candidate in (str(_SRC_ROOT), str(_REPO_ROOT)):
    if _candidate not in sys.path:
        sys.path.insert(0, _candidate)

import httpx  # noqa: E402
from benchmarks import (  # noqa: E402
    SeedConfig,
    TenantTightBudgetRecord,
    consume_sse_chunks,
    parse_locust_stats_csv,
    seed_environment,
    verify_tight_budget_invariants,
)
from cryptography.fernet import Fernet  # noqa: E402
from redis.asyncio import Redis  # noqa: E402
from redis.exceptions import ResponseError  # noqa: E402
from sqlalchemy import func, select, text  # noqa: E402
from sqlalchemy import inspect as sa_inspect  # noqa: E402
from sqlalchemy.engine import Connection  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker  # noqa: E402

from fluxgate.config import Settings  # noqa: E402
from fluxgate.core.billing.pricing import calc_token_cost_micros  # noqa: E402
from fluxgate.core.billing.tokenizer import estimate_prompt_tokens  # noqa: E402
from fluxgate.storage.mysql.models import LedgerChangeType, QuotaLedger, RequestLog, Tenant  # noqa: E402
from fluxgate.storage.mysql.session import close_mysql, init_mysql  # noqa: E402
from fluxgate.storage.redis.lua_registry import get_lua_registry  # noqa: E402
from fluxgate.workers import (  # noqa: E402
    BILLING_GROUP_NAME,
    BILLING_STREAM_KEY,
    LOG_GROUP_NAME,
    LOG_STREAM_KEY,
    WORKER_READY_FILENAME,
    Reconciler,
)

BUSINESS_TABLES: tuple[str, ...] = (
    "request_logs",
    "quota_ledgers",
    "channel_models",
    "upstream_channels",
    "api_keys",
    "model_pricings",
    "tenants",
)

REDIS_BENCH_PREFIXES: tuple[str, ...] = (
    "auth:",
    "rl:",
    "conc:",
    "quota:",
    "cb:",
    "metrics:",
    "stream:",
    "channel:",
    "test:",
)

SUITE1_MOCK_CONFIG: dict[str, Any] = {
    "first_token_delay_ms": 5,
    "first_token_jitter_ms": 0,
    "tokens_per_second": 0.0,
    "output_tokens": 16,
    "include_usage": True,
}


@dataclass(slots=True)
class ManagedSubprocess:
    """受控本地子进程句柄及其日志文件句柄。"""

    name: str
    proc: subprocess.Popen[bytes]
    log_path: Path
    log_handle: IO[bytes]

    def read_log_tail(self, max_chars: int = 4000) -> str:
        with contextlib.suppress(OSError):
            self.log_handle.flush()
            text_content = self.log_path.read_text(encoding="utf-8", errors="replace")
            return text_content[-max_chars:]
        return ""


def _allocate_free_ports(count: int) -> list[int]:
    sockets: list[socket.socket] = []
    ports: list[int] = []
    try:
        while len(ports) < count:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
            if port not in ports:
                sockets.append(sock)
                ports.append(port)
            else:
                sock.close()
        return ports
    finally:
        for s in sockets:
            with contextlib.suppress(OSError):
                s.close()


def _spawn_managed_process(
    name: str,
    cmd: Sequence[str],
    *,
    env: Mapping[str, str],
    log_dir: Path,
) -> ManagedSubprocess:
    log_path = log_dir / f"{name}.log"
    log_handle = log_path.open("wb")
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    try:
        proc = subprocess.Popen(
            list(cmd),
            cwd=str(_REPO_ROOT),
            env=dict(env),
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )
    except Exception:
        log_handle.close()
        raise
    return ManagedSubprocess(name=name, proc=proc, log_path=log_path, log_handle=log_handle)


def _stop_managed_process(managed: ManagedSubprocess) -> None:
    proc = managed.proc
    try:
        if proc.poll() is None:
            if sys.platform == "win32":
                ctrl_break = getattr(signal, "CTRL_BREAK_EVENT", None)
                if ctrl_break is not None:
                    with contextlib.suppress(OSError, ValueError):
                        proc.send_signal(ctrl_break)
                    try:
                        proc.wait(timeout=5.0)
                    except subprocess.TimeoutExpired:
                        pass
            if proc.poll() is None:
                with contextlib.suppress(OSError):
                    proc.terminate()
                try:
                    proc.wait(timeout=4.0)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(OSError):
                        proc.kill()
                    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                        proc.wait(timeout=2.0)
    finally:
        with contextlib.suppress(OSError):
            managed.log_handle.close()


async def _wait_http_ok(
    url: str,
    managed: ManagedSubprocess,
    *,
    timeout_s: float = 25.0,
) -> None:
    deadline = time.perf_counter() + timeout_s
    async with httpx.AsyncClient(timeout=1.5) as client:
        while time.perf_counter() < deadline:
            rc = managed.proc.poll()
            if rc is not None:
                tail = managed.read_log_tail()
                raise RuntimeError(
                    f"Subprocess '{managed.name}' exited prematurely (code={rc}):\n{tail}"
                )
            try:
                resp = await client.get(url)
                if resp.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.08)
    tail = managed.read_log_tail()
    raise TimeoutError(f"Timed out waiting for '{managed.name}' health endpoint {url}:\n{tail}")


async def _wait_worker_ready(
    ready_file: Path,
    managed: ManagedSubprocess,
    *,
    timeout_s: float = 25.0,
) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        rc = managed.proc.poll()
        if rc is not None:
            tail = managed.read_log_tail()
            raise RuntimeError(
                f"Subprocess '{managed.name}' exited prematurely (code={rc}):\n{tail}"
            )
        if ready_file.is_file():
            return
        await asyncio.sleep(0.08)
    tail = managed.read_log_tail()
    raise TimeoutError(f"Timed out waiting for workers ready file {ready_file}:\n{tail}")


def _get_existing_tables(sync_conn: Connection) -> set[str]:
    return set(sa_inspect(sync_conn).get_table_names())


async def cleanup_benchmark_storage(engine: AsyncEngine, redis_client: Redis) -> None:
    """清空业务表压测数据与受测 Redis Key 前缀（保持迁移版本与无关数据不受影响）。"""
    async with engine.begin() as conn:
        for table in BUSINESS_TABLES:
            await conn.execute(text(f"DELETE FROM {table}"))
    for prefix in REDIS_BENCH_PREFIXES:
        keys = [k async for k in redis_client.scan_iter(match=f"{prefix}*", count=500)]
        if keys:
            await redis_client.delete(*keys)


async def ensure_empty_or_clean_storage(
    mysql_engine: AsyncEngine,
    redis_client: Redis,
    *,
    force_clean: bool = False,
) -> None:
    """核验 7 张业务表已创建且 MySQL / Redis 业务前缀为空；非空无 ``--force-clean`` 时拒绝执行。"""
    async with mysql_engine.connect() as conn:
        existing_tables = await conn.run_sync(_get_existing_tables)

    missing_tables = sorted(set(BUSINESS_TABLES) - existing_tables)
    if missing_tables:
        missing_details = ", ".join(missing_tables)
        raise RuntimeError(
            f"Missing required MySQL business tables ({missing_details}). "
            "Please run 'alembic upgrade head' before running benchmarks."
        )

    non_empty_tables: dict[str, int] = {}
    async with mysql_engine.connect() as conn:
        for table in BUSINESS_TABLES:
            count_val = await conn.scalar(text(f"SELECT COUNT(*) FROM {table}"))
            row_count = int(count_val or 0)
            if row_count > 0:
                non_empty_tables[table] = row_count

    non_empty_prefixes: dict[str, int] = {}
    for prefix in REDIS_BENCH_PREFIXES:
        key_count = 0
        async for _ in redis_client.scan_iter(match=f"{prefix}*", count=500):
            key_count += 1
        if key_count > 0:
            non_empty_prefixes[prefix] = key_count

    if non_empty_tables or non_empty_prefixes:
        if not force_clean:
            parts: list[str] = []
            if non_empty_tables:
                tbl_str = ", ".join(f"{tbl}={cnt}" for tbl, cnt in sorted(non_empty_tables.items()))
                parts.append(f"mysql_tables=[{tbl_str}]")
            if non_empty_prefixes:
                pfx_str = ", ".join(
                    f"{pfx}*={cnt}" for pfx, cnt in sorted(non_empty_prefixes.items())
                )
                parts.append(f"redis_prefixes=[{pfx_str}]")
            joined_details = "; ".join(parts)
            raise RuntimeError(
                f"Refusing to run benchmarks on non-empty storage ({joined_details}). "
                "Use an isolated empty MySQL/Redis test container or pass --force-clean explicitly."
            )
        await cleanup_benchmark_storage(mysql_engine, redis_client)


async def _run_locust_headless_subprocess(
    cmd: Sequence[str],
    *,
    env: Mapping[str, str],
    duration_s: float,
    grace_timeout_s: float = 30.0,
) -> tuple[int, str, str]:
    """异步执行 ``locust --headless``，超时或取消时强制强杀并等待回收，防止孤儿进程锁住 CSV。"""
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(_REPO_ROOT),
        env=dict(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        creationflags=creationflags,
    )
    timeout_s = duration_s + grace_timeout_s
    try:
        async with asyncio.timeout(timeout_s):
            stdout_bytes, stderr_bytes = await proc.communicate()
    except TimeoutError as exc:
        raise TimeoutError(
            f"Locust headless subprocess timed out after {timeout_s:.1f}s (duration_s={duration_s})"
        ) from exc
    finally:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
            with contextlib.suppress(Exception):
                await asyncio.shield(proc.wait())

    rc = proc.returncode if proc.returncode is not None else -1
    return (
        rc,
        stdout_bytes.decode("utf-8", errors="replace"),
        stderr_bytes.decode("utf-8", errors="replace"),
    )


def parse_prometheus_snapshot(raw_metrics: str) -> dict[str, Any]:
    """从 ``GET /metrics`` 文本提取关键网关指标快照。"""
    http_requests_total = 0.0
    proxy_requests_total = 0.0
    ratelimit_rejected_total = 0.0
    quota_rejected_total = 0.0
    redis_scrape_up: float | None = None
    stream_backlog: dict[str, float] = {}
    stream_pending: dict[str, float] = {}

    for raw_line in raw_metrics.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        metric_expr, val_str = parts[0], parts[1]
        try:
            val = float(val_str)
        except ValueError:
            continue

        if metric_expr.startswith("fluxgate_http_requests_total{"):
            http_requests_total += val
        elif metric_expr.startswith("fluxgate_proxy_requests_total{"):
            proxy_requests_total += val
        elif metric_expr.startswith("fluxgate_ratelimit_rejected_total{"):
            ratelimit_rejected_total += val
        elif metric_expr.startswith("fluxgate_quota_rejected_total{"):
            quota_rejected_total += val
        elif metric_expr == "fluxgate_redis_scrape_up":
            redis_scrape_up = val
        elif metric_expr.startswith('fluxgate_stream_backlog_entries{stream="'):
            label = metric_expr.split('stream="', 1)[1].split('"', 1)[0]
            stream_backlog[label] = val
        elif metric_expr.startswith("fluxgate_stream_pending_entries{"):
            stream_pending[metric_expr] = val

    return {
        "fluxgate_http_requests_total": round(http_requests_total, 1),
        "fluxgate_proxy_requests_total": round(proxy_requests_total, 1),
        "fluxgate_ratelimit_rejected_total": round(ratelimit_rejected_total, 1),
        "fluxgate_quota_rejected_total": round(quota_rejected_total, 1),
        "fluxgate_redis_scrape_up": redis_scrape_up,
        "stream_backlog_entries": stream_backlog,
        "stream_pending_entries": stream_pending,
    }


async def _configure_mock(
    mock_url: str,
    config_payload: Mapping[str, Any],
    *,
    reset_stats: bool = True,
) -> dict[str, Any]:
    async with httpx.AsyncClient(base_url=mock_url, timeout=10.0) as client:
        put_resp = await client.put("/mock/config", json=dict(config_payload))
        if put_resp.status_code != 200:
            raise RuntimeError(
                f"PUT {mock_url}/mock/config failed ({put_resp.status_code}): {put_resp.text}"
            )
        if reset_stats:
            rst_resp = await client.post("/mock/reset")
            if rst_resp.status_code != 200:
                raise RuntimeError(f"POST {mock_url}/mock/reset failed ({rst_resp.status_code})")
        body = put_resp.json()
        return dict(body) if isinstance(body, Mapping) else {}


async def _fetch_mock_stats(mock_url: str) -> dict[str, Any]:
    async with httpx.AsyncClient(base_url=mock_url, timeout=10.0) as client:
        resp = await client.get("/mock/stats")
        resp.raise_for_status()
        data = resp.json()
        return dict(data) if isinstance(data, Mapping) else {}


async def _is_stream_group_drained(
    redis_client: Redis,
    stream_key: str,
    group_name: str,
) -> bool:
    try:
        stream_info: Any = await redis_client.xinfo_stream(stream_key)
    except ResponseError as exc:
        if "no such key" in str(exc).lower():
            return True
        raise

    last_gen = str(stream_info.get("last-generated-id") or "0-0")
    if last_gen in {"0-0", "0", ""}:
        return True

    groups: Any = await redis_client.xinfo_groups(stream_key)
    for grp in groups:
        if isinstance(grp, Mapping) and str(grp.get("name")) == group_name:
            pending = int(grp.get("pending") or 0)
            lag_raw = grp.get("lag")
            last_delivered = str(grp.get("last-delivered-id") or "0-0")
            lag_ok = (int(lag_raw) == 0) if lag_raw is not None else (last_delivered == last_gen)
            return pending == 0 and lag_ok and last_delivered == last_gen
    return False


async def _wait_workers_drained(
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    *,
    tenant_ids: Sequence[int],
    expected_consume_count: int | None = None,
    timeout_s: float = 120.0,
) -> tuple[int, int]:
    """等待在途预占归零、Redis Streams 消费组全部 ACK 排空且 MySQL 流水/日志行数稳定。"""
    deadline = time.perf_counter() + timeout_s
    stable_streak = 0
    last_counts: tuple[int, int] | None = None

    while time.perf_counter() < deadline:
        inflight = int(await redis_client.zcard("quota:inflight_zset"))
        billing_ok = await _is_stream_group_drained(
            redis_client, BILLING_STREAM_KEY, BILLING_GROUP_NAME
        )
        logs_ok = await _is_stream_group_drained(redis_client, LOG_STREAM_KEY, LOG_GROUP_NAME)

        async with session_factory() as session:
            ledger_cnt = int(
                (
                    await session.scalar(
                        select(func.count())
                        .select_from(QuotaLedger)
                        .where(
                            QuotaLedger.tenant_id.in_(tenant_ids),
                            QuotaLedger.change_type == LedgerChangeType.CONSUME.value,
                        )
                    )
                )
                or 0
            )
            reqlog_cnt = int(
                (
                    await session.scalar(
                        select(func.count())
                        .select_from(RequestLog)
                        .where(RequestLog.tenant_id.in_(tenant_ids))
                    )
                )
                or 0
            )

        counts_match_expected = (
            True
            if expected_consume_count is None
            else (ledger_cnt == expected_consume_count and reqlog_cnt == expected_consume_count)
        )
        cur_counts = (ledger_cnt, reqlog_cnt)
        if inflight == 0 and billing_ok and logs_ok and counts_match_expected:
            if cur_counts == last_counts:
                stable_streak += 1
                if stable_streak >= 2:
                    return cur_counts
            else:
                stable_streak = 1
        else:
            stable_streak = 0
        last_counts = cur_counts
        await asyncio.sleep(0.08)

    raise TimeoutError(
        f"Timed out waiting for BillingConsumer/LogBatchWriter drain "
        f"(last_counts={last_counts}, expected={expected_consume_count})"
    )


async def _send_chat_request(
    client: httpx.AsyncClient,
    *,
    api_key: str,
    model: str,
    messages: list[dict[str, str]],
    stream: bool,
    max_tokens: int = 32,
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": f"Bearer {api_key}"}
    payload = {
        "model": model,
        "messages": messages,
        "stream": stream,
        "max_tokens": max_tokens,
    }
    if not stream:
        resp = await client.post("/v1/chat/completions", headers=headers, json=payload)
        try:
            body = resp.json()
        except ValueError:
            body = {}
        return resp.status_code, (dict(body) if isinstance(body, Mapping) else {})

    t0 = time.perf_counter()
    async with client.stream("POST", "/v1/chat/completions", headers=headers, json=payload) as resp:
        if resp.status_code != 200:
            raw_bytes = await resp.aread()
            try:
                err_body = json.loads(raw_bytes)
            except ValueError:
                err_body = {}
            return resp.status_code, (dict(err_body) if isinstance(err_body, Mapping) else {})

        chunks = [chunk async for chunk in resp.aiter_bytes()]
        parsed_sse = consume_sse_chunks(chunks, t0=t0)
        if not parsed_sse.ok:
            return 599, {
                "error": {
                    "code": parsed_sse.error_code,
                    "message": parsed_sse.error_message,
                }
            }
        return 200, {"ttft_ms": parsed_sse.ttft_ms, "total_ms": parsed_sse.total_ms}


# ============================================================================
# 套件 1：并发阶梯吞吐与尾延迟实测（Locust Headless）
# ============================================================================


async def _run_suite_1_locust_ladder(
    *,
    gateway_url: str,
    admin_token: str,
    primary_mock_url: str,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    temp_dir: Path,
    base_env: Mapping[str, str],
    quick: bool,
) -> dict[str, Any]:
    applied_mock_cfg = await _configure_mock(primary_mock_url, SUITE1_MOCK_CONFIG, reset_stats=True)

    manifest = await seed_environment(
        SeedConfig(
            gateway_url=gateway_url,
            admin_token=admin_token,
            primary_upstream_url=primary_mock_url,
            logical_model="gpt-4o-mini",
            upstream_model="mock-gpt-4o-mini",
            tenants=4,
            balance_micros=5_000_000_000,
            rpm_limit=1_000_000,
            tpm_limit=1_000_000_000,
            concurrency_limit=5_000,
            input_micros_per_1m=150_000,
            output_micros_per_1m=600_000,
            default_max_tokens=256,
            tenant_name_prefix="s1-bench",
        )
    )
    seed_file = temp_dir / "suite1_seed.json"
    seed_file.write_text(
        json.dumps(manifest.to_dict(mask_keys=False), indent=2),
        encoding="utf-8",
    )

    # 预热分词器与多级鉴权/定价缓存，消除首请求懒加载冷抖动
    async with httpx.AsyncClient(base_url=gateway_url, timeout=15.0) as warm_client:
        for tenant in manifest.tenants:
            auth_hdr = {"Authorization": f"Bearer {tenant.api_key}"}
            await warm_client.get("/v1/models", headers=auth_hdr)
            await _send_chat_request(
                warm_client,
                api_key=tenant.api_key,
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "warmup"}],
                stream=False,
                max_tokens=8,
            )

    ladder: list[tuple[int, int]] = [(6, 3)] if quick else [(20, 12), (50, 12), (100, 12)]
    step_reports: list[dict[str, Any]] = []

    for users, duration_s in ladder:
        csv_prefix = temp_dir / f"locust_u{users}"
        locust_env = dict(base_env)
        locust_env.update(
            {
                "BENCH_SEED_FILE": str(seed_file),
                "BENCH_MODEL": "gpt-4o-mini",
                "BENCH_MAX_TOKENS": "32",
                "BENCH_WAIT_MIN_S": "0.0",
                "BENCH_WAIT_MAX_S": "0.0",
                "BENCH_ALLOW_429": "0",
                "BENCH_ALLOW_402": "0",
            }
        )
        cmd = [
            sys.executable,
            "-m",
            "locust",
            "-f",
            str(_REPO_ROOT / "benchmarks" / "locustfile.py"),
            "--headless",
            "--host",
            gateway_url,
            "-u",
            str(users),
            "-r",
            str(users),
            "--run-time",
            f"{duration_s}s",
            "--stop-timeout",
            "5",
            "--csv",
            str(csv_prefix),
            "--only-summary",
        ]
        rc, stdout_text, stderr_text = await _run_locust_headless_subprocess(
            cmd,
            env=locust_env,
            duration_s=duration_s,
        )
        stats_csv_path = Path(f"{csv_prefix}_stats.csv")
        if not stats_csv_path.is_file():
            raise RuntimeError(
                f"Locust failed to generate {stats_csv_path} (rc={rc}):\n"
                f"STDOUT:\n{stdout_text[-2000:]}\nSTDERR:\n{stderr_text[-2000:]}"
            )

        summary = parse_locust_stats_csv(stats_csv_path)
        if summary.total_requests <= 0:
            raise AssertionError(f"Locust u={users} recorded 0 total HTTP requests")
        if summary.failure_count != 0:
            raise AssertionError(
                f"Locust u={users} recorded {summary.failure_count} unexpected failures:\n"
                f"STDERR:\n{stderr_text[-2000:]}"
            )

        async with httpx.AsyncClient(base_url=gateway_url, timeout=10.0) as m_client:
            m_resp = await m_client.get("/metrics")
            m_resp.raise_for_status()
            metrics_snap = parse_prometheus_snapshot(m_resp.text)

        step_reports.append(
            {
                "users": users,
                "duration_s": duration_s,
                "locust_exit_code": rc,
                **summary.to_dict(),
                "metrics_snapshot": metrics_snap,
            }
        )

    # 排空套件 1 异步账务与请求日志队列，避免后台落库 I/O 干扰后续套件并核验零丢账
    drain_t0 = time.perf_counter()
    s1_tids = [t.tenant_id for t in manifest.tenants]
    s1_ledger_cnt, s1_reqlog_cnt = await _wait_workers_drained(
        session_factory,
        redis_client,
        tenant_ids=s1_tids,
        expected_consume_count=None,
        timeout_s=180.0,
    )
    drain_elapsed_s = round(time.perf_counter() - drain_t0, 3)

    return {
        "mock_config": applied_mock_cfg,
        "task_weights": {"stream": 70, "sync": 25, "models": 5},
        "steps": step_reports,
        "async_persistence_drain": {
            "drain_elapsed_seconds": drain_elapsed_s,
            "persisted_consume_ledgers": s1_ledger_cnt,
            "persisted_request_logs": s1_reqlog_cnt,
        },
        "all_steps_zero_failures": all(s["failure_count"] == 0 for s in step_reports),
    }


# ============================================================================
# 套件 2：多维原子限流准确率实测（RPM / TPM / 并发活跃流租约）
# ============================================================================


async def _run_suite_2_rate_limits(
    *,
    gateway_url: str,
    admin_token: str,
    primary_mock_url: str,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
) -> dict[str, Any]:
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=gateway_url, limits=limits, timeout=20.0) as client:
        # 2A. RPM 滑动窗口精准度：rpm_limit=20，并发 50 请求 -> 严格 20x200 + 30x429(requests)
        await _configure_mock(
            primary_mock_url,
            {
                "first_token_delay_ms": 2,
                "first_token_jitter_ms": 0,
                "tokens_per_second": 0.0,
                "output_tokens": 4,
                "include_usage": True,
            },
            reset_stats=True,
        )
        rpm_seed = await seed_environment(
            SeedConfig(
                gateway_url=gateway_url,
                admin_token=admin_token,
                primary_upstream_url=primary_mock_url,
                logical_model="gpt-4o-mini-rl-rpm",
                upstream_model="mock-gpt-4o-mini",
                tenants=1,
                balance_micros=100_000_000,
                rpm_limit=20,
                tpm_limit=10_000_000,
                concurrency_limit=500,
                tenant_name_prefix="s2-rpm",
            ),
            client=client,
        )
        rpm_key = rpm_seed.tenants[0].api_key
        # 用 GET /healthz 建连预热 TCP 池而不消耗 RPM 配额
        await asyncio.gather(*(client.get("/healthz") for _ in range(16)))

        rpm_messages = [{"role": "user", "content": "rpm burst check"}]
        rpm_results = await asyncio.gather(
            *(
                _send_chat_request(
                    client,
                    api_key=rpm_key,
                    model="gpt-4o-mini-rl-rpm",
                    messages=rpm_messages,
                    stream=False,
                    max_tokens=8,
                )
                for _ in range(50)
            )
        )
        rpm_200 = sum(1 for code, _ in rpm_results if code == 200)
        rpm_429 = sum(
            1
            for code, body in rpm_results
            if code == 429
            and isinstance(body.get("error"), Mapping)
            and body["error"].get("code") == "rate_limit_exceeded"
            and body["error"].get("param") == "requests"
        )
        if rpm_200 != 20 or rpm_429 != 30:
            raise AssertionError(
                f"RPM accuracy check failed: expected 20x200 & 30x429(requests), "
                f"got 200={rpm_200}, 429_requests={rpm_429}"
            )

        # 2B. TPM 令牌桶精准度：容量恰好够 3 次预估额，并发 10 请求 -> 3x200 & 7x429(tokens)
        tpm_messages = [{"role": "user", "content": "tpm token bucket precision test"}]
        prompt_est = await estimate_prompt_tokens(tpm_messages)
        tpm_req_max_tokens = 100
        single_est_tokens = prompt_est + tpm_req_max_tokens
        tpm_bucket_limit = 3 * single_est_tokens

        await _configure_mock(
            primary_mock_url,
            {
                "first_token_delay_ms": 350,
                "first_token_jitter_ms": 0,
                "tokens_per_second": 0.0,
                "output_tokens": tpm_req_max_tokens,
                "include_usage": True,
            },
            reset_stats=True,
        )
        tpm_seed = await seed_environment(
            SeedConfig(
                gateway_url=gateway_url,
                admin_token=admin_token,
                primary_upstream_url=primary_mock_url,
                logical_model="gpt-4o-mini-rl-tpm",
                upstream_model="mock-gpt-4o-mini",
                tenants=1,
                balance_micros=100_000_000,
                rpm_limit=10_000,
                tpm_limit=tpm_bucket_limit,
                concurrency_limit=500,
                tenant_name_prefix="s2-tpm",
            ),
            client=client,
        )
        tpm_key = tpm_seed.tenants[0].api_key
        tpm_results = await asyncio.gather(
            *(
                _send_chat_request(
                    client,
                    api_key=tpm_key,
                    model="gpt-4o-mini-rl-tpm",
                    messages=tpm_messages,
                    stream=False,
                    max_tokens=tpm_req_max_tokens,
                )
                for _ in range(10)
            )
        )
        tpm_200 = sum(1 for code, _ in tpm_results if code == 200)
        tpm_429 = sum(
            1
            for code, body in tpm_results
            if code == 429
            and isinstance(body.get("error"), Mapping)
            and body["error"].get("code") == "rate_limit_exceeded"
            and body["error"].get("param") == "tokens"
        )
        if tpm_200 != 3 or tpm_429 != 7:
            raise AssertionError(
                f"TPM accuracy check failed: expected 3x200 & 7x429(tokens), "
                f"got 200={tpm_200}, 429_tokens={tpm_429}"
            )

        # 2C. 租户并发活跃流租约精准度：concurrency_limit=4，慢上游下并发发起 16 条 SSE 流
        await _configure_mock(
            primary_mock_url,
            {
                "first_token_delay_ms": 400,
                "first_token_jitter_ms": 0,
                "tokens_per_second": 40.0,
                "output_tokens": 8,
                "include_usage": True,
            },
            reset_stats=True,
        )
        conc_seed = await seed_environment(
            SeedConfig(
                gateway_url=gateway_url,
                admin_token=admin_token,
                primary_upstream_url=primary_mock_url,
                logical_model="gpt-4o-mini-rl-conc",
                upstream_model="mock-gpt-4o-mini",
                tenants=1,
                balance_micros=100_000_000,
                rpm_limit=10_000,
                tpm_limit=10_000_000,
                concurrency_limit=4,
                tenant_name_prefix="s2-conc",
            ),
            client=client,
        )
        conc_tid = conc_seed.tenants[0].tenant_id
        conc_key = conc_seed.tenants[0].api_key

        conc_results = await asyncio.gather(
            *(
                _send_chat_request(
                    client,
                    api_key=conc_key,
                    model="gpt-4o-mini-rl-conc",
                    messages=[{"role": "user", "content": f"stream lease {idx}"}],
                    stream=True,
                    max_tokens=8,
                )
                for idx in range(16)
            )
        )
        conc_200 = sum(1 for code, _ in conc_results if code == 200)
        conc_429 = sum(
            1
            for code, body in conc_results
            if code == 429
            and isinstance(body.get("error"), Mapping)
            and body["error"].get("code") == "rate_limit_exceeded"
            and body["error"].get("param") == "concurrency"
        )
        if not (1 <= conc_200 <= 4) or conc_200 + conc_429 != 16:
            raise AssertionError(
                f"Concurrency lease accuracy check failed: got 200={conc_200}, "
                f"429_concurrency={conc_429}"
            )

        # 等待异步 shield 结算释放并发槽，验证 ZCARD conc:tenant:{tid} == 0
        conc_key_redis = f"conc:tenant:{conc_tid}"
        final_zcard = -1
        for _ in range(60):
            final_zcard = int(await redis_client.zcard(conc_key_redis))
            if final_zcard == 0:
                break
            await asyncio.sleep(0.05)
        if final_zcard != 0:
            raise AssertionError(
                f"Concurrency lease leaked: ZCARD {conc_key_redis} == {final_zcard} != 0"
            )

        s2_tids = [
            rpm_seed.tenants[0].tenant_id,
            tpm_seed.tenants[0].tenant_id,
            conc_tid,
        ]
        await _wait_workers_drained(
            session_factory,
            redis_client,
            tenant_ids=s2_tids,
            expected_consume_count=rpm_200 + tpm_200 + conc_200,
            timeout_s=60.0,
        )

    return {
        "rpm_sliding_window": {
            "rpm_limit": 20,
            "concurrent_requests": 50,
            "status_200_count": rpm_200,
            "status_429_count": rpm_429,
            "accuracy": 1.0 if (rpm_200 == 20 and rpm_429 == 30) else 0.0,
        },
        "tpm_token_bucket": {
            "single_request_est_tokens": single_est_tokens,
            "tpm_limit": tpm_bucket_limit,
            "concurrent_requests": 10,
            "status_200_count": tpm_200,
            "status_429_count": tpm_429,
            "accuracy": 1.0 if (tpm_200 == 3 and tpm_429 == 7) else 0.0,
        },
        "tenant_concurrency_lease": {
            "tenant_id": conc_tid,
            "concurrency_limit": 4,
            "concurrent_sse_streams": 16,
            "status_200_count": conc_200,
            "status_429_count": conc_429,
            "final_conc_zcard": final_zcard,
            "zero_lease_leak": final_zcard == 0,
        },
        "all_assertions_passed": True,
    }


# ============================================================================
# 套件 3：高并发紧预算“零超扣”与第 1.3 节不变式数学证明
# ============================================================================


async def _run_suite_3_zero_overdraft(
    *,
    gateway_url: str,
    admin_token: str,
    primary_mock_url: str,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    settings: Settings,
) -> dict[str, Any]:
    await _configure_mock(
        primary_mock_url,
        {
            "first_token_delay_ms": 12,
            "first_token_jitter_ms": 0,
            "tokens_per_second": 0.0,
            "output_tokens": 16,
            "include_usage": True,
        },
        reset_stats=True,
    )

    input_price = 2_000_000
    output_price = 8_000_000
    req_max_tokens = 32
    tight_messages = [
        {"role": "user", "content": "Verify strict zero overdraft invariant under burst load."}
    ]
    prompt_est = await estimate_prompt_tokens(tight_messages)
    max_freeze = calc_token_cost_micros(prompt_est, req_max_tokens, input_price, output_price)
    initial_balance = 4 * max_freeze + 17

    limits = httpx.Limits(max_connections=250, max_keepalive_connections=120)
    async with httpx.AsyncClient(base_url=gateway_url, limits=limits, timeout=30.0) as client:
        tight_seed = await seed_environment(
            SeedConfig(
                gateway_url=gateway_url,
                admin_token=admin_token,
                primary_upstream_url=primary_mock_url,
                logical_model="gpt-4o-mini-tight",
                upstream_model="mock-gpt-4o-mini",
                tenants=5,
                balance_micros=initial_balance,
                rpm_limit=100_000,
                tpm_limit=100_000_000,
                concurrency_limit=500,
                input_micros_per_1m=input_price,
                output_micros_per_1m=output_price,
                default_max_tokens=64,
                tenant_name_prefix="s3-tight",
            ),
            client=client,
        )
        tenant_entries = tight_seed.tenants
        tenant_ids = [t.tenant_id for t in tenant_entries]
        balance_keys = [f"quota:balance:{tid}" for tid in tenant_ids]

        # 启动 10ms 间隔高频协程持续采样 5 个租户在途 Redis 余额
        sampled_values: list[int] = []
        sample_ticks = 0
        stop_sampling = asyncio.Event()

        async def _sample_once() -> None:
            nonlocal sample_ticks
            raw_vals = await redis_client.mget(balance_keys)
            sample_ticks += 1
            for raw in raw_vals:
                if raw is not None:
                    sampled_values.append(int(raw))

        async def _sampler_loop() -> None:
            while not stop_sampling.is_set():
                await _sample_once()
                await asyncio.sleep(0.01)
            await _sample_once()

        sampler_task = asyncio.create_task(_sampler_loop())
        try:
            # 5 个租户共并发轰击 150 个混合流式/非流式请求（每租户 30 个：15 流式 + 15 非流式）
            coroutines = []
            stream_sent = 0
            sync_sent = 0
            for req_idx in range(150):
                tenant = tenant_entries[req_idx % len(tenant_entries)]
                use_stream = (req_idx // len(tenant_entries)) % 2 == 0
                if use_stream:
                    stream_sent += 1
                else:
                    sync_sent += 1
                coroutines.append(
                    _send_chat_request(
                        client,
                        api_key=tenant.api_key,
                        model="gpt-4o-mini-tight",
                        messages=tight_messages,
                        stream=use_stream,
                        max_tokens=req_max_tokens,
                    )
                )
            burst_results = await asyncio.gather(*coroutines)
        finally:
            stop_sampling.set()
            await sampler_task

    status_200 = sum(1 for code, _ in burst_results if code == 200)
    status_402 = sum(
        1
        for code, body in burst_results
        if code == 402
        and isinstance(body.get("error"), Mapping)
        and body["error"].get("code") == "insufficient_quota"
    )
    unexpected = len(burst_results) - status_200 - status_402
    if unexpected != 0:
        bad_codes = [code for code, _ in burst_results if code not in {200, 402}]
        raise AssertionError(
            f"Tight-budget burst returned {unexpected} unexpected status codes: {bad_codes[:10]}"
        )
    if status_200 < 20 or status_402 == 0:
        raise AssertionError(
            f"Unexpected tight-budget outcome distribution: 200={status_200}, 402={status_402}"
        )

    await _wait_workers_drained(
        session_factory,
        redis_client,
        tenant_ids=tenant_ids,
        expected_consume_count=status_200,
        timeout_s=120.0,
    )

    # 显式触发一轮 Reconciler.run_once() 对账核验
    registry = get_lua_registry(redis_client)
    await registry.preload()
    reconciler = Reconciler(session_factory, redis_client, settings, registry=registry)
    reconcile_stats = await reconciler.run_once()
    for _ in range(30):
        if reconcile_stats.lock_acquired:
            break
        await asyncio.sleep(0.1)
        reconcile_stats = await reconciler.run_once()
    if not reconcile_stats.lock_acquired:
        raise RuntimeError("Failed to acquire Reconciler distributed lock during Suite 3")

    audit_records: list[TenantTightBudgetRecord] = []
    async with session_factory() as session:
        for t_entry in tenant_entries:
            tid = t_entry.tenant_id
            mysql_bal_raw = await session.scalar(
                select(Tenant.balance_micros).where(Tenant.id == tid)
            )
            if mysql_bal_raw is None:
                raise AssertionError(f"Tenant {tid} missing in MySQL")

            ledger_row = (
                await session.execute(
                    select(
                        func.coalesce(func.sum(QuotaLedger.amount_micros), 0),
                        func.count(QuotaLedger.id),
                    ).where(
                        QuotaLedger.tenant_id == tid,
                        QuotaLedger.change_type == LedgerChangeType.CONSUME.value,
                    )
                )
            ).one()
            reqlog_row = (
                await session.execute(
                    select(
                        func.coalesce(func.sum(RequestLog.cost_micros), 0),
                        func.count(RequestLog.id),
                    ).where(RequestLog.tenant_id == tid)
                )
            ).one()

            raw_redis_bal = await redis_client.get(f"quota:balance:{tid}")
            redis_bal = int(raw_redis_bal) if raw_redis_bal is not None else None

            audit_records.append(
                TenantTightBudgetRecord(
                    tenant_id=tid,
                    initial_balance_micros=initial_balance,
                    final_mysql_balance_micros=int(mysql_bal_raw),
                    final_redis_balance_micros=redis_bal,
                    consume_ledger_sum_micros=int(ledger_row[0]),
                    consume_ledger_count=int(ledger_row[1]),
                    request_log_cost_sum_micros=int(reqlog_row[0]),
                    request_log_count=int(reqlog_row[1]),
                )
            )

    audit_report = verify_tight_budget_invariants(
        audit_records,
        sampled_redis_balances=sampled_values,
        reconciler_drift_count=reconcile_stats.drift_detected_count,
    )
    if not audit_report.passed:
        raise AssertionError(
            f"Suite 3 zero-overdraft / Section 1.3 invariant violations: {audit_report.violations}"
        )

    return {
        "tenant_count": len(tenant_entries),
        "total_requests_sent": len(burst_results),
        "stream_requests_sent": stream_sent,
        "sync_requests_sent": sync_sent,
        "prompt_tokens_estimated": prompt_est,
        "max_freeze_micros": max_freeze,
        "initial_balance_per_tenant_micros": initial_balance,
        "status_200_count": status_200,
        "status_402_count": status_402,
        "unexpected_status_count": unexpected,
        "redis_balance_sampling": {
            "interval_ms": 10,
            "sample_ticks": sample_ticks,
            "total_tenant_samples": len(sampled_values),
            "min_sampled_redis_balance_micros": audit_report.min_sampled_redis_balance_micros,
            "negative_sample_count": audit_report.negative_sample_count,
        },
        "reconciler": {
            "lock_acquired": reconcile_stats.lock_acquired,
            "tenants_checked": reconcile_stats.tenants_checked,
            "drift_detected_count": reconcile_stats.drift_detected_count,
            "tenants_repaired": reconcile_stats.tenants_repaired,
            "max_abs_drift_micros": reconcile_stats.max_abs_drift_micros,
        },
        "audit": audit_report.to_dict(),
        "all_invariants_passed": audit_report.passed,
    }


# ============================================================================
# 套件 4：主渠道故障注入无感切换与分布式三态熔断自愈实测
# ============================================================================


async def _redis_now_ms(redis_client: Redis) -> int:
    sec, usec = await redis_client.time()
    return int(sec) * 1000 + int(usec) // 1000


async def _run_suite_4_failover_and_circuit_breaker(
    *,
    gateway_url: str,
    admin_token: str,
    primary_mock_url: str,
    backup_mock_url: str,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    cb_failure_threshold: int,
    cb_open_cooldown_seconds: int,
) -> dict[str, Any]:
    await _configure_mock(
        backup_mock_url,
        {
            "first_token_delay_ms": 5,
            "first_token_jitter_ms": 0,
            "tokens_per_second": 0.0,
            "output_tokens": 8,
            "include_usage": True,
            "faults": {"server_error_prob": 0.0},
        },
        reset_stats=True,
    )
    await _configure_mock(
        primary_mock_url,
        {
            "first_token_delay_ms": 2,
            "first_token_jitter_ms": 0,
            "tokens_per_second": 0.0,
            "output_tokens": 8,
            "include_usage": True,
            "faults": {"server_error_prob": 1.0},
        },
        reset_stats=True,
    )

    limits = httpx.Limits(max_connections=150, max_keepalive_connections=80)
    async with httpx.AsyncClient(base_url=gateway_url, limits=limits, timeout=20.0) as client:
        ha_seed = await seed_environment(
            SeedConfig(
                gateway_url=gateway_url,
                admin_token=admin_token,
                primary_upstream_url=primary_mock_url,
                backup_upstream_url=backup_mock_url,
                logical_model="gpt-4o-mini-ha",
                upstream_model="mock-gpt-4o-mini",
                tenants=1,
                balance_micros=200_000_000,
                rpm_limit=100_000,
                tpm_limit=100_000_000,
                concurrency_limit=500,
                tenant_name_prefix="s4-ha",
            ),
            client=client,
        )
        primary_cid = ha_seed.primary_channel_id
        backup_cid = ha_seed.backup_channel_id
        if backup_cid is None:
            raise AssertionError("Expected backup_channel_id in Suite 4 seed manifest")
        ha_key = ha_seed.tenants[0].api_key
        cb_key = f"cb:channel:{primary_cid}"

        # 阶段 A（共 25 个流式/非流式混合请求）：
        # 先发 5 个请求触发 CB_FAILURE_THRESHOLD=5 熔断 OPEN，再并发 20 请求验证快速跳过
        stage_a_results: list[tuple[int, dict[str, Any]]] = []
        for idx in range(cb_failure_threshold):
            res = await _send_chat_request(
                client,
                api_key=ha_key,
                model="gpt-4o-mini-ha",
                messages=[{"role": "user", "content": f"stage-a-trip-{idx}"}],
                stream=(idx % 2 == 0),
                max_tokens=8,
            )
            stage_a_results.append(res)

        primary_after_trip = await _fetch_mock_stats(primary_mock_url)
        state_after_trip = str(await redis_client.hget(cb_key, "state") or "closed")

        remaining_a = 25 - cb_failure_threshold
        wave_a_results = await asyncio.gather(
            *(
                _send_chat_request(
                    client,
                    api_key=ha_key,
                    model="gpt-4o-mini-ha",
                    messages=[{"role": "user", "content": f"stage-a-open-{idx}"}],
                    stream=(idx % 2 == 0),
                    max_tokens=8,
                )
                for idx in range(remaining_a)
            )
        )
        stage_a_results.extend(wave_a_results)

        stage_a_200 = sum(1 for code, _ in stage_a_results if code == 200)
        primary_stats_a = await _fetch_mock_stats(primary_mock_url)
        backup_stats_a = await _fetch_mock_stats(backup_mock_url)
        cb_hash_a = await redis_client.hgetall(cb_key)
        state_after_a = str(cb_hash_a.get("state") or "closed")

        if stage_a_200 != 25:
            raise AssertionError(f"Stage A failover expected 25/25 HTTP 200, got {stage_a_200}/25")
        if state_after_a != "open":
            raise AssertionError(
                f"Expected primary channel {primary_cid} circuit state 'open', "
                f"got {state_after_a!r}"
            )
        if int(backup_stats_a["requests_total"]) != 25:
            raise AssertionError(
                f"Expected backup channel to serve all 25 Stage A requests, "
                f"got {backup_stats_a['requests_total']}"
            )

        # 阶段 B：恢复主渠道 server_error_prob=0.0（设 400ms 首字延迟使 20 并发严格重叠于探测窗口）
        await _configure_mock(
            primary_mock_url,
            {
                "first_token_delay_ms": 400,
                "first_token_jitter_ms": 0,
                "tokens_per_second": 0.0,
                "output_tokens": 8,
                "include_usage": True,
                "faults": {"server_error_prob": 0.0},
            },
            reset_stats=False,
        )

        # 按 Redis 服务端时钟精确等待 OPEN 冷却窗口到期
        open_until_ms = int(cb_hash_a.get("open_until_ms") or 0)
        while True:
            now_ms = await _redis_now_ms(redis_client)
            if now_ms >= open_until_ms + 50:
                break
            sleep_s = max(0.03, min(0.5, (open_until_ms + 50 - now_ms) / 1000.0))
            await asyncio.sleep(sleep_s)

        # 预热连接池，确保 20 个并发请求在同一极短窗口到达网关熔断器
        await asyncio.gather(*(client.get("/healthz") for _ in range(20)))

        primary_before_b = int((await _fetch_mock_stats(primary_mock_url))["requests_total"])
        backup_before_b = int((await _fetch_mock_stats(backup_mock_url))["requests_total"])

        stage_b_results = await asyncio.gather(
            *(
                _send_chat_request(
                    client,
                    api_key=ha_key,
                    model="gpt-4o-mini-ha",
                    messages=[{"role": "user", "content": f"stage-b-probe-{idx}"}],
                    stream=(idx % 2 == 0),
                    max_tokens=8,
                )
                for idx in range(20)
            )
        )
        stage_b_200 = sum(1 for code, _ in stage_b_results if code == 200)
        primary_after_b = int((await _fetch_mock_stats(primary_mock_url))["requests_total"])
        backup_after_b = int((await _fetch_mock_stats(backup_mock_url))["requests_total"])
        state_after_b = str(await redis_client.hget(cb_key, "state") or "closed")

        primary_probe_count = primary_after_b - primary_before_b
        backup_routed_b = backup_after_b - backup_before_b

        if stage_b_200 != 20:
            raise AssertionError(
                f"Stage B half-open recovery expected 20/20 HTTP 200, got {stage_b_200}/20"
            )
        if primary_probe_count != 1 or backup_routed_b != 19:
            raise AssertionError(
                f"Stage B expected exactly 1 HALF_OPEN probe to primary and 19 to backup, "
                f"got primary={primary_probe_count}, backup={backup_routed_b}"
            )
        if state_after_b != "closed":
            raise AssertionError(
                f"Expected circuit state 'closed' after successful probe, got {state_after_b!r}"
            )

        # 验证恢复 CLOSED 后新流量重新路由回主渠道
        post_code, _ = await _send_chat_request(
            client,
            api_key=ha_key,
            model="gpt-4o-mini-ha",
            messages=[{"role": "user", "content": "post-recovery-primary"}],
            stream=False,
            max_tokens=8,
        )
        primary_after_post = int((await _fetch_mock_stats(primary_mock_url))["requests_total"])
        post_primary_verified = post_code == 200 and (primary_after_post - primary_after_b == 1)
        if not post_primary_verified:
            raise AssertionError("Post-recovery traffic did not route back to primary channel")

        ha_tid = ha_seed.tenants[0].tenant_id
        expected_ha_total = stage_a_200 + stage_b_200 + 1
        await _wait_workers_drained(
            session_factory,
            redis_client,
            tenant_ids=[ha_tid],
            expected_consume_count=expected_ha_total,
            timeout_s=60.0,
        )
        async with session_factory() as session:
            fb_rows = (
                await session.execute(
                    select(
                        RequestLog.fallback_count,
                        RequestLog.channel_id,
                        func.count(RequestLog.id),
                    )
                    .where(RequestLog.tenant_id == ha_tid)
                    .group_by(RequestLog.fallback_count, RequestLog.channel_id)
                )
            ).all()

        fb_1_count = sum(int(cnt) for fb, _cid, cnt in fb_rows if int(fb) == 1)
        fb_0_count = sum(int(cnt) for fb, _cid, cnt in fb_rows if int(fb) == 0)
        logged_primary_count = sum(
            int(cnt) for _fb, cid, cnt in fb_rows if cid is not None and int(cid) == primary_cid
        )
        logged_backup_count = sum(
            int(cnt) for _fb, cid, cnt in fb_rows if cid is not None and int(cid) == backup_cid
        )
        if fb_1_count != cb_failure_threshold or fb_0_count != (
            expected_ha_total - cb_failure_threshold
        ):
            raise AssertionError(
                f"Unexpected Suite 4 fallback_count distribution in request_logs: "
                f"fb=1:{fb_1_count}, fb=0:{fb_0_count}"
            )

    return {
        "primary_channel_id": primary_cid,
        "backup_channel_id": backup_cid,
        "cb_failure_threshold": cb_failure_threshold,
        "cb_open_cooldown_seconds": cb_open_cooldown_seconds,
        "stage_a_fault_injection": {
            "requests_sent": 25,
            "status_200_count": stage_a_200,
            "client_success_rate": round(stage_a_200 / 25, 4),
            "circuit_state_after_threshold": state_after_trip,
            "circuit_state_after": state_after_a,
            "primary_requests_during_trip": int(primary_after_trip["requests_total"]),
            "primary_requests_while_open": (
                int(primary_stats_a["requests_total"]) - int(primary_after_trip["requests_total"])
            ),
            "primary_requests_total": int(primary_stats_a["requests_total"]),
            "backup_requests_delta": int(backup_stats_a["requests_total"]),
        },
        "stage_b_half_open_recovery": {
            "requests_sent": 20,
            "status_200_count": stage_b_200,
            "client_success_rate": round(stage_b_200 / 20, 4),
            "primary_probe_requests": primary_probe_count,
            "backup_routed_requests": backup_routed_b,
            "circuit_state_after": state_after_b,
        },
        "request_logs_audit": {
            "total_logged_requests": fb_1_count + fb_0_count,
            "fallback_count_1_during_trip": fb_1_count,
            "fallback_count_0_fast_skip_and_recovered": fb_0_count,
            "logged_primary_channel_requests": logged_primary_count,
            "logged_backup_channel_requests": logged_backup_count,
        },
        "post_recovery_primary_verified": post_primary_verified,
        "all_assertions_passed": True,
    }


# ============================================================================
# 全链路编排主入口
# ============================================================================


async def run_all_benchmarks(
    *,
    quick: bool = False,
    output_path: Path | None = None,
    force_clean: bool = False,
) -> dict[str, Any]:
    """拉起隔离本地服务栈、依次运行 4 大实测套件、落盘 JSON 报告并完整清理压测状态。"""
    started_mono = time.perf_counter()
    base_settings = Settings()

    mysql_engine, session_factory = init_mysql(base_settings)
    redis_client: Redis = Redis.from_url(base_settings.redis_url, decode_responses=True)
    subprocesses: list[ManagedSubprocess] = []
    storage_claimed = False

    try:
        async with mysql_engine.connect() as conn:
            mysql_ver = str((await conn.execute(text("SELECT VERSION()"))).scalar() or "unknown")
        redis_info: Any = await redis_client.info("server")
        redis_ver = (
            str(redis_info.get("redis_version") or "unknown")
            if isinstance(redis_info, Mapping)
            else "unknown"
        )

        await ensure_empty_or_clean_storage(
            mysql_engine,
            redis_client,
            force_clean=force_clean,
        )
        storage_claimed = True

        with tempfile.TemporaryDirectory(
            prefix="fluxgate_bench_", ignore_cleanup_errors=True
        ) as tmp_root_str:
            tmp_dir = Path(tmp_root_str)
            worker_tmp = tmp_dir / "worker_tmp"
            worker_tmp.mkdir(parents=True, exist_ok=True)

            p_primary, p_backup, p_gateway = _allocate_free_ports(3)
            primary_url = f"http://127.0.0.1:{p_primary}"
            backup_url = f"http://127.0.0.1:{p_backup}"
            gateway_url = f"http://127.0.0.1:{p_gateway}"

            admin_token = f"bench-admin-{secrets.token_urlsafe(24)}"
            fernet_key = Fernet.generate_key().decode("ascii")
            cb_threshold = 5
            cb_cooldown_s = 3

            pythonpath = os.pathsep.join([str(_SRC_ROOT), str(_REPO_ROOT)])
            shared_env = dict(os.environ)
            shared_env.update(
                {
                    "PYTHONPATH": pythonpath,
                    "APP_ENV": "dev",
                    "ALLOW_PRIVATE_UPSTREAM_URLS": "true",
                    "MYSQL_DSN": base_settings.mysql_dsn,
                    "MYSQL_POOL_SIZE": "20",
                    "MYSQL_MAX_OVERFLOW": "30",
                    "REDIS_URL": base_settings.redis_url,
                    "REDIS_MAX_CONNECTIONS": "200",
                    "ADMIN_BOOTSTRAP_TOKEN": admin_token,
                    "FERNET_KEY": fernet_key,
                    "CB_WINDOW_SECONDS": "60",
                    "CB_FAILURE_THRESHOLD": str(cb_threshold),
                    "CB_OPEN_COOLDOWN_SECONDS": str(cb_cooldown_s),
                    "ROUTER_MAX_RETRIES": "2",
                    "ROUTER_FAILOVER_TIMEOUT_SECONDS": "30.0",
                    "BILLING_BLOCK_MS": "200",
                    "LOG_WRITER_FLUSH_INTERVAL_MS": "200",
                    "RECONCILER_INTERVAL_SECONDS": "60",
                    "LOG_LEVEL": "WARNING",
                }
            )

            primary_env = {
                **shared_env,
                "MOCK_HOST": "127.0.0.1",
                "MOCK_PORT": str(p_primary),
                "MOCK_FIRST_TOKEN_DELAY_MS": "5",
                "MOCK_TOKENS_PER_SECOND": "0",
                "MOCK_OUTPUT_TOKENS": "16",
                "MOCK_INCLUDE_USAGE": "true",
            }
            backup_env = {
                **shared_env,
                "MOCK_HOST": "127.0.0.1",
                "MOCK_PORT": str(p_backup),
                "MOCK_FIRST_TOKEN_DELAY_MS": "5",
                "MOCK_TOKENS_PER_SECOND": "0",
                "MOCK_OUTPUT_TOKENS": "16",
                "MOCK_INCLUDE_USAGE": "true",
            }
            worker_env = {
                **shared_env,
                "TEMP": str(worker_tmp),
                "TMP": str(worker_tmp),
                "TMPDIR": str(worker_tmp),
            }

            try:
                proc_primary = _spawn_managed_process(
                    "primary_mock",
                    [sys.executable, "-m", "mock_upstream"],
                    env=primary_env,
                    log_dir=tmp_dir,
                )
                subprocesses.append(proc_primary)

                proc_backup = _spawn_managed_process(
                    "backup_mock",
                    [sys.executable, "-m", "mock_upstream"],
                    env=backup_env,
                    log_dir=tmp_dir,
                )
                subprocesses.append(proc_backup)

                proc_gateway = _spawn_managed_process(
                    "gateway",
                    [
                        sys.executable,
                        "-m",
                        "uvicorn",
                        "fluxgate.main:app",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(p_gateway),
                        "--no-access-log",
                        "--log-level",
                        "warning",
                    ],
                    env=shared_env,
                    log_dir=tmp_dir,
                )
                subprocesses.append(proc_gateway)

                proc_workers = _spawn_managed_process(
                    "workers",
                    [sys.executable, "-m", "fluxgate.workers"],
                    env=worker_env,
                    log_dir=tmp_dir,
                )
                subprocesses.append(proc_workers)

                await asyncio.gather(
                    _wait_http_ok(f"{primary_url}/healthz", proc_primary),
                    _wait_http_ok(f"{backup_url}/healthz", proc_backup),
                    _wait_http_ok(f"{gateway_url}/readyz", proc_gateway),
                    _wait_worker_ready(worker_tmp / WORKER_READY_FILENAME, proc_workers),
                )

                runtime_settings = Settings(
                    mysql_dsn=base_settings.mysql_dsn,
                    redis_url=base_settings.redis_url,
                    cb_window_seconds=60,
                    cb_failure_threshold=cb_threshold,
                    cb_open_cooldown_seconds=cb_cooldown_s,
                    billing_block_ms=200,
                    log_writer_flush_interval_ms=200,
                    reconciler_interval_seconds=60,
                )

                suite_1 = await _run_suite_1_locust_ladder(
                    gateway_url=gateway_url,
                    admin_token=admin_token,
                    primary_mock_url=primary_url,
                    session_factory=session_factory,
                    redis_client=redis_client,
                    temp_dir=tmp_dir,
                    base_env=shared_env,
                    quick=quick,
                )
                suite_2 = await _run_suite_2_rate_limits(
                    gateway_url=gateway_url,
                    admin_token=admin_token,
                    primary_mock_url=primary_url,
                    session_factory=session_factory,
                    redis_client=redis_client,
                )
                suite_3 = await _run_suite_3_zero_overdraft(
                    gateway_url=gateway_url,
                    admin_token=admin_token,
                    primary_mock_url=primary_url,
                    session_factory=session_factory,
                    redis_client=redis_client,
                    settings=runtime_settings,
                )
                suite_4 = await _run_suite_4_failover_and_circuit_breaker(
                    gateway_url=gateway_url,
                    admin_token=admin_token,
                    primary_mock_url=primary_url,
                    backup_mock_url=backup_url,
                    session_factory=session_factory,
                    redis_client=redis_client,
                    cb_failure_threshold=cb_threshold,
                    cb_open_cooldown_seconds=cb_cooldown_s,
                )
            finally:
                # 逆序优雅停机（先停网关流量入口，再停后台 Worker，最后停两个 Mock 上游）
                for managed in reversed(subprocesses):
                    await asyncio.to_thread(_stop_managed_process, managed)
                subprocesses.clear()

        total_elapsed = round(time.perf_counter() - started_mono, 3)
        report: dict[str, Any] = {
            "run_id": str(uuid.uuid4()),
            "generated_at": datetime.now(UTC).isoformat(),
            "mode": "quick" if quick else "standard",
            "environment": {
                "platform": platform.platform(),
                "system": platform.system(),
                "python_version": platform.python_version(),
                "cpu_count": os.cpu_count() or 1,
                "mysql_version": mysql_ver,
                "redis_version": redis_ver,
                "locust_version": importlib.metadata.version("locust"),
                "mock_config": dict(SUITE1_MOCK_CONFIG),
                "gateway_settings": {
                    "topology": "1x gateway (uvicorn) + 1x workers + 2x mock_upstream",
                    "mysql_pool_size": 20,
                    "mysql_max_overflow": 30,
                    "redis_max_connections": 200,
                    "cb_window_seconds": 60,
                    "cb_failure_threshold": cb_threshold,
                    "cb_open_cooldown_seconds": cb_cooldown_s,
                    "router_max_retries": 2,
                    "router_failover_timeout_seconds": 30.0,
                    "billing_block_ms": 200,
                    "log_writer_flush_interval_ms": 200,
                    "reconciler_interval_seconds": 60,
                },
            },
            "suites": {
                "suite_1_throughput_latency": suite_1,
                "suite_2_rate_limit_accuracy": suite_2,
                "suite_3_zero_overdraft_invariant": suite_3,
                "suite_4_failover_and_circuit_breaker": suite_4,
            },
            "summary": {
                "all_passed": bool(
                    suite_1["all_steps_zero_failures"]
                    and suite_2["all_assertions_passed"]
                    and suite_3["all_invariants_passed"]
                    and suite_4["all_assertions_passed"]
                ),
                "total_elapsed_seconds": total_elapsed,
            },
        }

        target_out = (
            output_path
            if output_path is not None
            else (_REPO_ROOT / "benchmarks" / "results" / "latest_benchmark.json")
        )
        target_out.parent.mkdir(parents=True, exist_ok=True)
        target_out.write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return report
    finally:
        for managed in reversed(subprocesses):
            await asyncio.to_thread(_stop_managed_process, managed)
        if storage_claimed:
            with contextlib.suppress(Exception):
                await cleanup_benchmark_storage(mysql_engine, redis_client)
        await redis_client.aclose()
        await close_mysql(mysql_engine)


def build_arg_parser() -> argparse.ArgumentParser:
    """构造 ``run_benchmark.py`` 命令行参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="run_benchmark.py",
        description=(
            "Run FluxGate end-to-end Locust load, rate-limit, zero-overdraft, "
            "and failover benchmarks."
        ),
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        default=False,
        help="Run fast smoke verification across all 4 suites (~10-15s)",
    )
    parser.add_argument(
        "--force-clean",
        action="store_true",
        default=False,
        help=(
            "Delete existing rows and Redis business keys when target MySQL/Redis "
            "is non-empty before running benchmarks"
        ),
    )
    parser.add_argument(
        "--output",
        default=str(_REPO_ROOT / "benchmarks" / "results" / "latest_benchmark.json"),
        help="Output JSON report path (default: benchmarks/results/latest_benchmark.json)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 同步入口。"""
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    out_path = Path(str(args.output))
    report = asyncio.run(
        run_all_benchmarks(
            quick=bool(args.quick),
            output_path=out_path,
            force_clean=bool(args.force_clean),
        )
    )
    print(
        json.dumps(
            {
                "output": str(out_path),
                "mode": report["mode"],
                "summary": report["summary"],
            },
            ensure_ascii=False,
        )
    )
    return 0 if report["summary"]["all_passed"] else 1


__all__ = [
    "BUSINESS_TABLES",
    "REDIS_BENCH_PREFIXES",
    "SUITE1_MOCK_CONFIG",
    "build_arg_parser",
    "cleanup_benchmark_storage",
    "ensure_empty_or_clean_storage",
    "main",
    "parse_prometheus_snapshot",
    "run_all_benchmarks",
]


if __name__ == "__main__":
    raise SystemExit(main())
