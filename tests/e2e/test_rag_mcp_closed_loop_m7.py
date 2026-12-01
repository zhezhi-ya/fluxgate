"""M7 上下游零侵入 YAML 闭环联调端到端测试（依赖真实 MySQL 8.0 + Redis 7）。

核心验收断言：
1. 非空存储防误删门禁：未显式传 ``--force-clean`` 时拒绝执行且不触碰既有 MySQL 行与 Redis Key。
2. 当本机存在 ``H:\\Project\\MODULAR-RAG-MCP-SERVER-main`` 时：
   - 自动命中 ``driver_mode == "real_modular_rag_mcp"``，驱动真实 ``load_settings`` /
     ``LLMFactory`` / ``ChunkRefiner`` / ``MetadataEnricher`` / ``LLMReranker`` 跑通 4 大闭环场景；
   - 运行前后对下游仓库完整目录树做只读 ``stat`` 指纹（及可选 ``git status``）比对，100% 验证
     零新建、零删除、零修改时间变动（连 ``logs/traces.jsonl`` 与 ``__pycache__`` 都零污染）；
   - 同时再验证一次 ``--standalone-fallback``，确保双模式均端到端可用。
3. 当运行在无下游仓库的 CI 机器上时：自动回退 ``driver_mode == "standalone_yaml_client"`` 通过。
4. 全程验证第 1.3 节资金不变式（账实偏差 ``0`` 微元）、API Key 脱敏（仅保留 ``fg-xxxx****`` 前缀）
   以及 ``finally`` 退出后 7 张业务表与受测 Redis 前缀干净清零。
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import text

from fluxgate.config import Settings
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine
from itest_support import BUSINESS_TABLES, REDIS_TEST_PREFIXES

pytestmark = pytest.mark.e2e

REPO_ROOT = Path(__file__).resolve().parents[2]
DEMO_SCRIPT = REPO_ROOT / "scripts" / "demo_rag_mcp.py"


def _load_demo_module() -> Any:
    module_name = "_fluxgate_e2e_demo_rag_mcp"
    cached = sys.modules.get(module_name)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(module_name, DEMO_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def _snapshot_readonly_tree_metadata(
    root: Path,
) -> tuple[str | None, dict[str, tuple[bool, int, int]]]:
    """仅采集目录树元数据（绝不读取任何文件内容），核验联调前后下游仓库 100% 零变动。"""
    resolved = root.resolve()
    inspect_root = resolved.parent if resolved.parent.name == resolved.name else resolved

    git_status: str | None = None
    if (inspect_root / ".git").exists() or (resolved / ".git").exists():
        git_dir = inspect_root if (inspect_root / ".git").exists() else resolved
        proc = subprocess.run(
            ["git", "-C", str(git_dir), "status", "--porcelain"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            git_status = proc.stdout

    entries: dict[str, tuple[bool, int, int]] = {}
    for dirpath, dirnames, filenames in os.walk(inspect_root):
        dirnames.sort()
        filenames.sort()
        cur_dir = Path(dirpath)
        rel_dir = cur_dir.relative_to(inspect_root).as_posix()
        dir_stat = cur_dir.stat()
        # 目录只记录存在性与子项变更（文件级记录精确 size + mtime_ns）
        entries[f"D:{rel_dir}"] = (True, 0, int(dir_stat.st_mtime_ns))
        for fname in filenames:
            fpath = cur_dir / fname
            fstat = fpath.stat()
            rel_file = fpath.relative_to(inspect_root).as_posix()
            entries[f"F:{rel_file}"] = (False, int(fstat.st_size), int(fstat.st_mtime_ns))
    return git_status, entries


def _assert_m7_report_contract(report: dict[str, Any], *, expected_mode: str) -> None:
    assert report["milestone"] == "M7"
    assert report["driver_mode"] == expected_mode
    assert report["summary"]["all_passed"] is True
    assert report["summary"]["driver_mode"] == expected_mode
    assert report["summary"]["total_gateway_llm_calls_succeeded"] == 7
    assert report["summary"]["total_gateway_402_interceptions"] == 3
    assert report["summary"]["section_1_3_max_discrepancy_micros"] == 0

    # 验证输出中所有租户 API Key 均已脱敏为前缀形式
    for tenant_key in ("main_tenant", "tight_quota_tenant"):
        prefix_val = str(report["tenants"][tenant_key]["key_prefix"])
        assert prefix_val.startswith("fg-")
        assert prefix_val.endswith("****")
        assert len(prefix_val) <= 12

    scenarios = report["scenarios"]
    s1 = scenarios["scenario_1_yaml_zero_code_chat"]
    assert s1["passed"] is True
    assert s1["provider"] == "openai"
    assert int(s1["usage"]["prompt_tokens"]) > 0
    assert int(s1["usage"]["completion_tokens"]) > 0

    s2 = scenarios["scenario_2_concurrent_refiner_and_enricher"]
    assert s2["passed"] is True
    assert s2["chunk_refiner"]["refined_by_llm_count"] == 3
    assert s2["metadata_enricher"]["enriched_by_llm_count"] == 2
    assert (
        s2["metadata_enricher"]["sample_extracted_metadata"]["title"]
        == "FluxGate Zero-Overdraft Streaming Billing"
    )

    s3 = scenarios["scenario_3_llm_reranker_transparent_failover"]
    assert s3["passed"] is True
    assert s3["top_passage_id"] == "p2"
    assert s3["top_rerank_score"] == 3.0
    assert s3["primary_fault_attempts"] >= 1
    assert s3["backup_served_requests"] == 1

    s4 = scenarios["scenario_4_quota_402_graceful_degradation_and_audit"]
    assert s4["passed"] is True
    assert s4["direct_probe_http_402_verified"] is True
    assert s4["chunk_refiner_fallback"]["refined_by_rule_count"] == 2
    assert s4["upstream_requests_leaked_on_402"] == 0

    audit = s4["accounting_and_reconciler_audit"]
    assert audit["all_invariants_passed"] is True
    assert audit["reconciler"]["reservations_reclaimed"] == 0
    assert audit["reconciler"]["drift_detected_count"] == 0
    assert audit["reconciler"]["max_abs_drift_micros"] == 0
    assert audit["invariant_audit"]["passed"] is True
    assert audit["invariant_audit"]["max_discrepancy_micros"] == 0


async def test_rag_mcp_closed_loop_demo_end_to_end_and_readonly_isolation(
    _schema: None,
    tmp_path: Path,
) -> None:
    """端到端运行 demo_rag_mcp.py，验证四大闭环场景、下游零污染与存储清理闭环。"""
    demo_mod = _load_demo_module()
    detected_rag_repo: Path | None = demo_mod.discover_rag_mcp_repo()

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT / "src"), str(REPO_ROOT)])

    # 1. 验证非空存储防误删门禁
    guarded_out = tmp_path / "m7_guarded.json"
    settings = Settings()
    pre_engine = create_mysql_engine(settings)
    pre_redis: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        async with pre_engine.begin() as conn:
            for table in BUSINESS_TABLES:
                await conn.execute(text(f"DELETE FROM {table}"))
            await conn.execute(
                text("INSERT INTO tenants (name, balance_micros) VALUES ('m7-guard-tenant', 888)")
            )
        await pre_redis.set("quota:balance:888888", "888")
        await pre_redis.set("unrelated:m7_keep", "safe_m7_val")

        guarded_run = subprocess.run(
            [sys.executable, str(DEMO_SCRIPT), "--output", str(guarded_out)],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert guarded_run.returncode != 0
        assert "--force-clean" in guarded_run.stderr
        assert not guarded_out.exists()

        async with pre_engine.connect() as conn:
            kept_cnt = int((await conn.execute(text("SELECT COUNT(*) FROM tenants"))).scalar() or 0)
        assert kept_cnt == 1
        assert await pre_redis.get("quota:balance:888888") == "888"
    finally:
        await pre_redis.aclose()
        await close_mysql(pre_engine)

    # 2. 执行默认自动探测闭环（存在下游仓库走 real_modular_rag_mcp + 零变动，CI 走 standalone）
    before_git: str | None = None
    before_tree: dict[str, tuple[bool, int, int]] | None = None
    if detected_rag_repo is not None:
        before_git, before_tree = _snapshot_readonly_tree_metadata(detected_rag_repo)

    primary_out = tmp_path / "m7_primary_report.json"
    completed = subprocess.run(
        [
            sys.executable,
            str(DEMO_SCRIPT),
            "--force-clean",
            "--output",
            str(primary_out),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, (
        f"demo_rag_mcp.py failed (rc={completed.returncode}):\n"
        f"STDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
    )
    assert primary_out.is_file()
    primary_report = json.loads(primary_out.read_text(encoding="utf-8"))

    if detected_rag_repo is not None:
        _assert_m7_report_contract(primary_report, expected_mode="real_modular_rag_mcp")
        after_git, after_tree = _snapshot_readonly_tree_metadata(detected_rag_repo)
        assert after_git == before_git
        assert after_tree == before_tree, (
            "Downstream MODULAR-RAG-MCP-SERVER directory tree was modified during M7 demo!"
        )

        # 本机额外端到端覆盖一次 --standalone-fallback，确保 CI 模式同样 100% 可用
        fallback_out = tmp_path / "m7_standalone_report.json"
        fb_completed = subprocess.run(
            [
                sys.executable,
                str(DEMO_SCRIPT),
                "--standalone-fallback",
                "--output",
                str(fallback_out),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert fb_completed.returncode == 0, fb_completed.stderr
        fb_report = json.loads(fallback_out.read_text(encoding="utf-8"))
        _assert_m7_report_contract(fb_report, expected_mode="standalone_yaml_client")
    else:
        _assert_m7_report_contract(primary_report, expected_mode="standalone_yaml_client")

    # 3. 验证退出后 MySQL 7 张业务表清零、受测 Redis 前缀清零且无关 Key 完好保留
    post_engine = create_mysql_engine(settings)
    post_redis: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        async with post_engine.connect() as conn:
            for table in BUSINESS_TABLES:
                cnt = int((await conn.execute(text(f"SELECT COUNT(*) FROM {table}"))).scalar() or 0)
                assert cnt == 0, f"Table {table} has {cnt} leftover rows after M7 demo teardown"

        for prefix in REDIS_TEST_PREFIXES:
            leftover = [k async for k in post_redis.scan_iter(match=f"{prefix}*", count=200)]
            assert leftover == [], f"Redis prefix {prefix!r} has leftover keys: {leftover}"
        assert await post_redis.get("unrelated:m7_keep") == "safe_m7_val"
    finally:
        await post_redis.delete("unrelated:m7_keep")
        await post_redis.aclose()
        await close_mysql(post_engine)
