"""M6 端到端压测套件与造数工具全链路联调测试（依赖真实 MySQL 8.0 + Redis 7）。

调用 ``scripts/run_benchmark.py --quick --output <tmp_path>/bench.json`` 真实跑通：
1. ``seed_demo`` 初始化 + ``locust --headless`` 混合负载与 ``chat_sse_ttft`` 指标采集
2. 多维原子限流（RPM / TPM / 并发活跃流租约）100% 精准拦截与零租约泄漏
3. 5 租户紧预算 150 并发混合请求“零超扣”与 DEV_SPEC 1.3 节三方资金不变式证明
4. 主渠道 500 故障注入无感切换备用、熔断 ``OPEN`` 快速跳过与 ``HALF_OPEN`` 唯一单探测自愈 ``CLOSED``
5. 运行结束后验证 MySQL 全部 7 张业务表与 Redis 测试前缀干净无残留
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from redis.asyncio import Redis
from sqlalchemy import text

from fluxgate.config import Settings
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine
from itest_support import BUSINESS_TABLES, REDIS_TEST_PREFIXES

pytestmark = pytest.mark.e2e

REPO_ROOT = Path(__file__).resolve().parents[2]


async def test_run_benchmark_quick_mode_end_to_end_and_clean_teardown(
    _schema: None,
    tmp_path: Path,
) -> None:
    """端到端验证非空门禁、``--force-clean`` 显式清理及 ``run_benchmark.py --quick`` 四大套件。"""
    bench_json_path = tmp_path / "bench.json"
    guarded_json_path = tmp_path / "guarded_should_not_exist.json"
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT / "src"), str(REPO_ROOT)])

    settings = Settings()
    pre_engine = create_mysql_engine(settings)
    pre_redis: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        # 预置哨兵业务数据与无关 Redis Key，验证未传 --force-clean 时拒绝执行且 finally 不误删原数据
        async with pre_engine.begin() as conn:
            for table in BUSINESS_TABLES:
                await conn.execute(text(f"DELETE FROM {table}"))
            await conn.execute(
                text("INSERT INTO tenants (name, balance_micros) VALUES ('m6-guard-tenant', 777)")
            )
        await pre_redis.set("quota:balance:999999", "777")
        await pre_redis.set("unrelated:keep_me", "safe_value")

        guarded_completed = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "run_benchmark.py"),
                "--quick",
                "--output",
                str(guarded_json_path),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert guarded_completed.returncode != 0
        assert "--force-clean" in guarded_completed.stderr
        assert "tenants=1" in guarded_completed.stderr
        assert "quota:*=1" in guarded_completed.stderr
        assert not guarded_json_path.exists()

        async with pre_engine.connect() as conn:
            kept_rows = int(
                (await conn.execute(text("SELECT COUNT(*) FROM tenants"))).scalar() or 0
            )
            kept_balance = int(
                (
                    await conn.execute(
                        text("SELECT balance_micros FROM tenants WHERE name = 'm6-guard-tenant'")
                    )
                ).scalar()
                or 0
            )
        assert kept_rows == 1
        assert kept_balance == 777
        assert await pre_redis.get("quota:balance:999999") == "777"
    finally:
        await pre_redis.aclose()
        await close_mysql(pre_engine)

    # 显式传入 --force-clean 后正常清库并完成全套端到端基准测试
    completed = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "run_benchmark.py"),
            "--quick",
            "--force-clean",
            "--output",
            str(bench_json_path),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, (
        f"run_benchmark.py --quick failed (rc={completed.returncode}):\n"
        f"STDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
    )
    assert bench_json_path.is_file()

    report = json.loads(bench_json_path.read_text(encoding="utf-8"))
    assert report["mode"] == "quick"
    assert report["summary"]["all_passed"] is True
    assert report["summary"]["total_elapsed_seconds"] > 0

    # 校验硬件与环境元数据完整性
    env_meta = report["environment"]
    assert env_meta["platform"]
    assert env_meta["python_version"]
    assert int(env_meta["cpu_count"]) >= 1
    assert env_meta["mysql_version"] != "unknown"
    assert env_meta["redis_version"] != "unknown"
    assert env_meta["mock_config"]["first_token_delay_ms"] == 5
    assert env_meta["gateway_settings"]["cb_failure_threshold"] == 5

    suites = report["suites"]

    # 套件 1：Locust 无头压测吞吐与 TTFT 分布
    s1 = suites["suite_1_throughput_latency"]
    assert s1["all_steps_zero_failures"] is True
    assert len(s1["steps"]) == 1
    step = s1["steps"][0]
    assert step["users"] == 6
    assert step["duration_s"] == 3
    assert step["total_requests"] > 0
    assert step["failure_count"] == 0
    assert step["actual_qps"] > 0.0
    assert step["chat_sse_ttft_count"] > 0
    assert step["chat_sse_ttft_ms"] is not None
    assert step["chat_sse_ttft_ms"]["p95"] >= step["chat_sse_ttft_ms"]["p50"] >= 0.0
    assert step["metrics_snapshot"]["fluxgate_redis_scrape_up"] == 1.0

    # 套件 2：多维原子限流精准度
    s2 = suites["suite_2_rate_limit_accuracy"]
    assert s2["all_assertions_passed"] is True
    assert s2["rpm_sliding_window"]["status_200_count"] == 20
    assert s2["rpm_sliding_window"]["status_429_count"] == 30
    assert s2["rpm_sliding_window"]["accuracy"] == 1.0
    assert s2["tpm_token_bucket"]["status_200_count"] == 3
    assert s2["tpm_token_bucket"]["status_429_count"] == 7
    assert 1 <= s2["tenant_concurrency_lease"]["status_200_count"] <= 4
    assert s2["tenant_concurrency_lease"]["final_conc_zcard"] == 0

    # 套件 3：紧预算零超扣与 1.3 不变式证明
    s3 = suites["suite_3_zero_overdraft_invariant"]
    assert s3["all_invariants_passed"] is True
    assert s3["tenant_count"] == 5
    assert s3["total_requests_sent"] == 150
    assert s3["unexpected_status_count"] == 0
    assert s3["redis_balance_sampling"]["negative_sample_count"] == 0
    assert s3["redis_balance_sampling"]["min_sampled_redis_balance_micros"] >= 0
    assert s3["reconciler"]["drift_detected_count"] == 0
    assert s3["audit"]["passed"] is True
    assert s3["audit"]["max_discrepancy_micros"] == 0
    for tenant_audit in s3["audit"]["tenants"]:
        assert tenant_audit["final_mysql_balance_micros"] >= 0
        assert (
            tenant_audit["final_mysql_balance_micros"] == tenant_audit["final_redis_balance_micros"]
        )
        assert tenant_audit["discrepancy_micros"] == 0

    # 套件 4：主渠道故障注入无感切换与 HALF_OPEN 单探测恢复
    s4 = suites["suite_4_failover_and_circuit_breaker"]
    assert s4["all_assertions_passed"] is True
    assert s4["stage_a_fault_injection"]["status_200_count"] == 25
    assert s4["stage_a_fault_injection"]["client_success_rate"] == 1.0
    assert s4["stage_a_fault_injection"]["circuit_state_after"] == "open"
    assert s4["stage_a_fault_injection"]["primary_requests_while_open"] == 0
    assert s4["stage_b_half_open_recovery"]["status_200_count"] == 20
    assert s4["stage_b_half_open_recovery"]["primary_probe_requests"] == 1
    assert s4["stage_b_half_open_recovery"]["backup_routed_requests"] == 19
    assert s4["stage_b_half_open_recovery"]["circuit_state_after"] == "closed"
    assert s4["post_recovery_primary_verified"] is True

    # 验证退出后数据库全部 7 张业务表与 Redis 测试前缀干净无残留
    settings = Settings()
    engine = create_mysql_engine(settings)
    redis_client: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        async with engine.connect() as conn:
            for table in BUSINESS_TABLES:
                row_count = int(
                    (await conn.execute(text(f"SELECT COUNT(*) FROM {table}"))).scalar() or 0
                )
                assert row_count == 0, f"Table {table} has {row_count} leftover rows after cleanup"

        for prefix in REDIS_BENCH_PREFIXES_CHECK:
            leftover = [k async for k in redis_client.scan_iter(match=f"{prefix}*", count=200)]
            assert leftover == [], f"Redis prefix {prefix!r} has leftover keys: {leftover}"
        assert await redis_client.get("unrelated:keep_me") == "safe_value"
    finally:
        await redis_client.delete("unrelated:keep_me")
        await redis_client.aclose()
        await close_mysql(engine)


REDIS_BENCH_PREFIXES_CHECK = REDIS_TEST_PREFIXES
