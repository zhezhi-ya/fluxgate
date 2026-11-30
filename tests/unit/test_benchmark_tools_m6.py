"""M6 压测套件纯逻辑单元测试（不依赖外部 MySQL / Redis）。

覆盖验收项：
1. SSE 行流式/分块解析器与 TTFT 首包延迟提取（正常完成、跨块切行、中断错误、缺 [DONE]、非法 JSON）
2. Locust ``*_stats.csv`` 百分位聚合与自定义 ``SSE/chat_sse_ttft`` 防重复计数分离
3. 紧预算零超扣与 DEV_SPEC 1.3 节三方资金不变式数学核对函数
4. ``seed_demo`` 参数校验、API Key 前缀脱敏、``seed_environment`` 契约与 Locust 配置加载
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from benchmarks import (
    STREAM_ENDPOINT_NAME,
    SeedConfig,
    SeedError,
    SeedManifest,
    SeedTenantRecord,
    TenantTightBudgetRecord,
    consume_sse_chunks,
    consume_sse_lines,
    drain_and_close_stream_response,
    handle_expected_locust_rejection,
    load_bench_config,
    mask_api_key,
    parse_locust_stats_csv,
    seed_environment,
    validate_seed_config,
    verify_tight_budget_invariants,
)

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_seed_demo_module() -> Any:
    """按文件路径加载 ``scripts/seed_demo.py``，避免无 ``__init__.py`` 目录下的模块名冲突。"""
    module_name = "_fluxgate_test_seed_demo_cli"
    cached = sys.modules.get(module_name)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(
        module_name, REPO_ROOT / "scripts" / "seed_demo.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def _load_run_benchmark_module() -> Any:
    """按文件路径加载 ``scripts/run_benchmark.py`` 以直接单测门禁与子进程超时回收逻辑。"""
    module_name = "_fluxgate_test_run_benchmark_cli"
    cached = sys.modules.get(module_name)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(
        module_name, REPO_ROOT / "scripts" / "run_benchmark.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


# ============================================================================
# 1. SSE 流式解析与 TTFT 首包提取测试
# ============================================================================


def test_consume_sse_lines_extracts_exact_ttft_and_verifies_done() -> None:
    """首个合法非空 data 事件到达瞬间记录 TTFT，忽略注释/空行并准确统计输出块。"""
    timestamps = iter([10.012, 10.045])  # TTFT = 12ms, total = 45ms
    fired_ttft: list[float] = []

    lines = [
        ": heartbeat comment\n",
        "\n",
        "data:   \n",
        'data: {"id":"chatcmpl-1","choices":[{"delta":{"role":"assistant","content":""}}]}\n',
        'data: {"id":"chatcmpl-1","choices":[{"delta":{"content":"hello"}}]}\n',
        'data: {"id":"chatcmpl-1","choices":[{"delta":{"content":" world"}}]}\n',
        'data: {"id":"chatcmpl-1","choices":[{"delta":{},"finish_reason":"stop"}]}\n',
        (
            'data: {"id":"chatcmpl-1","choices":[],'
            '"usage":{"prompt_tokens":6,"completion_tokens":2,"total_tokens":8}}\n'
        ),
        "data: [DONE]\n",
    ]
    res = consume_sse_lines(
        lines,
        t0=10.000,
        clock=lambda: next(timestamps),
        on_first_data=fired_ttft.append,
    )

    assert res.ok is True
    assert res.saw_done is True
    assert res.error_code is None
    assert len(fired_ttft) == 1
    assert fired_ttft[0] == pytest.approx(12.0)
    assert res.ttft_ms == pytest.approx(12.0)
    assert res.total_ms == pytest.approx(45.0)
    assert res.data_event_count == 5
    assert res.content_piece_count == 2
    assert res.total_bytes > 0


def test_consume_sse_chunks_reassembles_split_frames_and_drains_eof() -> None:
    """跨任意 TCP 分块边界的 SSE 行能正确拼合，并在 [DONE] 后读完尾部换行。"""
    ticks = iter([5.008, 5.020])
    chunks = [
        b': keepalive\r\ndata: {"choices":[{"de',
        b'lta":{"content":"tok0"}}]}\r\ndata: [DO',
        b"NE]\r\n\r\n",
    ]
    res = consume_sse_chunks(chunks, t0=5.000, clock=lambda: next(ticks))

    assert res.ok is True
    assert res.saw_done is True
    assert res.ttft_ms == pytest.approx(8.0)
    assert res.total_ms == pytest.approx(20.0)
    assert res.data_event_count == 1
    assert res.content_piece_count == 1


def test_consume_sse_lines_detects_upstream_aborted_and_missing_done() -> None:
    """收到脱敏中断错误事件或缺少 [DONE] 均须标记失败并返回明确错误码。"""
    aborted_lines = [
        b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}',
        (
            b'data: {"error":{"message":"The upstream stream was interrupted.",'
            b'"type":"upstream_error","code":"upstream_aborted"}}'
        ),
    ]
    aborted = consume_sse_lines(aborted_lines, t0=1.0, clock=lambda: 1.010)
    assert aborted.ok is False
    assert aborted.error_code == "upstream_aborted"
    assert aborted.ttft_ms == pytest.approx(10.0)

    truncated_lines = [
        b'data: {"choices":[{"delta":{"content":"partial"}}]}',
    ]
    truncated = consume_sse_lines(truncated_lines, t0=1.0, clock=lambda: 1.015)
    assert truncated.ok is False
    assert truncated.saw_done is False
    assert truncated.error_code == "missing_done"

    malformed = consume_sse_lines([b"data: {not-valid-json}", b"data: [DONE]"], t0=1.0)
    assert malformed.ok is False
    assert malformed.error_code == "invalid_sse_json"


# ============================================================================
# 2. Locust CSV 百分位聚合与 TTFT 分离测试
# ============================================================================


def test_parse_locust_stats_csv_separates_sse_ttft_from_http_qps() -> None:
    """验证自定义 SSE/chat_sse_ttft 指标独立提取，绝不污染 HTTP 请求总数与实际 QPS。"""
    csv_text = "\n".join(
        [
            "Type,Name,Request Count,Failure Count,Median Response Time,Average Response Time,"
            "Min Response Time,Max Response Time,Average Content Size,Requests/s,Failures/s,"
            "50%,66%,75%,80%,90%,95%,98%,99%,99.9%,99.99%,100%",
            "GET,/v1/models,50,0,4,4.5,2,12,180,5.0,0.0,4,5,6,6,8,9,10,11,12,12,12",
            "POST,/v1/chat/completions [stream],700,0,14,15.2,8,45,620,70.0,0.0,"
            "14,16,18,19,22,26,31,36,42,45,45",
            "POST,/v1/chat/completions [sync],250,2,12,13.0,7,40,340,25.0,0.2,"
            "12,14,15,16,20,24,29,33,38,40,40",
            "SSE,chat_sse_ttft,700,0,9,9.8,5,28,0,70.0,0.0,9,10,11,12,14,17,20,23,27,28,28",
            ",Aggregated,1700,2,12,12.8,2,45,390,170.0,0.2,12,14,16,17,20,24,29,34,42,45,45",
        ]
    )
    summary = parse_locust_stats_csv(csv_text)

    # 真实 HTTP 请求应为 50 + 700 + 250 = 1000（而非 Aggregated 含 TTFT 事件的 1700）
    assert summary.total_requests == 1000
    assert summary.failure_count == 2
    assert summary.failure_rate == pytest.approx(0.002)
    assert summary.actual_qps == pytest.approx(100.0)

    assert summary.chat_sse_ttft_count == 700
    assert summary.chat_sse_ttft_ms is not None
    assert summary.chat_sse_ttft_ms.avg == pytest.approx(9.8)
    assert summary.chat_sse_ttft_ms.p50 == pytest.approx(9.0)
    assert summary.chat_sse_ttft_ms.p95 == pytest.approx(17.0)
    assert summary.chat_sse_ttft_ms.p99 == pytest.approx(23.0)
    assert summary.chat_sse_ttft_ms.max == pytest.approx(28.0)

    expected_avg = (50 * 4.5 + 700 * 15.2 + 250 * 13.0) / 1000.0
    assert summary.latency_ms.avg == pytest.approx(expected_avg)
    assert summary.latency_ms.min == pytest.approx(2.0)
    assert summary.latency_ms.max == pytest.approx(45.0)
    assert 12.0 <= summary.latency_ms.p50 <= 15.0
    assert 24.0 <= summary.latency_ms.p95 <= 26.5


def test_parse_locust_stats_csv_tracks_expected_429_and_402_and_tail_mixture() -> None:
    """混合分布下 10% 慢请求应主导全局 P95，且 [429]/[402] 预期拦截计数精确。"""
    csv_text = "\n".join(
        [
            "Type,Name,Request Count,Failure Count,Median Response Time,Average Response Time,"
            "Min Response Time,Max Response Time,Average Content Size,Requests/s,Failures/s,"
            "50%,95%,99%,100%",
            "POST,/v1/chat/completions [sync],900,0,10,10.0,10,10,200,90.0,0.0,10,10,10,10",
            (
                "POST,/v1/chat/completions [stream],100,0,200,200.0,200,200,500,"
                "10.0,0.0,200,200,200,200"
            ),
            "POST,/v1/chat/completions [sync] [429],35,0,2,2.0,1,4,80,3.5,0.0,2,3,4,4",
            "POST,/v1/chat/completions [stream] [402],18,0,3,3.0,2,5,90,1.8,0.0,3,4,5,5",
        ]
    )
    summary = parse_locust_stats_csv(csv_text)
    assert summary.expected_429_count == 35
    assert summary.expected_402_count == 18
    # 100 / 1053 ≈ 9.5% 请求耗时 200ms，因此全局 P95 必须跨越到 200ms 附近而非加权平均 ~27ms
    assert summary.latency_ms.p95 >= 180.0


# ============================================================================
# 3. 紧预算零超扣与 1.3 不变式核对测试
# ============================================================================


def test_verify_tight_budget_invariants_passes_on_exact_conservation() -> None:
    records = [
        TenantTightBudgetRecord(
            tenant_id=1,
            initial_balance_micros=1_200,
            final_mysql_balance_micros=180,
            final_redis_balance_micros=180,
            consume_ledger_sum_micros=1_020,
            consume_ledger_count=4,
            request_log_cost_sum_micros=1_020,
            request_log_count=4,
        ),
        TenantTightBudgetRecord(
            tenant_id=2,
            initial_balance_micros=1_200,
            final_mysql_balance_micros=0,
            final_redis_balance_micros=0,
            consume_ledger_sum_micros=1_200,
            consume_ledger_count=5,
            request_log_cost_sum_micros=1_200,
            request_log_count=5,
        ),
    ]
    report = verify_tight_budget_invariants(
        records,
        sampled_redis_balances=[1_200, 600, 300, 0, 180],
        reconciler_drift_count=0,
    )
    assert report.passed is True
    assert report.max_discrepancy_micros == 0
    assert report.negative_sample_count == 0
    assert report.min_sampled_redis_balance_micros == 0
    assert report.violations == []


def test_verify_tight_budget_invariants_detects_overdraft_and_discrepancies() -> None:
    bad_records = [
        TenantTightBudgetRecord(
            tenant_id=7,
            initial_balance_micros=1_000,
            final_mysql_balance_micros=-5,
            final_redis_balance_micros=0,
            consume_ledger_sum_micros=1_005,
            consume_ledger_count=5,
            request_log_cost_sum_micros=1_000,
            request_log_count=5,
        )
    ]
    report = verify_tight_budget_invariants(
        bad_records,
        sampled_redis_balances=[500, -10, 0],
        reconciler_drift_count=1,
    )
    assert report.passed is False
    assert report.negative_sample_count == 1
    assert report.min_sampled_redis_balance_micros == -10
    assert report.max_discrepancy_micros == 5
    joined = " | ".join(report.violations)
    assert "negative in-flight Redis balance" in joined
    assert "final MySQL balance is negative" in joined
    assert "MySQL balance (-5) != Redis balance (0)" in joined
    assert "SUM(CONSUME ledgers) (1005) != SUM(request_logs.cost_micros) (1000)" in joined
    assert "Reconciler detected 1 drifted tenant" in joined


# ============================================================================
# 4. seed_demo 参数校验、脱敏输出、HTTP 契约与 Locust 配置测试
# ============================================================================


def test_mask_api_key_and_console_formatting_never_leak_secret_tail() -> None:
    seed_demo = _load_seed_demo_module()
    raw_key = "fg-AbCdEf1234567890SecretTailXYZ"
    masked = mask_api_key(raw_key)
    assert masked == "fg-AbCdE...****"
    assert "SecretTailXYZ" not in masked
    assert mask_api_key("") == "****"
    assert mask_api_key("short") == "sho...****"

    manifest = SeedManifest(
        gateway_url="http://127.0.0.1:8000",
        logical_model="gpt-4o-mini",
        primary_channel_id=10,
        backup_channel_id=11,
        tenants=[
            SeedTenantRecord(
                tenant_id=1,
                api_key=raw_key,
                key_id=100,
                balance_micros=100_000_000,
            )
        ],
    )
    default_stdout = seed_demo.format_console_manifest(manifest, print_raw_key=False)
    assert "SecretTailXYZ" not in default_stdout
    assert "fg-AbCdE...****" in default_stdout

    debug_stdout = seed_demo.format_console_manifest(manifest, print_raw_key=True)
    assert raw_key in debug_stdout


def test_seed_config_validation_and_cli_options() -> None:
    seed_demo = _load_seed_demo_module()

    with pytest.raises(ValueError, match="admin_token"):
        validate_seed_config(SeedConfig(admin_token="   "))

    with pytest.raises(ValueError, match="tenants"):
        validate_seed_config(SeedConfig(admin_token="tok", tenants=0))

    with pytest.raises(ValueError, match="integer"):
        validate_seed_config(SeedConfig(admin_token="tok", tenants=True))

    with pytest.raises(ValueError, match="gateway_url"):
        validate_seed_config(SeedConfig(admin_token="tok", gateway_url="ftp://bad-host"))

    opts = seed_demo.parse_cli_options(
        [
            "--gateway-url",
            "http://127.0.0.1:18000/",
            "--backup-upstream-url",
            "http://127.0.0.1:18002/",
            "--tenants",
            "2",
            "--balance-micros",
            "50000000",
            "--print-raw-key",
        ],
        environ={"ADMIN_BOOTSTRAP_TOKEN": "env-secret-admin"},
    )
    assert opts.config.gateway_url == "http://127.0.0.1:18000"
    assert opts.config.backup_upstream_url == "http://127.0.0.1:18002"
    assert opts.config.admin_token == "env-secret-admin"
    assert opts.config.tenants == 2
    assert opts.print_raw_key is True


async def test_seed_environment_calls_standard_admin_endpoints_with_idempotency() -> None:
    """通过 MockTransport 验证 seed_environment 完整调用链与请求契约。"""
    recorded_calls: list[tuple[str, str, dict[str, str], Any]] = []
    next_id = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_id
        next_id += 1
        parsed_body: Any = json.loads(request.content.decode("utf-8")) if request.content else None
        headers = {k.lower(): v for k, v in request.headers.items()}
        recorded_calls.append((request.method, request.url.path, headers, parsed_body))

        assert headers.get("authorization") == "Bearer test-admin-token"

        if request.method == "PUT" and request.url.path.startswith("/admin/pricings/"):
            assert isinstance(parsed_body, dict)
            return httpx.Response(
                200,
                json={
                    "id": 1,
                    "model_name": request.url.path.removeprefix("/admin/pricings/"),
                    "input_micros_per_1m": parsed_body["input_micros_per_1m"],
                    "output_micros_per_1m": parsed_body["output_micros_per_1m"],
                    "default_max_tokens": parsed_body["default_max_tokens"],
                    "created_at": "2026-01-01T00:00:00Z",
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            )
        if request.method == "POST" and request.url.path == "/admin/channels":
            assert isinstance(parsed_body, dict)
            return httpx.Response(201, json={"id": next_id, "priority": parsed_body["priority"]})
        if request.method == "PUT" and request.url.path.endswith("/models"):
            return httpx.Response(200, json=parsed_body)
        if request.method == "POST" and request.url.path == "/admin/tenants":
            return httpx.Response(201, json={"id": next_id, "balance_micros": 0})
        if request.method == "POST" and request.url.path.endswith("/recharges"):
            assert isinstance(parsed_body, dict)
            assert "idempotency-key" in headers and len(headers["idempotency-key"]) >= 8
            return httpx.Response(
                201,
                json={"ledger_id": next_id, "balance_after_micros": parsed_body["amount_micros"]},
            )
        if request.method == "POST" and request.url.path.endswith("/api-keys"):
            return httpx.Response(
                201,
                json={"id": next_id, "key": f"fg-mockGeneratedSecretKey{next_id:04d}"},
            )
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "unknown"}})

    transport = httpx.MockTransport(_handler)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as client:
        manifest = await seed_environment(
            SeedConfig(
                gateway_url="http://127.0.0.1:8000",
                admin_token="test-admin-token",
                primary_upstream_url="http://127.0.0.1:8001",
                backup_upstream_url="http://127.0.0.1:8002",
                logical_model="gpt-4o-mini",
                upstream_model="mock-gpt-4o-mini",
                tenants=2,
                balance_micros=25_000_000,
            ),
            client=client,
        )

    assert manifest.backup_channel_id is not None
    assert len(manifest.tenants) == 2
    assert all(t.balance_micros == 25_000_000 for t in manifest.tenants)
    paths = [(m, p) for m, p, _, _ in recorded_calls]
    assert paths[0] == ("PUT", "/admin/pricings/gpt-4o-mini")
    assert paths[1] == ("POST", "/admin/channels")
    assert recorded_calls[1][3]["priority"] == 0
    assert recorded_calls[3][3]["priority"] == 1

    # 验证管理端报错时抛出脱敏 SeedError（不含 admin_token）
    fail_transport = httpx.MockTransport(
        lambda _req: httpx.Response(
            401, json={"error": {"code": "invalid_admin_token", "message": "Unauthorized"}}
        )
    )
    async with httpx.AsyncClient(
        transport=fail_transport, base_url="http://127.0.0.1:8000"
    ) as bad_client:
        with pytest.raises(SeedError) as exc_info:
            await seed_environment(
                SeedConfig(admin_token="super-secret-admin-tok"),
                client=bad_client,
            )
        assert "super-secret-admin-tok" not in str(exc_info.value)


def test_locust_load_bench_config_supports_seed_file_and_env_overrides(tmp_path: Path) -> None:
    seed_path = tmp_path / "seed.json"
    manifest = SeedManifest(
        gateway_url="http://127.0.0.1:8000",
        logical_model="deepseek-chat",
        primary_channel_id=1,
        backup_channel_id=None,
        tenants=[
            SeedTenantRecord(
                tenant_id=1, api_key="fg-key-alpha-123456", key_id=1, balance_micros=100
            ),
            SeedTenantRecord(
                tenant_id=2, api_key="fg-key-beta-123456", key_id=2, balance_micros=100
            ),
        ],
    )
    seed_path.write_text(json.dumps(manifest.to_dict()), encoding="utf-8")

    cfg = load_bench_config(
        {
            "BENCH_SEED_FILE": str(seed_path),
            "BENCH_ALLOW_429": "true",
            "BENCH_ALLOW_402": "1",
        }
    )
    assert cfg.model == "deepseek-chat"
    assert cfg.api_keys == ("fg-key-alpha-123456", "fg-key-beta-123456")
    assert cfg.allow_429 is True
    assert cfg.allow_402 is True
    # 轮询采样覆盖两个租户 Key
    picked = {cfg.pick_api_key(), cfg.pick_api_key()}
    assert picked == {"fg-key-alpha-123456", "fg-key-beta-123456"}


async def test_seed_slash_model_and_locust_stream_rejection_drains_socket() -> None:
    """带斜杠模型名走 :path 路由不转义斜杠，且流式 429/402 排空响应体并关闭句柄防池耗尽。"""
    # 严禁在 pytest 进程顶层导入 locust（其会触发 gevent.monkey.patch_all() 污染 asyncio 测试）
    assert "locust" not in sys.modules

    seen_paths: list[str] = []

    def _slash_handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.method == "PUT" and request.url.path.startswith("/admin/pricings/"):
            return httpx.Response(200, json={"id": 1})
        if request.method == "POST" and request.url.path == "/admin/channels":
            return httpx.Response(201, json={"id": 10})
        if request.method == "PUT" and request.url.path.endswith("/models"):
            return httpx.Response(200, json=[])
        if request.method == "POST" and request.url.path == "/admin/tenants":
            return httpx.Response(201, json={"id": 20, "balance_micros": 0})
        if request.method == "POST" and request.url.path.endswith("/api-keys"):
            return httpx.Response(201, json={"id": 30, "key": "fg-slashModelSecretKey999"})
        return httpx.Response(404)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_slash_handler),
        base_url="http://127.0.0.1:8000",
    ) as client:
        await seed_environment(
            SeedConfig(
                admin_token="tok",
                logical_model="deepseek-ai/DeepSeek-V3",
                balance_micros=0,
            ),
            client=client,
        )
    assert seen_paths[0] == "/admin/pricings/deepseek-ai/DeepSeek-V3"

    class _FakeLocustResponse:
        def __init__(self, status_code: int) -> None:
            self.status_code = status_code
            self.request_meta: dict[str, Any] = {"name": STREAM_ENDPOINT_NAME}
            self.content_read = False
            self.closed = False
            self.marked_success = False

        @property
        def content(self) -> bytes:
            self.content_read = True
            return b'{"error":{"code":"rate_limit_exceeded"}}'

        def close(self) -> None:
            self.closed = True

        def success(self) -> None:
            self.marked_success = True

    fake_resp = _FakeLocustResponse(429)
    drain_and_close_stream_response(fake_resp)
    cfg = load_bench_config({"BENCH_API_KEYS": "fg-test", "BENCH_ALLOW_429": "1"})
    handled = handle_expected_locust_rejection(fake_resp, base_name=STREAM_ENDPOINT_NAME, cfg=cfg)

    assert handled is True
    assert fake_resp.content_read is True
    assert fake_resp.closed is True
    assert fake_resp.marked_success is True
    assert fake_resp.request_meta["name"] == f"{STREAM_ENDPOINT_NAME} [429]"

    # 在隔离子进程中验证 benchmarks/locustfile.py 可正常被 Locust 导入并暴露 FluxGateUser
    sub_env = dict(os.environ)
    sub_env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT / "src"), str(REPO_ROOT)])
    sub_env["BENCH_API_KEYS"] = "fg-subproc-check"
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "from benchmarks.locustfile import FluxGateUser; assert len(FluxGateUser.tasks) > 0",
        ],
        cwd=str(REPO_ROOT),
        env=sub_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


# ============================================================================
# 5. run_benchmark 非空库/Redis 安全门禁与 Locust 子进程超时/取消回收测试
# ============================================================================


class _ScalarResult:
    def __init__(self, value: Any) -> None:
        self._value = value

    def scalar(self) -> Any:
        return self._value


class _FakeAsyncConn:
    def __init__(self, engine: _FakeMysqlEngine) -> None:
        self._engine = engine

    async def run_sync(self, _fn: Any) -> set[str]:
        return set(self._engine.existing_tables)

    async def scalar(self, clause: Any) -> int:
        sql_str = str(clause)
        for tbl in self._engine.existing_tables:
            if f"FROM {tbl}" in sql_str:
                return self._engine.table_counts.get(tbl, 0)
        return 0

    async def execute(self, clause: Any) -> _ScalarResult:
        sql_str = str(clause)
        if "SELECT VERSION()" in sql_str:
            return _ScalarResult("8.0.46-fake")
        if sql_str.startswith("DELETE FROM "):
            tbl = sql_str.removeprefix("DELETE FROM ").strip()
            self._engine.delete_calls.append(tbl)
            self._engine.table_counts[tbl] = 0
        return _ScalarResult(None)


class _FakeMysqlEngine:
    def __init__(
        self,
        existing_tables: set[str],
        table_counts: dict[str, int] | None = None,
    ) -> None:
        self.existing_tables = set(existing_tables)
        self.table_counts: dict[str, int] = dict(table_counts or {})
        self.delete_calls: list[str] = []
        self.disposed = False

    @contextlib.asynccontextmanager
    async def connect(self) -> AsyncIterator[_FakeAsyncConn]:
        yield _FakeAsyncConn(self)

    @contextlib.asynccontextmanager
    async def begin(self) -> AsyncIterator[_FakeAsyncConn]:
        yield _FakeAsyncConn(self)


class _FakeRedisClient:
    def __init__(self, keys: set[str] | None = None) -> None:
        self.keys: set[str] = set(keys or set())
        self.delete_calls: list[tuple[str, ...]] = []
        self.closed = False

    async def info(self, _section: str) -> dict[str, str]:
        return {"redis_version": "7.4.12-fake"}

    async def scan_iter(self, *, match: str, count: int = 500) -> AsyncIterator[str]:
        assert count > 0
        prefix = match.removesuffix("*")
        for key in sorted(list(self.keys)):
            if key.startswith(prefix):
                yield key

    async def delete(self, *names: str) -> int:
        self.delete_calls.append(tuple(names))
        removed = 0
        for name in names:
            if name in self.keys:
                self.keys.remove(name)
                removed += 1
        return removed

    async def aclose(self) -> None:
        self.closed = True


def test_run_benchmark_arg_parser_exposes_force_clean_flag() -> None:
    bench_mod = _load_run_benchmark_module()
    parser = bench_mod.build_arg_parser()

    default_args = parser.parse_args([])
    assert default_args.force_clean is False
    assert default_args.quick is False

    forced_args = parser.parse_args(["--quick", "--force-clean"])
    assert forced_args.force_clean is True
    assert forced_args.quick is True


async def test_ensure_empty_or_clean_storage_rejects_missing_tables_and_non_empty_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证缺表报错、非空无 --force-clean 拒绝且不误删原数据、传 --force-clean 正常清理。"""
    bench_mod = _load_run_benchmark_module()
    all_tables = set(bench_mod.BUSINESS_TABLES)

    # 1) 缺少业务表：提示 alembic upgrade head，不触发任何清理
    missing_engine = _FakeMysqlEngine(all_tables - {"request_logs"})
    empty_redis = _FakeRedisClient()
    with pytest.raises(RuntimeError, match="alembic upgrade head"):
        await bench_mod.ensure_empty_or_clean_storage(
            missing_engine, empty_redis, force_clean=False
        )
    assert missing_engine.delete_calls == []

    # 2) MySQL 非空且未传 --force-clean：报错列出表名且保留原有行
    dirty_mysql = _FakeMysqlEngine(all_tables, {"tenants": 2, "api_keys": 3})
    with pytest.raises(RuntimeError, match=r"tenants=2") as exc_mysql:
        await bench_mod.ensure_empty_or_clean_storage(dirty_mysql, empty_redis, force_clean=False)
    assert "--force-clean" in str(exc_mysql.value)
    assert dirty_mysql.delete_calls == []
    assert dirty_mysql.table_counts["tenants"] == 2

    # 3) Redis 业务前缀非空且未传 --force-clean：报错列出前缀且保留原有 Key
    clean_mysql = _FakeMysqlEngine(all_tables)
    dirty_redis = _FakeRedisClient({"quota:balance:1", "auth:apikey:abc", "other:keep"})
    with pytest.raises(RuntimeError, match=r"quota:\*=1") as exc_redis:
        await bench_mod.ensure_empty_or_clean_storage(clean_mysql, dirty_redis, force_clean=False)
    assert "auth:*=1" in str(exc_redis.value)
    assert "--force-clean" in str(exc_redis.value)
    assert dirty_redis.delete_calls == []
    assert "quota:balance:1" in dirty_redis.keys

    # 4) run_all_benchmarks 端到端守卫：门禁拒绝退出时 finally 绝不执行 cleanup_benchmark_storage
    guarded_mysql = _FakeMysqlEngine(all_tables, {"tenants": 1})
    guarded_redis = _FakeRedisClient({"stream:billing_ledger", "other:keep"})

    async def _fake_close_mysql(eng: Any) -> None:
        eng.disposed = True

    monkeypatch.setattr(bench_mod, "init_mysql", lambda _s: (guarded_mysql, object()))
    monkeypatch.setattr(bench_mod.Redis, "from_url", lambda *_a, **_kw: guarded_redis)
    monkeypatch.setattr(bench_mod, "close_mysql", _fake_close_mysql)

    with pytest.raises(RuntimeError, match="--force-clean"):
        await bench_mod.run_all_benchmarks(quick=True, force_clean=False)

    assert guarded_mysql.delete_calls == []
    assert guarded_mysql.table_counts["tenants"] == 1
    assert guarded_redis.delete_calls == []
    assert "stream:billing_ledger" in guarded_redis.keys
    assert guarded_redis.closed is True
    assert guarded_mysql.disposed is True

    # 5) 显式传入 force_clean=True：清理全部 7 张业务表与受测 Redis 前缀，保留无关 Key
    await bench_mod.ensure_empty_or_clean_storage(guarded_mysql, guarded_redis, force_clean=True)
    assert guarded_mysql.table_counts["tenants"] == 0
    assert len(guarded_mysql.delete_calls) == len(all_tables)
    assert guarded_redis.keys == {"other:keep"}


async def test_locust_headless_subprocess_kills_and_reaps_on_timeout_and_cancel(
    tmp_path: Path,
) -> None:
    """验证超时或协程取消时强杀并等待子进程退出，立即释放被占用的临时 CSV 文件句柄。"""
    bench_mod = _load_run_benchmark_module()
    hold_script = (
        "import pathlib, sys, time; "
        "f = open(pathlib.Path(sys.argv[1]), 'w', encoding='utf-8'); "
        "f.write('locked'); f.flush(); "
        "print('ready', flush=True); "
        "time.sleep(60)"
    )

    # 1) 超时路径：duration_s + grace_timeout_s 到期后抛出 TimeoutError 并强杀释放文件锁
    locked_csv_timeout = tmp_path / "timeout_locked_stats.csv"
    with pytest.raises(TimeoutError, match="Locust headless subprocess timed out"):
        await bench_mod._run_locust_headless_subprocess(
            [sys.executable, "-c", hold_script, str(locked_csv_timeout)],
            env=os.environ,
            duration_s=0.05,
            grace_timeout_s=0.15,
        )
    if locked_csv_timeout.exists():
        locked_csv_timeout.unlink()
    assert not locked_csv_timeout.exists()

    # 2) 取消路径：外部 task.cancel() 中断时 finally 同样强杀回收子进程并释放文件锁
    locked_csv_cancel = tmp_path / "cancel_locked_stats.csv"
    task = asyncio.create_task(
        bench_mod._run_locust_headless_subprocess(
            [sys.executable, "-c", hold_script, str(locked_csv_cancel)],
            env=os.environ,
            duration_s=10.0,
            grace_timeout_s=30.0,
        )
    )
    deadline = asyncio.get_running_loop().time() + 5.0
    while not locked_csv_cancel.exists() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.02)
    assert locked_csv_cancel.exists()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    locked_csv_cancel.unlink()
    assert not locked_csv_cancel.exists()
