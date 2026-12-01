"""M7 与 MODULAR-RAG-MCP-SERVER 零侵入 YAML 联调纯逻辑单元测试（不依赖真实 MySQL / Redis）。

覆盖验收项：
1. ``examples/rag_mcp/settings.fluxgate.yaml`` 模板完整性、类型合法性与无真实密钥校验（含本机存在
   ``MODULAR-RAG-MCP-SERVER`` 时的只读 ``-B`` 真实 ``load_settings`` 双重核验）
2. 外层/内层嵌套仓库目录自动发现（``<dir>/src/core/settings.py`` 与 ``<dir>/<dir.name>/...``）及
   ``RAG_MCP`` Python 解释器优先探测与回退
3. 运行时 YAML 动态渲染与路径隔离守卫（``trace_file``、``persist_directory`` 与输出 YAML
   全在临时目录，指向只读下游仓库内部时立即抛出 ``ValueError``）
4. ``fg-...`` 密钥前缀脱敏、全报告递归脱敏与非空存储防误删安全门禁
5. 内置 ``standalone_yaml_client`` 四大闭环动作与 ``402`` 优雅降级为 ``refined_by == "rule"`` 逻辑
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import threading
from collections.abc import AsyncIterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
import yaml

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_YAML = REPO_ROOT / "examples" / "rag_mcp" / "settings.fluxgate.yaml"


def _load_demo_rag_mcp_module() -> Any:
    """按文件路径加载 ``scripts/demo_rag_mcp.py`` 以进行纯单元测试。"""
    module_name = "_fluxgate_test_demo_rag_mcp_cli"
    cached = sys.modules.get(module_name)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(
        module_name, REPO_ROOT / "scripts" / "demo_rag_mcp.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


# ============================================================================
# 1. YAML 模板契约合法性与无敏感凭证校验
# ============================================================================


def test_fluxgate_yaml_template_passes_rag_mcp_settings_contract() -> None:
    """模板文件必须满足 MODULAR-RAG-MCP-SERVER Settings 全部必填字段且仅含占位密钥。"""
    demo = _load_demo_rag_mcp_module()
    assert TEMPLATE_YAML.is_file()

    raw_text = TEMPLATE_YAML.read_text(encoding="utf-8")
    loaded = yaml.safe_load(raw_text)
    assert isinstance(loaded, dict)

    demo.validate_rag_settings_dict(loaded)

    assert loaded["llm"]["provider"] == "openai"
    assert loaded["llm"]["base_url"] == "http://127.0.0.1:18000/v1"
    assert loaded["llm"]["model"] == "gpt-4o-mini"
    assert "replace-with" in loaded["llm"]["api_key"]
    assert "replace-with" in loaded["vision_llm"]["api_key"]
    assert "replace-with" in loaded["embedding"]["api_key"]
    assert "sk-" not in raw_text

    assert loaded["rerank"]["enabled"] is True
    assert loaded["rerank"]["provider"] == "llm"
    assert loaded["ingestion"]["chunk_refiner"]["use_llm"] is True
    assert loaded["ingestion"]["metadata_enricher"]["use_llm"] is True

    # 若本机存在下游只读仓库，额外用真实 src.core.settings.load_settings 校验（-B 零字节码写入）
    real_repo = demo.discover_rag_mcp_repo()
    if real_repo is not None:
        rag_py = demo.discover_rag_python()
        env = dict(os.environ)
        env["PYTHONPATH"] = str(real_repo)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        completed = subprocess.run(
            [
                str(rag_py),
                "-B",
                "-c",
                (
                    "import sys; from src.core.settings import load_settings; "
                    "s = load_settings(sys.argv[1]); "
                    "assert s.llm.provider == 'openai'; "
                    "assert s.rerank.provider == 'llm'; "
                    "assert s.ingestion.chunk_refiner['use_llm'] is True; "
                    "assert s.ingestion.metadata_enricher['use_llm'] is True"
                ),
                str(TEMPLATE_YAML),
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr


def test_validate_rag_settings_dict_rejects_missing_or_wrong_typed_fields() -> None:
    """严格拒绝布尔值冒充整数、rrf_k=0 或缺失必填节的非法 YAML 结构。"""
    demo = _load_demo_rag_mcp_module()
    base = yaml.safe_load(TEMPLATE_YAML.read_text(encoding="utf-8"))
    assert isinstance(base, dict)

    bad_bool_int = json.loads(json.dumps(base))
    bad_bool_int["llm"]["max_tokens"] = True
    with pytest.raises(ValueError, match=r"llm\.max_tokens"):
        demo.validate_rag_settings_dict(bad_bool_int)

    bad_rrf = json.loads(json.dumps(base))
    bad_rrf["retrieval"]["rrf_k"] = 0
    with pytest.raises(ValueError, match=r"retrieval\.rrf_k"):
        demo.validate_rag_settings_dict(bad_rrf)

    missing_obs = json.loads(json.dumps(base))
    del missing_obs["observability"]
    with pytest.raises(ValueError, match=r"settings\.observability"):
        demo.validate_rag_settings_dict(missing_obs)


# ============================================================================
# 2. 嵌套仓库路径发现与解释器探测测试
# ============================================================================


def test_resolve_and_discover_nested_or_direct_rag_repo(tmp_path: Path) -> None:
    """支持直接传入内层目录或同名嵌套外层目录，不读取任何 config/settings.yaml。"""
    demo = _load_demo_rag_mcp_module()

    outer = tmp_path / "MODULAR-RAG-MCP-SERVER-main"
    inner = outer / "MODULAR-RAG-MCP-SERVER-main"
    marker = inner / "src" / "core" / "settings.py"
    marker.parent.mkdir(parents=True)
    marker.write_text("# marker\n", encoding="utf-8")

    assert demo.resolve_rag_mcp_root(inner) == inner.resolve()
    assert demo.resolve_rag_mcp_root(outer) == inner.resolve()
    assert demo.resolve_rag_mcp_root(tmp_path / "nonexistent") is None

    # 显式参数优先于环境变量与默认候选
    discovered = demo.discover_rag_mcp_repo(
        outer,
        env={"RAG_MCP_REPO_PATH": str(tmp_path / "broken")},
        default_candidates=(),
    )
    assert discovered == inner.resolve()

    # 环境变量次之
    from_env = demo.discover_rag_mcp_repo(
        None,
        env={"RAG_MCP_REPO_PATH": str(outer)},
        default_candidates=(),
    )
    assert from_env == inner.resolve()

    # 未找到默认候选时返回 None（供 CI 自动切换 standalone_yaml_client）
    assert demo.discover_rag_mcp_repo(None, env={}, default_candidates=[tmp_path / "empty"]) is None

    # 显式指定了不存在的 --rag-repo 或 RAG_MCP_REPO_PATH 必须立即报错
    with pytest.raises(FileNotFoundError):
        demo.discover_rag_mcp_repo(tmp_path / "missing", env={}, default_candidates=())
    with pytest.raises(FileNotFoundError):
        demo.discover_rag_mcp_repo(
            None, env={"RAG_MCP_REPO_PATH": str(tmp_path / "missing")}, default_candidates=()
        )


def test_discover_rag_python_priority_and_fallback(tmp_path: Path) -> None:
    """优先使用显式参数 / 环境变量 / RAG_MCP Conda 解释器，不存在时回退 sys.executable。"""
    demo = _load_demo_rag_mcp_module()

    fake_conda_py = tmp_path / "rag_conda_python.exe"
    fake_conda_py.write_bytes(b"stub")

    assert (
        demo.discover_rag_python(None, env={}, default_conda_python=fake_conda_py) == fake_conda_py
    )
    assert demo.discover_rag_python(
        None, env={}, default_conda_python=tmp_path / "absent_python.exe"
    ) == Path(sys.executable)

    with pytest.raises(FileNotFoundError):
        demo.discover_rag_python(tmp_path / "no_such_python.exe", env={})


# ============================================================================
# 3. 运行时 YAML 临时目录隔离渲染与越界写入拦截
# ============================================================================


def test_render_runtime_rag_yaml_isolates_paths_and_blocks_repo_writes(tmp_path: Path) -> None:
    """渲染后的 persist_directory 与 trace_file 必须全部指向临时目录，严禁落入只读仓库。"""
    demo = _load_demo_rag_mcp_module()

    fake_outer = tmp_path / "MODULAR-RAG-MCP-SERVER-main"
    fake_inner = fake_outer / "MODULAR-RAG-MCP-SERVER-main"
    (fake_inner / "src" / "core").mkdir(parents=True)
    (fake_inner / "src" / "core" / "settings.py").write_text("# stub\n", encoding="utf-8")

    runtime_dir = tmp_path / "isolated_tmp"
    runtime_dir.mkdir()
    out_yaml = runtime_dir / "settings.runtime.yaml"

    rendered = demo.render_runtime_rag_yaml(
        template_path=TEMPLATE_YAML,
        output_yaml_path=out_yaml,
        gateway_url="http://127.0.0.1:28000/",
        api_key="fg-unitTestKeySecret987654321",
        logical_model="gpt-4o-mini",
        max_tokens=256,
        temp_dir=runtime_dir,
        tag="unit",
        protected_rag_root=fake_inner,
    )

    assert out_yaml.is_file()
    assert rendered["llm"]["base_url"] == "http://127.0.0.1:28000/v1"
    assert rendered["llm"]["api_key"] == "fg-unitTestKeySecret987654321"
    assert rendered["llm"]["max_tokens"] == 256
    assert Path(rendered["vector_store"]["persist_directory"]).is_relative_to(runtime_dir.resolve())
    assert Path(rendered["observability"]["trace_file"]).is_relative_to(runtime_dir.resolve())
    assert not Path(rendered["observability"]["trace_file"]).is_relative_to(fake_outer.resolve())

    # 试图把输出 YAML 或临时目录放在受保护的下游仓库（哪怕是外层同名目录）中必须立即拒绝
    with pytest.raises(ValueError, match="Security violation"):
        demo.render_runtime_rag_yaml(
            template_path=TEMPLATE_YAML,
            output_yaml_path=fake_outer / "pollute.yaml",
            gateway_url="http://127.0.0.1:28000",
            api_key="fg-test",
            logical_model="gpt-4o-mini",
            max_tokens=256,
            temp_dir=runtime_dir,
            tag="bad",
            protected_rag_root=fake_inner,
        )

    with pytest.raises(ValueError, match="Security violation"):
        demo.render_runtime_rag_yaml(
            template_path=TEMPLATE_YAML,
            output_yaml_path=out_yaml,
            gateway_url="http://127.0.0.1:28000",
            api_key="fg-test",
            logical_model="gpt-4o-mini",
            max_tokens=256,
            temp_dir=fake_inner / "logs",
            tag="bad2",
            protected_rag_root=fake_inner,
        )


# ============================================================================
# 4. 密钥前缀脱敏、全结构递归清洗与非空存储门禁检查
# ============================================================================


def test_mask_fluxgate_key_and_recursive_redaction() -> None:
    """生成的 fg-... 密钥只保留前 8 位 key_prefix（如 fg-AbCdE****），报告中零明文残留。"""
    demo = _load_demo_rag_mcp_module()

    raw_key = "fg-AbCdEfGhIjKlMnOpQrStUvWxYz012345"
    masked = demo.mask_fluxgate_key(raw_key)
    assert masked == "fg-AbCdE****"
    assert "IjKlMn" not in masked
    assert demo.mask_fluxgate_key("short") == "sho****"
    assert demo.mask_fluxgate_key("abc") == "****"

    nested = {
        "header": f"Bearer {raw_key}",
        "items": [raw_key, {"err": f"Key {raw_key} rejected"}],
        "count": 3,
    }
    cleaned = demo.redact_secrets(nested, {raw_key: masked})
    serialized = json.dumps(cleaned)
    assert raw_key not in serialized
    assert masked in serialized


def test_sanitize_report_payload_scrubs_local_paths_and_credentials(tmp_path: Path) -> None:
    """报告脱敏逻辑必须清洗本机临时目录、Conda 解释器、下游目录、用户主目录及残余 sk-/fg- 凭证。"""
    demo = _load_demo_rag_mcp_module()

    fake_rag_outer = tmp_path / "MODULAR-RAG-MCP-SERVER-main"
    fake_rag_inner = fake_rag_outer / "MODULAR-RAG-MCP-SERVER-main"
    fake_runtime_tmp = tmp_path / "fluxgate_m7_rag_xyz" / "rag_runtime"
    fake_trace = fake_runtime_tmp / "traces_main.jsonl"

    raw_payload = {
        "key_prefix": "fg-AbCdE****",
        "leaked_fg": "fg-UnmaskedLongSecretKey987654321",
        "leaked_sk": "Bearer sk-upstreamLiveKey123456",
        "leaked_admin": "m7-admin-super-secret",
        "paths": [
            str(fake_trace),
            r"H:\Anaconda\envs\fluxgate\python.exe",
            r"H:\Anaconda\envs\RAG_MCP\python.exe",
            str(fake_rag_inner / "src" / "core" / "settings.py"),
            r"C:\Users\alice_dev\AppData\Local\Temp\probe.json",
        ],
    }

    sanitized = demo.sanitize_report_payload(
        raw_payload,
        secret_replacements={"m7-admin-super-secret": "<redacted-admin-token>"},
        path_replacements=[
            (fake_runtime_tmp, "<temp_dir>"),
            (fake_rag_inner, "<MODULAR-RAG-MCP-SERVER>"),
            (fake_rag_outer, "<MODULAR-RAG-MCP-SERVER>"),
        ],
    )
    dumped = json.dumps(sanitized, ensure_ascii=False)

    assert sanitized["key_prefix"] == "fg-AbCdE****"
    assert sanitized["leaked_fg"] == "fg-Unmas****"
    assert "sk-" not in dumped
    assert "m7-admin-super-secret" not in dumped
    assert "alice_dev" not in dumped
    assert "Anaconda" not in dumped
    assert sanitized["paths"] == [
        "<temp_dir>/traces_main.jsonl",
        "<conda:fluxgate>/python",
        "<conda:RAG_MCP>/python",
        "<MODULAR-RAG-MCP-SERVER>/src/core/settings.py",
        "<user_home>/AppData/Local/Temp/probe.json",
    ]


async def test_storage_safety_gate_refuses_dirty_mysql_or_redis_without_force_clean() -> None:
    """复用 ensure_empty_or_clean_storage：存在残留数据且未传 --force-clean 时拒绝且不删原数据。"""
    demo = _load_demo_rag_mcp_module()

    deleted_sql: list[str] = []

    class _FakeConn:
        async def run_sync(self, _fn: Any) -> set[str]:
            return set(demo.BUSINESS_TABLES)

        async def scalar(self, stmt: Any) -> int:
            return 2 if "FROM tenants" in str(stmt) else 0

        async def execute(self, stmt: Any) -> None:
            deleted_sql.append(str(stmt))

    class _FakeCtx:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *_: object) -> None:
            return None

    class _FakeEngine:
        def connect(self) -> _FakeCtx:
            return _FakeCtx()

        def begin(self) -> _FakeCtx:
            return _FakeCtx()

    class _FakeRedis:
        def __init__(self) -> None:
            self.keys = {"quota:balance:1", "unrelated:keep"}

        async def scan_iter(self, match: str, count: int = 500) -> AsyncIterator[str]:
            _ = count
            prefix = match.rstrip("*")
            for key in sorted(self.keys):
                if key.startswith(prefix):
                    yield key

        async def delete(self, *names: str) -> None:
            for name in names:
                self.keys.discard(name)

    fake_redis = _FakeRedis()
    with pytest.raises(RuntimeError, match="--force-clean"):
        await demo.ensure_empty_or_clean_storage(_FakeEngine(), fake_redis, force_clean=False)
    assert deleted_sql == []
    assert "quota:balance:1" in fake_redis.keys

    await demo.ensure_empty_or_clean_storage(_FakeEngine(), fake_redis, force_clean=True)
    assert len(deleted_sql) == len(demo.BUSINESS_TABLES)
    assert "quota:balance:1" not in fake_redis.keys
    assert "unrelated:keep" in fake_redis.keys


# ============================================================================
# 5. 内置 standalone_yaml_client 协议动作与 402 优雅回退单测
# ============================================================================


def test_standalone_yaml_client_covers_all_four_scenarios(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """在无下游仓库与无真实网络的环境下验证 standalone_yaml_client 的四大场景与 402 规则降级。"""
    demo = _load_demo_rag_mcp_module()
    runtime_yaml = tmp_path / "standalone.yaml"
    demo.render_runtime_rag_yaml(
        template_path=TEMPLATE_YAML,
        output_yaml_path=runtime_yaml,
        gateway_url="http://127.0.0.1:18000",
        api_key="fg-standaloneUnitKey123456",
        logical_model="gpt-4o-mini",
        max_tokens=256,
        temp_dir=tmp_path,
        tag="sa",
    )

    mode = {"kind": "chat"}

    def _fake_call_chat(_llm_cfg: Any, _prompt: str) -> dict[str, Any]:
        kind = mode["kind"]
        if kind == "402":
            raise demo._StandaloneOpenAILLMError(
                "[OpenAI] API error (HTTP 402): Insufficient quota"
            )
        if kind == "chat":
            content = demo.SCENARIO_1_OUTPUT_TEXT
        elif kind == "refine":
            content = demo.SCENARIO_2A_REFINED_TEXT
        elif kind == "enrich":
            content = demo.SCENARIO_2B_METADATA_TEXT
        else:
            content = json.dumps(demo.SCENARIO_3_RERANK_ITEMS)
        return {
            "model": "mock-gpt-4o-mini",
            "choices": [{"message": {"role": "assistant", "content": content}}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 18, "total_tokens": 30},
        }

    monkeypatch.setattr(demo, "_standalone_call_chat", _fake_call_chat)

    s1 = demo._run_standalone_rag_action_sync("scenario_1_chat", runtime_yaml, {"prompt": "hello"})
    assert s1["provider"] == "openai"
    assert s1["usage"]["total_tokens"] == 30

    mode["kind"] = "refine"
    s2a = demo._run_standalone_rag_action_sync(
        "scenario_2a_chunk_refiner", runtime_yaml, {"chunks": demo._NOISY_CHUNKS_S2A}
    )
    assert all(c["metadata"]["refined_by"] == "llm" for c in s2a["chunks"])

    mode["kind"] = "enrich"
    s2b = demo._run_standalone_rag_action_sync(
        "scenario_2b_metadata_enricher", runtime_yaml, {"chunks": demo._ENRICH_CHUNKS_S2B}
    )
    assert all(c["metadata"]["enriched_by"] == "llm" for c in s2b["chunks"])
    assert s2b["chunks"][0]["metadata"]["title"] == "FluxGate Zero-Overdraft Streaming Billing"

    mode["kind"] = "rerank"
    s3 = demo._run_standalone_rag_action_sync(
        "scenario_3_llm_reranker",
        runtime_yaml,
        {"query": demo._RERANK_QUERY_S3, "candidates": demo._RERANK_CANDIDATES_S3},
    )
    assert s3["reranked"][0]["id"] == "p2"
    assert s3["reranked"][0]["rerank_score"] == 3.0

    mode["kind"] = "402"
    s4 = demo._run_standalone_rag_action_sync(
        "scenario_4_quota_degradation", runtime_yaml, {"chunks": demo._NOISY_CHUNKS_S4}
    )
    assert s4["direct_probe_caught_openai_llm_error"] is True
    assert s4["direct_probe_http_402"] is True
    assert all(
        c["metadata"]["refined_by"] == "rule" and "<div>" not in c["text"] for c in s4["chunks"]
    )
    assert Path(s4["trace_file"]).is_file()


def test_m7_docs_and_readme_links_and_mermaid_hygiene() -> None:
    """确保 M7 文档、实测产物与 README 导航完整同步，代码块无盘符硬编码且 Mermaid 图表纯净。"""
    doc_path = REPO_ROOT / "docs" / "M7_RAG_MCP_INTEGRATION.md"
    readme_path = REPO_ROOT / "README.md"
    report_path = REPO_ROOT / "benchmarks" / "results" / "m7_rag_mcp_demo.json"
    assert doc_path.is_file()
    assert report_path.is_file()

    doc_text = doc_path.read_text(encoding="utf-8")
    readme_text = readme_path.read_text(encoding="utf-8")
    assert "docs/M7_RAG_MCP_INTEGRATION.md" in readme_text
    assert "scripts/demo_rag_mcp.py" in readme_text
    assert "benchmarks/results/m7_rag_mcp_demo.json" in readme_text
    assert "benchmarks/results/m7_rag_mcp_demo.json" in doc_text
    assert "### 4.3 本机真实双项目闭环实测结果摘要" in doc_text

    in_mermaid = False
    in_code_block = False
    mermaid_blocks = 0
    for line in doc_text.splitlines():
        stripped = line.strip()
        if stripped == "```mermaid":
            in_mermaid = True
            in_code_block = True
            mermaid_blocks += 1
            continue
        if stripped.startswith("```") and not in_code_block:
            in_code_block = True
            continue
        if in_code_block and stripped == "```":
            in_mermaid = False
            in_code_block = False
            continue
        if in_code_block and not in_mermaid:
            assert "H:\\Anaconda" not in line, f"Hardcoded local Python path in code block: {line}"
        if in_mermaid:
            assert r"\n" not in line, f"Literal \\n found in Mermaid line: {line}"
            assert "<br" not in line.lower(), f"HTML tag found in Mermaid line: {line}"

    assert mermaid_blocks >= 2


def _stat_tree(root: Path) -> dict[str, tuple[bool, int, int]]:
    inspect_root = root.parent if root.parent.name == root.name else root
    snap: dict[str, tuple[bool, int, int]] = {}
    for dirpath, dirnames, filenames in os.walk(inspect_root):
        dirnames.sort()
        filenames.sort()
        cur = Path(dirpath)
        snap[f"D:{cur.relative_to(inspect_root).as_posix()}"] = (
            True,
            0,
            int(cur.stat().st_mtime_ns),
        )
        for fname in filenames:
            fp = cur / fname
            st = fp.stat()
            snap[f"F:{fp.relative_to(inspect_root).as_posix()}"] = (
                False,
                int(st.st_size),
                int(st.st_mtime_ns),
            )
    return snap


async def test_real_rag_mcp_probe_all_scenarios_with_zero_repo_mutation(tmp_path: Path) -> None:
    """本机存在 MODULAR-RAG-MCP-SERVER 时，直连本地 HTTP 桩完整驱动真实子进程探针并验证零污染。"""
    demo = _load_demo_rag_mcp_module()
    real_repo: Path | None = demo.discover_rag_mcp_repo()
    if real_repo is None:
        pytest.skip("Local MODULAR-RAG-MCP-SERVER not present; CI covers standalone mode")

    rag_py: Path = demo.discover_rag_python()
    before_snap = _stat_tree(real_repo)

    state: dict[str, Any] = {"status": 200, "content": demo.SCENARIO_1_OUTPUT_TEXT}

    class _StubGatewayHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            if self.path != "/v1/chat/completions":
                self.send_response(404)
                self.end_headers()
                return
            auth = self.headers.get("Authorization", "")
            if not auth.startswith("Bearer fg-"):
                self.send_response(401)
                self.end_headers()
                return

            code = int(state["status"])
            if code == 402:
                body = json.dumps(
                    {
                        "error": {
                            "message": "Insufficient tenant quota balance",
                            "type": "insufficient_quota_error",
                            "code": "insufficient_quota",
                        }
                    }
                ).encode("utf-8")
            else:
                body = json.dumps(
                    {
                        "id": "chatcmpl-m7-unit",
                        "object": "chat.completion",
                        "model": "mock-gpt-4o-mini",
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": state["content"]},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {
                            "prompt_tokens": 16,
                            "completion_tokens": 20,
                            "total_tokens": 36,
                        },
                    },
                    ensure_ascii=False,
                ).encode("utf-8")

            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _StubGatewayHandler)
    port = int(server.server_address[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        yaml_path = tmp_path / "real_probe.yaml"
        demo.render_runtime_rag_yaml(
            template_path=TEMPLATE_YAML,
            output_yaml_path=yaml_path,
            gateway_url=f"http://127.0.0.1:{port}",
            api_key="fg-realProbeUnitKey123456",
            logical_model="gpt-4o-mini",
            max_tokens=256,
            temp_dir=tmp_path,
            tag="realprobe",
            protected_rag_root=real_repo,
        )

        r1 = await demo._invoke_rag_action(
            driver_mode=demo.DRIVER_MODE_REAL,
            action="scenario_1_chat",
            yaml_path=yaml_path,
            payload={"prompt": "ping"},
            temp_dir=tmp_path,
            rag_repo_root=real_repo,
            rag_python=rag_py,
        )
        assert r1["llm_class"] == "OpenAILLM"
        assert r1["content"] == demo.SCENARIO_1_OUTPUT_TEXT
        assert r1["usage"]["total_tokens"] == 36

        state["content"] = demo.SCENARIO_2A_REFINED_TEXT
        r2a = await demo._invoke_rag_action(
            driver_mode=demo.DRIVER_MODE_REAL,
            action="scenario_2a_chunk_refiner",
            yaml_path=yaml_path,
            payload={"chunks": demo._NOISY_CHUNKS_S2A},
            temp_dir=tmp_path,
            rag_repo_root=real_repo,
            rag_python=rag_py,
        )
        assert all(c["metadata"]["refined_by"] == "llm" for c in r2a["chunks"])

        state["content"] = demo.SCENARIO_2B_METADATA_TEXT
        r2b = await demo._invoke_rag_action(
            driver_mode=demo.DRIVER_MODE_REAL,
            action="scenario_2b_metadata_enricher",
            yaml_path=yaml_path,
            payload={"chunks": demo._ENRICH_CHUNKS_S2B},
            temp_dir=tmp_path,
            rag_repo_root=real_repo,
            rag_python=rag_py,
        )
        assert all(c["metadata"]["enriched_by"] == "llm" for c in r2b["chunks"])
        assert len(r2b["chunks"][0]["metadata"]["tags"]) == 5

        state["content"] = json.dumps(demo.SCENARIO_3_RERANK_ITEMS, ensure_ascii=False)
        r3 = await demo._invoke_rag_action(
            driver_mode=demo.DRIVER_MODE_REAL,
            action="scenario_3_llm_reranker",
            yaml_path=yaml_path,
            payload={"query": demo._RERANK_QUERY_S3, "candidates": demo._RERANK_CANDIDATES_S3},
            temp_dir=tmp_path,
            rag_repo_root=real_repo,
            rag_python=rag_py,
        )
        assert r3["reranker_class"] == "LLMReranker"
        assert r3["reranked"][0]["id"] == "p2"
        assert r3["reranked"][0]["rerank_score"] == 3.0

        state["status"] = 402
        r4 = await demo._invoke_rag_action(
            driver_mode=demo.DRIVER_MODE_REAL,
            action="scenario_4_quota_degradation",
            yaml_path=yaml_path,
            payload={"chunks": demo._NOISY_CHUNKS_S4},
            temp_dir=tmp_path,
            rag_repo_root=real_repo,
            rag_python=rag_py,
        )
        assert r4["direct_probe_caught_openai_llm_error"] is True
        assert r4["direct_probe_http_402"] is True
        assert all(
            c["metadata"]["refined_by"] == "rule" and "<div>" not in c["text"] for c in r4["chunks"]
        )
    finally:
        server.shutdown()
        server.server_close()

    after_snap = _stat_tree(real_repo)
    assert after_snap == before_snap, "Downstream MODULAR-RAG-MCP-SERVER tree was mutated!"
