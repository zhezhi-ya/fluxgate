"""FluxGate M7 上下游零侵入 YAML 闭环联调运行器（DEV_SPEC 第 6.13、9 节与决策 D8）。

在已启动并完成 ``alembic upgrade head`` 的 MySQL 8.0 + Redis 7 基础上，自动拉起隔离的：
- Primary ``mock_upstream``（``priority=0``）
- Backup ``mock_upstream``（``priority=1``）
- ``uvicorn fluxgate.main:app``（FluxGate 网关数据面 + 控制面 + Prometheus 指标）
- ``python -m fluxgate.workers``（账务消费 + 请求日志攒批 + 对账回收三合一后台进程）

随后在 ``tempfile.TemporaryDirectory()`` 中动态渲染指向 FluxGate 的运行时 YAML，优先调用只读探测到的
``MODULAR-RAG-MCP-SERVER`` 真实组件（``load_settings`` / ``LLMFactory`` / ``ChunkRefiner`` /
``MetadataEnricher`` / ``LLMReranker``，全程 ``-B`` + 临时目录隔离，对下游仓库 100% 零写入）；
当运行在未检出下游仓库的 CI 环境或显式传入 ``--standalone-fallback`` 时，自动切换为协议完全等价的
内置 YAML + HTTP 模拟客户端，依次验证 4 大上下游闭环场景与第 1.3 节资金不变式。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import json
import os
import platform
import re
import secrets
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

_SCRIPTS_DIR: Final[Path] = Path(__file__).resolve().parent
_REPO_ROOT: Final[Path] = _SCRIPTS_DIR.parent
_SRC_ROOT: Final[Path] = _REPO_ROOT / "src"
for _candidate in (str(_SRC_ROOT), str(_REPO_ROOT), str(_SCRIPTS_DIR)):
    if _candidate not in sys.path:
        sys.path.insert(0, _candidate)

import httpx  # noqa: E402
import yaml  # noqa: E402
from benchmarks import (  # noqa: E402
    SeedConfig,
    TenantTightBudgetRecord,
    seed_environment,
    verify_tight_budget_invariants,
)
from cryptography.fernet import Fernet  # noqa: E402
from redis.asyncio import Redis  # noqa: E402
from run_benchmark import (  # noqa: E402
    BUSINESS_TABLES,
    REDIS_BENCH_PREFIXES,
    ManagedSubprocess,
    _allocate_free_ports,
    _configure_mock,
    _fetch_mock_stats,
    _spawn_managed_process,
    _stop_managed_process,
    _wait_http_ok,
    _wait_worker_ready,
    _wait_workers_drained,
    cleanup_benchmark_storage,
    ensure_empty_or_clean_storage,
    parse_prometheus_snapshot,
)
from sqlalchemy import func, select, text  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker  # noqa: E402

from fluxgate.config import Settings  # noqa: E402
from fluxgate.storage.mysql.models import (  # noqa: E402
    LedgerChangeType,
    QuotaLedger,
    RequestLog,
    Tenant,
)
from fluxgate.storage.mysql.session import close_mysql, init_mysql  # noqa: E402
from fluxgate.storage.redis.lua_registry import get_lua_registry  # noqa: E402
from fluxgate.workers import WORKER_READY_FILENAME, Reconciler  # noqa: E402

DRIVER_MODE_REAL: Final[str] = "real_modular_rag_mcp"
DRIVER_MODE_STANDALONE: Final[str] = "standalone_yaml_client"

DEFAULT_TEMPLATE_YAML: Final[Path] = _REPO_ROOT / "examples" / "rag_mcp" / "settings.fluxgate.yaml"
DEFAULT_OUTPUT_JSON: Final[Path] = _REPO_ROOT / "benchmarks" / "results" / "m7_rag_mcp_demo.json"
DEFAULT_RAG_CONDA_PYTHON: Final[Path] = Path(r"H:\Anaconda\envs\RAG_MCP\python.exe")
DEFAULT_RAG_REPO_CANDIDATES: Final[tuple[Path, ...]] = (
    Path(r"H:\Project\MODULAR-RAG-MCP-SERVER-main\MODULAR-RAG-MCP-SERVER-main"),
    Path(r"H:\Project\MODULAR-RAG-MCP-SERVER-main"),
    _REPO_ROOT.parent / "MODULAR-RAG-MCP-SERVER-main",
    _REPO_ROOT.parent / "MODULAR-RAG-MCP-SERVER",
)

SCENARIO_1_OUTPUT_TEXT: Final[str] = (
    "FluxGate unified LLM gateway verified: zero-invasion YAML routing and exact integer "
    "micro-billing are active."
)
SCENARIO_2A_REFINED_TEXT: Final[str] = (
    "### FluxGate Token Prefreeze Architecture\n\n"
    "FluxGate atomically pre-freezes max_freeze micros in Redis Lua before contacting "
    "upstream LLMs and settles exact usage via asyncio.shield."
)
SCENARIO_2B_METADATA_TEXT: Final[str] = (
    "Title: FluxGate Zero-Overdraft Streaming Billing\n"
    "Summary: Atomic Redis Lua pre-freeze and shielded settlement guarantee non-negative "
    "tenant balances across concurrent RAG workloads.\n"
    "Tags: FluxGate, Redis Lua, Streaming Billing, Modular RAG, Zero Overdraft"
)
SCENARIO_3_RERANK_ITEMS: Final[list[dict[str, Any]]] = [
    {
        "passage_id": "p2",
        "score": 3,
        "reasoning": "Directly explains pre-first-chunk failover and 3-state circuit breaker.",
    },
    {
        "passage_id": "p3",
        "score": 1,
        "reasoning": "Covers general rate limiting without upstream 5xx failover details.",
    },
    {
        "passage_id": "p1",
        "score": 0,
        "reasoning": "Unrelated local Chroma directory configuration note.",
    },
]

_NOISY_CHUNKS_S2A: Final[list[dict[str, Any]]] = [
    {
        "id": "chunk_s2_001",
        "text": (
            "<div><h2>FluxGate Prefreeze</h2><!-- noisy html comment -->\n"
            "<p>Atomic   quota_prefreeze.lua reserves max_freeze micros before upstream I/O.</p>\n"
            "──────────── Page 1 Confidential ────────────</div>"
        ),
        "metadata": {"source_path": "docs/fluxgate_billing.md", "chunk_index": 0},
    },
    {
        "id": "chunk_s2_002",
        "text": (
            "<section><!-- internal header --><h3>Shielded Settlement</h3>\n"
            "<p>DEL   quota:reservation:{req_id} == 1 gates net settlement and XADD.</p>\n"
            "──────────── Page 2 Footer ────────────</section>"
        ),
        "metadata": {"source_path": "docs/fluxgate_billing.md", "chunk_index": 1},
    },
    {
        "id": "chunk_s2_003",
        "text": (
            "<article><!-- draft --><h3>Concurrency Lease</h3>\n"
            "<p>Companion task renews   ZSET conc:tenant:{tid} every 30 seconds.</p>\n"
            "──────────── Section 3 © 2026 ────────────</article>"
        ),
        "metadata": {"source_path": "docs/fluxgate_billing.md", "chunk_index": 2},
    },
]

_ENRICH_CHUNKS_S2B: Final[list[dict[str, Any]]] = [
    {
        "id": "chunk_meta_001",
        "text": (
            "# Streaming Quota Governance\n\n"
            "FluxGate prices tokens in integer micro-units per million tokens with strict ceil "
            "rounding and zero floating-point drift."
        ),
        "metadata": {"source_path": "docs/architecture.md", "chunk_index": 0},
    },
    {
        "id": "chunk_meta_002",
        "text": (
            "# Dual-Stream Async Persistence\n\n"
            "BillingConsumer persists CONSUME ledgers idempotently while LogBatchWriter flushes "
            "audit rows via multi-row bulk insert."
        ),
        "metadata": {"source_path": "docs/architecture.md", "chunk_index": 1},
    },
]

_RERANK_QUERY_S3: Final[str] = (
    "How does FluxGate handle primary LLM channel HTTP 500 failures without breaking RAG queries?"
)
_RERANK_CANDIDATES_S3: Final[list[dict[str, Any]]] = [
    {
        "id": "p1",
        "text": "Chroma vector store persists local HNSW index files under persist_directory.",
    },
    {
        "id": "p2",
        "text": (
            "FluxGate buffers until the first valid upstream chunk and transparently fails over "
            "from a failing primary channel (5xx/429/timeout) to a backup channel while sharing "
            "the single quota reservation."
        ),
    },
    {
        "id": "p3",
        "text": "API key RPM limits use a 60-second Redis ZSET sliding window.",
    },
]

_NOISY_CHUNKS_S4: Final[list[dict[str, Any]]] = [
    {
        "id": "chunk_s4_001",
        "text": (
            "<div><h2>Tight Quota Guard</h2><!-- internal comment -->\n"
            "<p>When tenant balance is   below max_freeze, FluxGate returns 402 immediately.</p>\n"
            "──────────── Page 9 Confidential ────────────</div>"
        ),
        "metadata": {"source_path": "docs/quota_guard.md", "chunk_index": 0},
    },
    {
        "id": "chunk_s4_002",
        "text": (
            "<span><!-- note --><b>Graceful RAG Ingestion</b>\n"
            "<p>ChunkRefiner catches   OpenAILLMError and falls back to regex cleanup.</p>\n"
            "──────────── Page 10 Footer ────────────</span>"
        ),
        "metadata": {"source_path": "docs/quota_guard.md", "chunk_index": 1},
    },
]


# ============================================================================
# 密钥脱敏、仓库发现与 YAML 契约校验（纯函数，供单元测试直接覆盖）
# ============================================================================


_CONDA_PYTHON_RE: Final[re.Pattern[str]] = re.compile(
    r"[A-Za-z]:[\\/][^\s\"'<>|]*?Anaconda[^\s\"'<>|]*?[\\/]envs[\\/]"
    r"(?P<env>[A-Za-z0-9_.-]+)[\\/]python(?:\.exe)?",
    re.IGNORECASE,
)
_WIN_USER_HOME_RE: Final[re.Pattern[str]] = re.compile(
    r"[A-Za-z]:[\\/]Users[\\/][^\\/\s\"'<>|]+",
    re.IGNORECASE,
)
_POSIX_USER_HOME_RE: Final[re.Pattern[str]] = re.compile(
    r"/(?:Users|home)/[^/\s\"'<>|]+",
)
_RAW_SK_RE: Final[re.Pattern[str]] = re.compile(r"\bsk-[A-Za-z0-9_-]{4,}\b")
_RAW_LONG_FG_RE: Final[re.Pattern[str]] = re.compile(r"\bfg-[A-Za-z0-9_-]{9,}\b(?!\*)")
_PLACEHOLDER_BACKSLASH_RE: Final[re.Pattern[str]] = re.compile(
    r"(<(?:temp_dir|MODULAR-RAG-MCP-SERVER|fluxgate_repo|user_home)>)(?:[\\/][^\s\"'<>|]+)+"
)


def mask_fluxgate_key(raw_key: str) -> str:
    """对 ``fg-...`` 或任意凭证仅保留至多前 8 位 ``key_prefix``（如 ``fg-abcd1****``）。"""
    cleaned = raw_key.strip()
    if len(cleaned) <= 4:
        return "****"
    prefix_len = min(8, len(cleaned) - 2)
    return f"{cleaned[:prefix_len]}****"


def redact_secrets(value: Any, replacements: Mapping[str, str]) -> Any:
    """递归扫描任意 JSON 结构并将出现的所有敏感明文替换为脱敏前缀。"""
    if isinstance(value, str):
        redacted = value
        for raw_secret, masked in replacements.items():
            if raw_secret and raw_secret in redacted:
                redacted = redacted.replace(raw_secret, masked)
        return redacted
    if isinstance(value, Mapping):
        return {str(k): redact_secrets(v, replacements) for k, v in value.items()}
    if isinstance(value, list):
        return [redact_secrets(item, replacements) for item in value]
    if isinstance(value, tuple):
        return [redact_secrets(item, replacements) for item in value]
    return value


def sanitize_report_payload(
    value: Any,
    *,
    secret_replacements: Mapping[str, str] | None = None,
    path_replacements: Sequence[tuple[Path, str]] | None = None,
) -> Any:
    """递归脱敏报告中的敏感凭证与本机绝对路径，确保输出 JSON 100% 可移植且零隐私泄漏。"""
    expanded_paths: list[tuple[str, str]] = []
    if path_replacements:
        seen_variants: set[str] = set()
        for raw_path, placeholder in path_replacements:
            candidates = [str(raw_path), raw_path.as_posix()]
            with contextlib.suppress(OSError):
                resolved = raw_path.resolve()
                candidates.extend([str(resolved), resolved.as_posix()])
            for variant in candidates:
                trimmed = variant.rstrip("\\/")
                if len(trimmed) >= 3 and trimmed not in seen_variants:
                    seen_variants.add(trimmed)
                    expanded_paths.append((trimmed, placeholder))
        expanded_paths.sort(key=lambda item: len(item[0]), reverse=True)

    secrets_map = secret_replacements or {}

    def _clean(node: Any) -> Any:
        if isinstance(node, str):
            out = node
            for raw_secret, masked in secrets_map.items():
                if raw_secret and raw_secret in out:
                    out = out.replace(raw_secret, masked)
            for raw_dir, placeholder in expanded_paths:
                if raw_dir in out:
                    out = out.replace(raw_dir, placeholder)
            out = _CONDA_PYTHON_RE.sub(r"<conda:\g<env>>/python", out)
            out = _WIN_USER_HOME_RE.sub("<user_home>", out)
            out = _POSIX_USER_HOME_RE.sub("<user_home>", out)
            out = _PLACEHOLDER_BACKSLASH_RE.sub(lambda m: m.group(0).replace("\\", "/"), out)
            out = _RAW_SK_RE.sub("<redacted-sk>", out)
            out = _RAW_LONG_FG_RE.sub(lambda m: mask_fluxgate_key(m.group(0)), out)
            return out
        if isinstance(node, Mapping):
            return {str(k): _clean(v) for k, v in node.items()}
        if isinstance(node, (list, tuple)):
            return [_clean(item) for item in node]
        return node

    return _clean(value)


def resolve_rag_mcp_root(candidate: str | Path) -> Path | None:
    """自动识别直接根目录 ``<dir>/src/core/settings.py`` 或嵌套目录 ``<dir>/<dir.name>/...``。

    全程仅检查 ``src/core/settings.py`` 文件存在性，严禁读取下游 ``config/settings.yaml``。
    """
    base = Path(candidate).expanduser()
    if not base.is_dir():
        return None

    direct_marker = base / "src" / "core" / "settings.py"
    if direct_marker.is_file():
        return base.resolve()

    same_name_nested = base / base.name / "src" / "core" / "settings.py"
    if same_name_nested.is_file():
        return (base / base.name).resolve()

    with contextlib.suppress(OSError):
        child_matches = [
            child.resolve()
            for child in base.iterdir()
            if child.is_dir() and (child / "src" / "core" / "settings.py").is_file()
        ]
        if len(child_matches) == 1:
            return child_matches[0]
    return None


def discover_rag_mcp_repo(
    explicit_repo: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
    default_candidates: Sequence[Path] | None = None,
) -> Path | None:
    """按 ``--rag-repo`` > ``RAG_MCP_REPO_PATH`` > 默认路径列表探测下游项目根目录。"""
    environ = env if env is not None else os.environ
    if explicit_repo is not None and str(explicit_repo).strip():
        resolved = resolve_rag_mcp_root(Path(str(explicit_repo).strip()))
        if resolved is None:
            raise FileNotFoundError(
                f"MODULAR-RAG-MCP-SERVER src/core/settings.py not found under --rag-repo: "
                f"{explicit_repo}"
            )
        return resolved

    env_repo = environ.get("RAG_MCP_REPO_PATH")
    if env_repo is not None and env_repo.strip():
        resolved = resolve_rag_mcp_root(Path(env_repo.strip()))
        if resolved is None:
            raise FileNotFoundError(
                f"MODULAR-RAG-MCP-SERVER src/core/settings.py not found under RAG_MCP_REPO_PATH: "
                f"{env_repo}"
            )
        return resolved

    candidates = (
        default_candidates if default_candidates is not None else DEFAULT_RAG_REPO_CANDIDATES
    )
    for item in candidates:
        resolved = resolve_rag_mcp_root(item)
        if resolved is not None:
            return resolved
    return None


def discover_rag_python(
    explicit_python: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
    default_conda_python: Path = DEFAULT_RAG_CONDA_PYTHON,
) -> Path:
    """优先探测 ``RAG_MCP`` Conda 环境解释器（只读调用），不存在时回退至 ``sys.executable``。"""
    environ = env if env is not None else os.environ
    if explicit_python is not None and str(explicit_python).strip():
        py_path = Path(str(explicit_python).strip()).expanduser()
        if not py_path.is_file():
            raise FileNotFoundError(f"Specified --rag-python interpreter not found: {py_path}")
        return py_path.resolve()

    env_py = environ.get("RAG_MCP_PYTHON")
    if env_py is not None and env_py.strip():
        py_path = Path(env_py.strip()).expanduser()
        if not py_path.is_file():
            raise FileNotFoundError(f"RAG_MCP_PYTHON interpreter not found: {py_path}")
        return py_path.resolve()

    if default_conda_python.is_file():
        return default_conda_python
    return Path(sys.executable)


def _req_map(data: Mapping[str, Any], key: str, path: str) -> Mapping[str, Any]:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if not isinstance(val, Mapping):
        raise ValueError(f"Expected mapping for field: {path}.{key}")
    return val


def _req_str(data: Mapping[str, Any], key: str, path: str) -> str:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"Expected non-empty string for field: {path}.{key}")
    return val


def _req_int(data: Mapping[str, Any], key: str, path: str) -> int:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"Expected integer for field: {path}.{key}")
    return val


def _req_num(data: Mapping[str, Any], key: str, path: str) -> float:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"Expected number for field: {path}.{key}")
    return float(val)


def _req_bool(data: Mapping[str, Any], key: str, path: str) -> bool:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if not isinstance(val, bool):
        raise ValueError(f"Expected boolean for field: {path}.{key}")
    return val


def _req_list(data: Mapping[str, Any], key: str, path: str) -> list[Any]:
    val = data.get(key)
    if val is None:
        raise ValueError(f"Missing required field: {path}.{key}")
    if not isinstance(val, list):
        raise ValueError(f"Expected list for field: {path}.{key}")
    return val


def validate_rag_settings_dict(data: Mapping[str, Any]) -> None:
    """严格对齐 ``MODULAR-RAG-MCP-SERVER`` ``src/core/settings.py`` 的配置契约校验。"""
    if not isinstance(data, Mapping):
        raise ValueError("Settings root must be a mapping")

    llm = _req_map(data, "llm", "settings")
    _req_str(llm, "provider", "llm")
    _req_str(llm, "model", "llm")
    _req_num(llm, "temperature", "llm")
    _req_int(llm, "max_tokens", "llm")

    embedding = _req_map(data, "embedding", "settings")
    _req_str(embedding, "provider", "embedding")
    _req_str(embedding, "model", "embedding")
    _req_int(embedding, "dimensions", "embedding")

    vector_store = _req_map(data, "vector_store", "settings")
    _req_str(vector_store, "provider", "vector_store")
    _req_str(vector_store, "persist_directory", "vector_store")
    _req_str(vector_store, "collection_name", "vector_store")

    retrieval = _req_map(data, "retrieval", "settings")
    _req_int(retrieval, "dense_top_k", "retrieval")
    _req_int(retrieval, "sparse_top_k", "retrieval")
    _req_int(retrieval, "fusion_top_k", "retrieval")
    rrf_k = _req_int(retrieval, "rrf_k", "retrieval")
    if rrf_k == 0:
        raise ValueError("Missing required field: retrieval.rrf_k")

    rerank = _req_map(data, "rerank", "settings")
    _req_bool(rerank, "enabled", "rerank")
    _req_str(rerank, "provider", "rerank")
    _req_str(rerank, "model", "rerank")
    _req_int(rerank, "top_k", "rerank")

    evaluation = _req_map(data, "evaluation", "settings")
    _req_bool(evaluation, "enabled", "evaluation")
    _req_str(evaluation, "provider", "evaluation")
    _req_list(evaluation, "metrics", "evaluation")

    observability = _req_map(data, "observability", "settings")
    _req_str(observability, "log_level", "observability")
    _req_bool(observability, "trace_enabled", "observability")
    _req_str(observability, "trace_file", "observability")
    _req_bool(observability, "structured_logging", "observability")

    if "ingestion" in data:
        ingestion = _req_map(data, "ingestion", "settings")
        _req_int(ingestion, "chunk_size", "ingestion")
        _req_int(ingestion, "chunk_overlap", "ingestion")
        _req_str(ingestion, "splitter", "ingestion")
        _req_int(ingestion, "batch_size", "ingestion")
        for sub_key in ("chunk_refiner", "metadata_enricher"):
            sub_cfg = ingestion.get(sub_key)
            if sub_cfg is not None:
                if not isinstance(sub_cfg, Mapping):
                    raise ValueError(f"Expected mapping for field: ingestion.{sub_key}")
                if "use_llm" in sub_cfg and not isinstance(sub_cfg["use_llm"], bool):
                    raise ValueError(f"Expected boolean for field: ingestion.{sub_key}.use_llm")

    if "vision_llm" in data:
        vision = _req_map(data, "vision_llm", "settings")
        _req_bool(vision, "enabled", "vision_llm")
        _req_str(vision, "provider", "vision_llm")
        _req_str(vision, "model", "vision_llm")
        _req_int(vision, "max_image_size", "vision_llm")


def assert_path_outside_repo(
    target_path: Path,
    protected_rag_root: Path | None,
    *,
    label: str,
) -> None:
    """确保任何运行时写入路径均严格位于只读下游仓库（含外层同名嵌套目录）之外。"""
    resolved_target = target_path.resolve()
    if not target_path.is_absolute():
        raise ValueError(f"{label} must be an absolute path, got {target_path}")
    if protected_rag_root is None:
        return

    resolved_root = protected_rag_root.resolve()
    protected_dirs: list[Path] = [resolved_root]
    if resolved_root.parent.name == resolved_root.name:
        protected_dirs.append(resolved_root.parent)

    for guarded in protected_dirs:
        if resolved_target == guarded or resolved_target.is_relative_to(guarded):
            raise ValueError(
                f"Security violation: {label} ({resolved_target}) points inside read-only "
                f"downstream repository ({guarded})"
            )


def render_runtime_rag_yaml(
    *,
    template_path: Path,
    output_yaml_path: Path,
    gateway_url: str,
    api_key: str,
    logical_model: str,
    max_tokens: int,
    temp_dir: Path,
    tag: str,
    protected_rag_root: Path | None = None,
) -> dict[str, Any]:
    """基于模板在临时目录渲染隔离的运行时 YAML（persist_directory 与 trace_file 全隔离）。"""
    raw_loaded = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    if not isinstance(raw_loaded, dict):
        raise ValueError(f"Template YAML {template_path} must load as a mapping")

    cfg: dict[str, Any] = copy.deepcopy(raw_loaded)
    validate_rag_settings_dict(cfg)

    gateway_v1 = f"{gateway_url.rstrip('/')}/v1"
    persist_dir = (temp_dir / f"chroma_{tag}").resolve()
    trace_file = (temp_dir / f"traces_{tag}.jsonl").resolve()
    resolved_yaml = output_yaml_path.resolve()

    assert_path_outside_repo(resolved_yaml, protected_rag_root, label="runtime_yaml_path")
    assert_path_outside_repo(
        persist_dir, protected_rag_root, label="vector_store.persist_directory"
    )
    assert_path_outside_repo(trace_file, protected_rag_root, label="observability.trace_file")

    cfg["llm"]["provider"] = "openai"
    cfg["llm"]["model"] = logical_model
    cfg["llm"]["temperature"] = 0.0
    cfg["llm"]["max_tokens"] = max_tokens
    cfg["llm"]["api_key"] = api_key
    cfg["llm"]["base_url"] = gateway_v1

    if isinstance(cfg.get("vision_llm"), dict):
        cfg["vision_llm"]["enabled"] = True
        cfg["vision_llm"]["provider"] = "openai"
        cfg["vision_llm"]["model"] = logical_model
        cfg["vision_llm"]["api_key"] = api_key
        cfg["vision_llm"]["base_url"] = gateway_v1

    cfg["rerank"]["enabled"] = True
    cfg["rerank"]["provider"] = "llm"
    cfg["rerank"]["model"] = logical_model

    if isinstance(cfg.get("ingestion"), dict):
        cfg["ingestion"]["chunk_refiner"] = {"use_llm": True}
        cfg["ingestion"]["metadata_enricher"] = {"use_llm": True}

    cfg["vector_store"]["persist_directory"] = str(persist_dir)
    cfg["observability"]["trace_enabled"] = True
    cfg["observability"]["trace_file"] = str(trace_file)

    validate_rag_settings_dict(cfg)
    resolved_yaml.parent.mkdir(parents=True, exist_ok=True)
    resolved_yaml.write_text(
        yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )
    return cfg


# ============================================================================
# 真实 MODULAR-RAG-MCP-SERVER 只读子进程探针与 CI 独立协议等价回退客户端
# ============================================================================

_REAL_RAG_PROBE_SOURCE: Final[str] = """\
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from src.core.settings import load_settings
from src.core.trace.trace_collector import TraceCollector
from src.core.trace.trace_context import TraceContext
from src.core.types import Chunk
from src.ingestion.transform.chunk_refiner import ChunkRefiner
from src.ingestion.transform.metadata_enricher import MetadataEnricher
from src.libs.llm import LLMFactory, Message, OpenAILLMError
from src.libs.reranker.llm_reranker import LLMReranker


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--action", required=True)
    parser.add_argument("--yaml", required=True)
    parser.add_argument("--payload-json", required=True)
    args = parser.parse_args()

    payload = json.loads(Path(args.payload_json).read_text(encoding="utf-8"))
    settings = load_settings(args.yaml)
    collector = TraceCollector(traces_path=settings.observability.trace_file)

    if args.action == "scenario_1_chat":
        trace = TraceContext(trace_type="query")
        llm = LLMFactory.create(settings)
        resp = llm.chat([Message(role="user", content=payload["prompt"])], trace=trace)
        trace.record_stage("llm_chat", {"provider": settings.llm.provider, "model": resp.model})
        collector.collect(trace)
        out = {
            "provider": settings.llm.provider,
            "llm_class": type(llm).__name__,
            "base_url": getattr(llm, "base_url", None),
            "model": resp.model,
            "content": resp.content,
            "usage": resp.usage,
            "trace_file": str(collector.path),
        }
    elif args.action == "scenario_2a_chunk_refiner":
        trace = TraceContext(trace_type="ingestion")
        chunks = [Chunk.from_dict(item) for item in payload["chunks"]]
        refiner = ChunkRefiner(settings)
        refined = refiner.transform(chunks, trace=trace)
        collector.collect(trace)
        out = {
            "chunks": [c.to_dict() for c in refined],
            "trace_stage": trace.get_stage_data("chunk_refiner") or {},
            "trace_file": str(collector.path),
        }
    elif args.action == "scenario_2b_metadata_enricher":
        trace = TraceContext(trace_type="ingestion")
        chunks = [Chunk.from_dict(item) for item in payload["chunks"]]
        enricher = MetadataEnricher(settings)
        enriched = enricher.transform(chunks, trace=trace)
        collector.collect(trace)
        out = {
            "chunks": [c.to_dict() for c in enriched],
            "trace_stage": trace.get_stage_data("metadata_enricher") or {},
            "trace_file": str(collector.path),
        }
    elif args.action == "scenario_3_llm_reranker":
        trace = TraceContext(trace_type="query")
        reranker = LLMReranker(settings)
        reranked = reranker.rerank(payload["query"], payload["candidates"], trace=trace)
        trace.record_stage("llm_reranker", {"count": len(reranked)})
        collector.collect(trace)
        out = {
            "reranker_class": type(reranker).__name__,
            "reranked": reranked,
            "trace_file": str(collector.path),
        }
    elif args.action == "scenario_4_quota_degradation":
        llm = LLMFactory.create(settings)
        direct_http_402 = False
        direct_error_type = ""
        direct_error_summary = ""
        try:
            llm.chat([Message(role="user", content="probe tight quota 402")])
        except OpenAILLMError as exc:
            direct_error_type = type(exc).__name__
            direct_error_summary = str(exc)
            direct_http_402 = "HTTP 402" in direct_error_summary or "402" in direct_error_summary

        trace = TraceContext(trace_type="ingestion")
        chunks = [Chunk.from_dict(item) for item in payload["chunks"]]
        refiner = ChunkRefiner(settings)
        refined = refiner.transform(chunks, trace=trace)
        collector.collect(trace)
        out = {
            "direct_probe_caught_openai_llm_error": bool(direct_error_type == "OpenAILLMError"),
            "direct_probe_http_402": direct_http_402,
            "direct_probe_error_type": direct_error_type,
            "direct_probe_error": direct_error_summary,
            "chunks": [c.to_dict() for c in refined],
            "trace_stage": trace.get_stage_data("chunk_refiner") or {},
            "trace_file": str(collector.path),
        }
    else:
        raise ValueError(f"Unsupported action: {args.action}")

    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
"""


def _standalone_rule_based_refine(text_val: str) -> str:
    """与 ``MODULAR-RAG-MCP-SERVER`` ``ChunkRefiner._rule_based_refine`` 等价的规则清理。"""
    if not text_val or not text_val.strip():
        return ""
    cleaned = re.sub(
        r"─{10,}.*?(?:Page \d+|Footer|Section \d+|©|Confidential).*?─{10,}",
        "",
        text_val,
        flags=re.IGNORECASE | re.DOTALL,
    )
    cleaned = re.sub(r"─{10,}", "", cleaned)
    cleaned = re.sub(r"<!--.*?-->", "", cleaned, flags=re.DOTALL)
    cleaned = re.sub(r"<[^>]+>", "", cleaned)
    cleaned = re.sub(r" {2,}", " ", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    cleaned = "\n".join(line.rstrip() for line in cleaned.split("\n")).strip()
    return cleaned


def _standalone_parse_metadata(response_text: str) -> dict[str, Any]:
    """与 ``MetadataEnricher._parse_llm_response`` 等价的 ``Title/Summary/Tags`` 解析。"""
    title_match = re.search(r"Title:\s*(.+?)(?:\n|$)", response_text, re.IGNORECASE)
    summary_match = re.search(
        r"Summary:\s*(.+?)(?:\n(?:Tags:|$))", response_text, re.IGNORECASE | re.DOTALL
    )
    tags_match = re.search(r"Tags:\s*(.+?)(?:\n|$)", response_text, re.IGNORECASE)

    title = title_match.group(1).strip() if title_match else "Untitled"
    summary = summary_match.group(1).strip() if summary_match else response_text[:500]
    tags = (
        [t.strip() for t in tags_match.group(1).strip().split(",") if t.strip()]
        if tags_match
        else []
    )
    return {"title": title or "Untitled", "summary": summary, "tags": tags}


def _standalone_append_trace(
    trace_path: Path,
    *,
    trace_type: str,
    stage: str,
    data: Mapping[str, Any],
) -> None:
    trace_path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "trace_id": str(uuid.uuid4()),
        "trace_type": trace_type,
        "started_at": datetime.now(UTC).isoformat(),
        "finished_at": datetime.now(UTC).isoformat(),
        "stages": [{"stage": stage, "data": dict(data)}],
    }
    with trace_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False) + "\n")


class _StandaloneOpenAILLMError(RuntimeError):
    """无下游仓库时的 ``OpenAILLMError`` 等价异常。"""


def _standalone_call_chat(
    llm_cfg: Mapping[str, Any],
    prompt: str,
) -> dict[str, Any]:
    base_url = str(llm_cfg.get("base_url") or "https://api.openai.com/v1").rstrip("/")
    api_key = str(llm_cfg.get("api_key") or "")
    model = str(llm_cfg["model"])
    temperature = float(llm_cfg["temperature"])
    max_tokens = int(llm_cfg["max_tokens"])

    url = f"{base_url}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(url, json=payload, headers=headers)
        if resp.status_code != 200:
            detail = resp.text
            with contextlib.suppress(Exception):
                body = resp.json()
                if isinstance(body, Mapping) and isinstance(body.get("error"), Mapping):
                    detail = str(body["error"].get("message") or body["error"])
            raise _StandaloneOpenAILLMError(
                f"[OpenAI] API error (HTTP {resp.status_code}): {detail}"
            )
        parsed = resp.json()
        if not isinstance(parsed, dict):
            raise _StandaloneOpenAILLMError("Unexpected non-dict JSON response")
        return parsed


def _run_standalone_rag_action_sync(
    action: str,
    yaml_path: Path,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """在未检出下游仓库的 CI 环境执行协议 100% 等价的 YAML 驱动调用。"""
    loaded = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    if not isinstance(loaded, Mapping):
        raise ValueError("Runtime YAML must contain a mapping")
    validate_rag_settings_dict(loaded)

    llm_cfg = loaded["llm"]
    trace_path = Path(str(loaded["observability"]["trace_file"]))

    if action == "scenario_1_chat":
        raw_resp = _standalone_call_chat(llm_cfg, str(payload["prompt"]))
        content = str(raw_resp["choices"][0]["message"]["content"])
        model = str(raw_resp.get("model") or llm_cfg["model"])
        usage = raw_resp.get("usage")
        _standalone_append_trace(
            trace_path,
            trace_type="query",
            stage="llm_chat",
            data={"provider": str(llm_cfg["provider"]), "model": model},
        )
        return {
            "provider": str(llm_cfg["provider"]),
            "llm_class": "StandaloneOpenAILLM",
            "base_url": str(llm_cfg.get("base_url")),
            "model": model,
            "content": content,
            "usage": usage,
            "trace_file": str(trace_path),
        }

    if action in {"scenario_2a_chunk_refiner", "scenario_4_quota_degradation"}:
        direct_caught = False
        direct_402 = False
        direct_err = ""
        if action == "scenario_4_quota_degradation":
            try:
                _standalone_call_chat(llm_cfg, "probe tight quota 402")
            except _StandaloneOpenAILLMError as exc:
                direct_caught = True
                direct_err = str(exc)
                direct_402 = "HTTP 402" in direct_err

        raw_chunks = list(payload["chunks"])
        max_workers = min(5, max(1, len(raw_chunks)))
        refined_list: list[dict[str, Any] | None] = [None] * len(raw_chunks)
        llm_cnt = 0
        fb_cnt = 0

        def _refine_one(item: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
            rule_txt = _standalone_rule_based_refine(str(item["text"]))
            try:
                resp = _standalone_call_chat(
                    llm_cfg,
                    f"Refine the following chunk faithfully:\n\n{rule_txt}",
                )
                cand = str(resp["choices"][0]["message"]["content"]).strip()
                if cand:
                    return (
                        {
                            "id": item["id"],
                            "text": cand,
                            "metadata": {**dict(item["metadata"]), "refined_by": "llm"},
                        },
                        "llm",
                    )
            except Exception:
                pass
            return (
                {
                    "id": item["id"],
                    "text": rule_txt,
                    "metadata": {**dict(item["metadata"]), "refined_by": "rule"},
                },
                "rule",
            )

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = {pool.submit(_refine_one, ch): idx for idx, ch in enumerate(raw_chunks)}
            for fut in as_completed(futs):
                idx = futs[fut]
                ch_out, mode = fut.result()
                refined_list[idx] = ch_out
                if mode == "llm":
                    llm_cnt += 1
                else:
                    fb_cnt += 1

        stage_data = {
            "total_chunks": len(raw_chunks),
            "success_count": len(raw_chunks),
            "llm_enhanced_count": llm_cnt,
            "fallback_count": fb_cnt,
            "use_llm": True,
            "parallel": True,
            "max_workers": max_workers,
        }
        _standalone_append_trace(
            trace_path, trace_type="ingestion", stage="chunk_refiner", data=stage_data
        )
        final_chunks = [c for c in refined_list if c is not None]
        if action == "scenario_4_quota_degradation":
            return {
                "direct_probe_caught_openai_llm_error": direct_caught,
                "direct_probe_http_402": direct_402,
                "direct_probe_error_type": "OpenAILLMError" if direct_caught else "",
                "direct_probe_error": direct_err,
                "chunks": final_chunks,
                "trace_stage": stage_data,
                "trace_file": str(trace_path),
            }
        return {
            "chunks": final_chunks,
            "trace_stage": stage_data,
            "trace_file": str(trace_path),
        }

    if action == "scenario_2b_metadata_enricher":
        raw_chunks = list(payload["chunks"])
        max_workers = min(5, max(1, len(raw_chunks)))
        enriched_list: list[dict[str, Any] | None] = [None] * len(raw_chunks)
        llm_cnt = 0

        def _enrich_one(item: Mapping[str, Any]) -> dict[str, Any]:
            resp = _standalone_call_chat(
                llm_cfg,
                f"Extract Title, Summary, and Tags for:\n\n{str(item['text'])[:2000]}",
            )
            meta = _standalone_parse_metadata(str(resp["choices"][0]["message"]["content"]))
            return {
                "id": item["id"],
                "text": item["text"],
                "metadata": {**dict(item["metadata"]), **meta, "enriched_by": "llm"},
            }

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            enrich_futs = {pool.submit(_enrich_one, ch): idx for idx, ch in enumerate(raw_chunks)}
            for enrich_fut in as_completed(enrich_futs):
                idx = enrich_futs[enrich_fut]
                enriched_list[idx] = enrich_fut.result()
                llm_cnt += 1

        stage_data = {
            "total_chunks": len(raw_chunks),
            "success_count": len(raw_chunks),
            "llm_enhanced_count": llm_cnt,
            "fallback_count": 0,
            "use_llm": True,
            "parallel": True,
            "max_workers": max_workers,
        }
        _standalone_append_trace(
            trace_path, trace_type="ingestion", stage="metadata_enricher", data=stage_data
        )
        return {
            "chunks": [c for c in enriched_list if c is not None],
            "trace_stage": stage_data,
            "trace_file": str(trace_path),
        }

    if action == "scenario_3_llm_reranker":
        candidates = list(payload["candidates"])
        passages_str = "\n".join(f"Passage ID: {c['id']}\nText: {c['text']}\n" for c in candidates)
        prompt = (
            f"Score candidate passages for query: {payload['query']}\n\n"
            f"Passages:\n{passages_str}\nOutput a JSON array."
        )
        raw_resp = _standalone_call_chat(llm_cfg, prompt)
        content_text = str(raw_resp["choices"][0]["message"]["content"]).strip()
        if content_text.startswith("```json"):
            content_text = content_text[7:]
        elif content_text.startswith("```"):
            content_text = content_text[3:]
        if content_text.endswith("```"):
            content_text = content_text[:-3]
        scored_items = json.loads(content_text.strip())

        id_map = {str(c["id"]): dict(c) for c in candidates}
        reranked: list[dict[str, Any]] = []
        for entry in scored_items:
            pid = str(entry["passage_id"])
            if pid in id_map:
                copied = dict(id_map[pid])
                copied["rerank_score"] = float(entry["score"])
                reranked.append(copied)
        reranked.sort(key=lambda x: float(x.get("rerank_score", 0.0)), reverse=True)
        _standalone_append_trace(
            trace_path,
            trace_type="query",
            stage="llm_reranker",
            data={"count": len(reranked)},
        )
        return {
            "reranker_class": "StandaloneLLMReranker",
            "reranked": reranked,
            "trace_file": str(trace_path),
        }

    raise ValueError(f"Unsupported standalone action: {action}")


async def _invoke_rag_action(
    *,
    driver_mode: str,
    action: str,
    yaml_path: Path,
    payload: Mapping[str, Any],
    temp_dir: Path,
    rag_repo_root: Path | None,
    rag_python: Path,
) -> dict[str, Any]:
    """统一调度真实 ``MODULAR-RAG-MCP-SERVER`` 只读子进程或独立 YAML 回退客户端。"""
    if driver_mode == DRIVER_MODE_STANDALONE:
        return await asyncio.to_thread(_run_standalone_rag_action_sync, action, yaml_path, payload)

    if rag_repo_root is None:
        raise RuntimeError("rag_repo_root must not be None in real_modular_rag_mcp mode")

    probe_script = temp_dir / "rag_mcp_probe.py"
    if not probe_script.is_file():
        probe_script.write_text(_REAL_RAG_PROBE_SOURCE, encoding="utf-8")

    payload_file = temp_dir / f"payload_{action}_{uuid.uuid4().hex[:8]}.json"
    payload_file.write_text(json.dumps(dict(payload), ensure_ascii=False), encoding="utf-8")

    pycache_dir = temp_dir / "rag_pycache"
    rag_tmp_dir = temp_dir / "rag_tmp"
    pycache_dir.mkdir(parents=True, exist_ok=True)
    rag_tmp_dir.mkdir(parents=True, exist_ok=True)

    probe_env = dict(os.environ)
    probe_env.pop("OPENAI_API_KEY", None)
    probe_env.update(
        {
            "PYTHONPATH": str(rag_repo_root),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONPYCACHEPREFIX": str(pycache_dir),
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
            "TEMP": str(rag_tmp_dir),
            "TMP": str(rag_tmp_dir),
            "TMPDIR": str(rag_tmp_dir),
        }
    )

    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = await asyncio.create_subprocess_exec(
        str(rag_python),
        "-B",
        str(probe_script),
        "--action",
        action,
        "--yaml",
        str(yaml_path),
        "--payload-json",
        str(payload_file),
        cwd=str(temp_dir),
        env=probe_env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        creationflags=creationflags,
    )
    try:
        async with asyncio.timeout(45.0):
            stdout_bytes, stderr_bytes = await proc.communicate()
    finally:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
            with contextlib.suppress(Exception):
                await asyncio.shield(proc.wait())

    stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(
            f"RAG-MCP subprocess action '{action}' failed (rc={proc.returncode}):\n"
            f"STDOUT:\n{stdout_text[-1500:]}\nSTDERR:\n{stderr_text[-1500:]}"
        )

    last_line = stdout_text.splitlines()[-1] if stdout_text else ""
    parsed = json.loads(last_line)
    if not isinstance(parsed, dict):
        raise RuntimeError(f"Expected JSON object from RAG-MCP probe, got: {last_line[:200]}")
    return parsed


def _parse_m7_prometheus_metrics(raw_metrics: str) -> dict[str, Any]:
    """扩展提取 M7 关注的重试转移、402 配额拦截与 Reconciler 对账指标。"""
    base = parse_prometheus_snapshot(raw_metrics)
    router_failover_total = 0.0
    insufficient_quota_total = 0.0
    reconciler_reclaimed: float | None = None
    reconciler_drift_detected: float | None = None
    reconciler_max_drift: float | None = None

    for raw_line in raw_metrics.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        expr, val_str = parts[0], parts[1]
        try:
            val = float(val_str)
        except ValueError:
            continue

        if expr.startswith("fluxgate_router_failover_total{"):
            router_failover_total += val
        elif (
            expr.startswith("fluxgate_quota_rejected_total{")
            and 'reason="insufficient_quota"' in expr
        ):
            insufficient_quota_total += val
        elif expr == "fluxgate_reconciler_reclaimed_total":
            reconciler_reclaimed = val
        elif expr == "fluxgate_reconciler_drift_detected_total":
            reconciler_drift_detected = val
        elif expr in {
            "fluxgate_reconciler_last_max_drift_micros",
            "fluxgate_reconciler_last_max_abs_drift_micros",
        }:
            reconciler_max_drift = val

    return {
        **base,
        "fluxgate_router_failover_total": round(router_failover_total, 1),
        "fluxgate_quota_rejected_insufficient_quota": round(insufficient_quota_total, 1),
        "fluxgate_reconciler_reclaimed_total": reconciler_reclaimed,
        "fluxgate_reconciler_drift_detected_total": reconciler_drift_detected,
        "fluxgate_reconciler_last_max_drift_micros": reconciler_max_drift,
    }


async def _probe_python_version(python_exe: Path) -> str:
    proc = await asyncio.create_subprocess_exec(
        str(python_exe),
        "-B",
        "-c",
        "import platform; print(platform.python_version())",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, _ = await proc.communicate()
    if proc.returncode == 0:
        return out.decode("utf-8", errors="replace").strip() or "unknown"
    return "unknown"


# ============================================================================
# M7 四大上下游闭环场景编排与 1.3 节账实核验主入口
# ============================================================================


async def _audit_tenants_via_admin_and_storage(
    *,
    gateway_url: str,
    admin_token: str,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    settings: Settings,
    tenant_specs: Sequence[tuple[int, int]],
    backup_channel_id: int,
) -> dict[str, Any]:
    """排空异步 Worker、触发 Reconciler 对账，并交叉核验控制面 API 与底层 MySQL/Redis。"""
    tenant_ids = [tid for tid, _ in tenant_specs]
    await _wait_workers_drained(
        session_factory,
        redis_client,
        tenant_ids=tenant_ids,
        expected_consume_count=7,
        timeout_s=60.0,
    )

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
        raise RuntimeError("Failed to acquire Reconciler distributed lock during M7 audit")

    audit_records: list[TenantTightBudgetRecord] = []
    admin_snapshots: dict[str, Any] = {}
    auth_headers = {"Authorization": f"Bearer {admin_token}"}

    async with (
        session_factory() as session,
        httpx.AsyncClient(base_url=gateway_url, timeout=15.0) as admin_http,
    ):
        for tid, initial_bal in tenant_specs:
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
                    initial_balance_micros=initial_bal,
                    final_mysql_balance_micros=int(mysql_bal_raw),
                    final_redis_balance_micros=redis_bal,
                    consume_ledger_sum_micros=int(ledger_row[0]),
                    consume_ledger_count=int(ledger_row[1]),
                    request_log_cost_sum_micros=int(reqlog_row[0]),
                    request_log_count=int(reqlog_row[1]),
                )
            )

            ledgers_resp = await admin_http.get(
                f"/admin/tenants/{tid}/ledgers",
                params={"change_type": "CONSUME", "limit": 100},
                headers=auth_headers,
            )
            ledgers_resp.raise_for_status()
            ledgers_json = ledgers_resp.json()

            reqlogs_resp = await admin_http.get(
                f"/admin/tenants/{tid}/request-logs",
                params={"limit": 100},
                headers=auth_headers,
            )
            reqlogs_resp.raise_for_status()
            reqlogs_json = reqlogs_resp.json()

            usage_resp = await admin_http.get(
                f"/admin/tenants/{tid}/analytics/usage",
                headers=auth_headers,
            )
            usage_resp.raise_for_status()
            usage_json = usage_resp.json()

            consume_items = list(ledgers_json["items"])
            reqlog_items = list(reqlogs_json["items"])
            usage_summary = dict(usage_json["summary"])

            api_consume_sum = sum(int(x["amount_micros"]) for x in consume_items)
            api_reqlog_sum = sum(int(x["cost_micros"]) for x in reqlog_items)
            if api_consume_sum != int(ledger_row[0]) or api_reqlog_sum != int(reqlog_row[0]):
                raise AssertionError(
                    f"Admin API ledger/log sum mismatch for tenant {tid}: "
                    f"api_consume={api_consume_sum}, db_consume={ledger_row[0]}"
                )
            if int(usage_summary["total_cost_micros"]) != api_reqlog_sum:
                raise AssertionError(
                    f"Usage analytics cost mismatch for tenant {tid}: "
                    f"usage={usage_summary['total_cost_micros']}, reqlogs={api_reqlog_sum}"
                )

            fallback_logs = [
                row for row in reqlog_items if int(row.get("fallback_count") or 0) >= 1
            ]
            admin_snapshots[f"tenant_{tid}"] = {
                "tenant_id": tid,
                "consume_ledger_count": len(consume_items),
                "consume_ledger_sum_micros": api_consume_sum,
                "request_log_count": len(reqlog_items),
                "request_log_cost_sum_micros": api_reqlog_sum,
                "fallback_request_count": len(fallback_logs),
                "backup_channel_failover_logged": any(
                    int(row.get("channel_id") or 0) == backup_channel_id for row in fallback_logs
                ),
                "usage_summary": usage_summary,
            }

        metrics_resp = await admin_http.get("/metrics")
        metrics_resp.raise_for_status()
        metrics_snapshot = _parse_m7_prometheus_metrics(metrics_resp.text)

    main_tid, _ = tenant_specs[0]
    tight_tid, _ = tenant_specs[1]
    main_snap = admin_snapshots[f"tenant_{main_tid}"]
    tight_snap = admin_snapshots[f"tenant_{tight_tid}"]

    if (
        int(main_snap["fallback_request_count"]) < 1
        or not main_snap["backup_channel_failover_logged"]
    ):
        raise AssertionError(
            f"Expected main tenant to record >=1 backup failover in request_logs, got: {main_snap}"
        )
    if int(main_snap["usage_summary"]["fallback_requests"]) < 1:
        raise AssertionError("Expected usage analytics summary.fallback_requests >= 1")
    if int(tight_snap["consume_ledger_count"]) != 0 or int(tight_snap["request_log_count"]) != 0:
        raise AssertionError(f"Expected 0 charges on tight-quota tenant, got: {tight_snap}")
    if float(metrics_snapshot["fluxgate_quota_rejected_insufficient_quota"]) < 3.0:
        raise AssertionError(
            f"Expected >=3 insufficient_quota rejections in /metrics, got: {metrics_snapshot}"
        )

    invariant_report = verify_tight_budget_invariants(
        audit_records,
        sampled_redis_balances=[
            rec.final_redis_balance_micros
            for rec in audit_records
            if rec.final_redis_balance_micros is not None
        ],
        reconciler_drift_count=reconcile_stats.drift_detected_count,
    )
    if not invariant_report.passed:
        raise AssertionError(
            f"Section 1.3 invariant violations detected: {invariant_report.violations}"
        )

    return {
        "reconciler": {
            "lock_acquired": reconcile_stats.lock_acquired,
            "tenants_checked": reconcile_stats.tenants_checked,
            "reservations_reclaimed": reconcile_stats.reservations_reclaimed,
            "drift_detected_count": reconcile_stats.drift_detected_count,
            "tenants_repaired": reconcile_stats.tenants_repaired,
            "max_abs_drift_micros": reconcile_stats.max_abs_drift_micros,
        },
        "invariant_audit": invariant_report.to_dict(),
        "admin_api_verification": admin_snapshots,
        "metrics_snapshot": metrics_snapshot,
        "all_invariants_passed": True,
    }


async def run_rag_mcp_demo(
    *,
    output_path: Path | None = None,
    force_clean: bool = False,
    rag_repo: str | Path | None = None,
    rag_python: str | Path | None = None,
    standalone_fallback: bool = False,
    require_real_rag: bool = False,
) -> dict[str, Any]:
    """执行 M7 上下游 4 大闭环场景并生成脱敏实测报告。"""
    started_mono = time.perf_counter()
    base_settings = Settings()

    discovered_rag_root = None if standalone_fallback else discover_rag_mcp_repo(rag_repo)
    if require_real_rag and discovered_rag_root is None:
        raise RuntimeError(
            "--require-real-rag was specified, but MODULAR-RAG-MCP-SERVER repository was not found"
        )

    driver_mode = DRIVER_MODE_REAL if discovered_rag_root is not None else DRIVER_MODE_STANDALONE
    resolved_rag_python = discover_rag_python(rag_python)
    rag_python_ver = await _probe_python_version(resolved_rag_python)

    mysql_engine, session_factory = init_mysql(base_settings)
    redis_client: Redis = Redis.from_url(base_settings.redis_url, decode_responses=True)
    subprocesses: list[ManagedSubprocess] = []
    storage_claimed = False

    admin_token = f"m7-admin-{secrets.token_urlsafe(24)}"
    fernet_key = Fernet.generate_key().decode("ascii")
    channel_api_key = f"sk-mock-upstream-{secrets.token_hex(8)}"
    secret_replacements: dict[str, str] = {
        admin_token: "<redacted-admin-token>",
        fernet_key: "<redacted-fernet-key>",
        channel_api_key: "<redacted-channel-key>",
    }
    path_replacements: list[tuple[Path, str]] = [
        (Path(tempfile.gettempdir()), "<temp_dir>"),
        (_REPO_ROOT, "<fluxgate_repo>"),
        (Path.home(), "<user_home>"),
    ]
    if "fluxgate" in Path(sys.executable).parts:
        path_replacements.append((Path(sys.executable), "<conda:fluxgate>/python"))
    if "RAG_MCP" in resolved_rag_python.parts:
        path_replacements.append((resolved_rag_python, "<conda:RAG_MCP>/python"))
    if discovered_rag_root is not None:
        path_replacements.append((discovered_rag_root, "<MODULAR-RAG-MCP-SERVER>"))
        if discovered_rag_root.parent.name == discovered_rag_root.name:
            path_replacements.append((discovered_rag_root.parent, "<MODULAR-RAG-MCP-SERVER>"))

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
            prefix="fluxgate_m7_rag_", ignore_cleanup_errors=True
        ) as tmp_root_str:
            tmp_dir = Path(tmp_root_str).resolve()
            worker_tmp = tmp_dir / "worker_tmp"
            rag_runtime_dir = tmp_dir / "rag_runtime"
            worker_tmp.mkdir(parents=True, exist_ok=True)
            rag_runtime_dir.mkdir(parents=True, exist_ok=True)
            path_replacements.extend(
                [
                    (rag_runtime_dir, "<temp_dir>"),
                    (worker_tmp, "<temp_dir>"),
                    (tmp_dir, "<temp_dir>"),
                ]
            )

            p_primary, p_backup, p_gateway = _allocate_free_ports(3)
            primary_url = f"http://127.0.0.1:{p_primary}"
            backup_url = f"http://127.0.0.1:{p_backup}"
            gateway_url = f"http://127.0.0.1:{p_gateway}"

            pythonpath = os.pathsep.join([str(_SRC_ROOT), str(_REPO_ROOT)])
            shared_env = dict(os.environ)
            shared_env.update(
                {
                    "PYTHONPATH": pythonpath,
                    "APP_ENV": "dev",
                    "ALLOW_PRIVATE_UPSTREAM_URLS": "true",
                    "MYSQL_DSN": base_settings.mysql_dsn,
                    "MYSQL_POOL_SIZE": "10",
                    "MYSQL_MAX_OVERFLOW": "20",
                    "REDIS_URL": base_settings.redis_url,
                    "REDIS_MAX_CONNECTIONS": "100",
                    "ADMIN_BOOTSTRAP_TOKEN": admin_token,
                    "FERNET_KEY": fernet_key,
                    "CB_WINDOW_SECONDS": "60",
                    "CB_FAILURE_THRESHOLD": "5",
                    "CB_OPEN_COOLDOWN_SECONDS": "30",
                    "ROUTER_MAX_RETRIES": "2",
                    "ROUTER_FAILOVER_TIMEOUT_SECONDS": "30.0",
                    "BILLING_BLOCK_MS": "150",
                    "LOG_WRITER_FLUSH_INTERVAL_MS": "150",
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
                "MOCK_OUTPUT_TOKENS": "24",
                "MOCK_INCLUDE_USAGE": "true",
            }
            backup_env = {
                **shared_env,
                "MOCK_HOST": "127.0.0.1",
                "MOCK_PORT": str(p_backup),
                "MOCK_FIRST_TOKEN_DELAY_MS": "5",
                "MOCK_TOKENS_PER_SECOND": "0",
                "MOCK_OUTPUT_TOKENS": "24",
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
                    billing_block_ms=150,
                    log_writer_flush_interval_ms=150,
                    reconciler_interval_seconds=60,
                )

                # 1. 初始化充足额度的主租户与主备双渠道映射
                main_manifest = await seed_environment(
                    SeedConfig(
                        gateway_url=gateway_url,
                        admin_token=admin_token,
                        primary_upstream_url=primary_url,
                        backup_upstream_url=backup_url,
                        logical_model="gpt-4o-mini",
                        upstream_model="mock-gpt-4o-mini",
                        tenants=1,
                        balance_micros=100_000_000,
                        rpm_limit=6000,
                        tpm_limit=10_000_000,
                        concurrency_limit=200,
                        input_micros_per_1m=150_000,
                        output_micros_per_1m=600_000,
                        default_max_tokens=256,
                        channel_api_key=channel_api_key,
                        tenant_name_prefix="m7-rag-main",
                    )
                )
                main_tenant = main_manifest.tenants[0]
                secret_replacements[main_tenant.api_key] = mask_fluxgate_key(main_tenant.api_key)
                if main_manifest.backup_channel_id is None:
                    raise RuntimeError("Expected backup_channel_id in main seed manifest")

                main_yaml_path = rag_runtime_dir / "settings.main.runtime.yaml"
                render_runtime_rag_yaml(
                    template_path=DEFAULT_TEMPLATE_YAML,
                    output_yaml_path=main_yaml_path,
                    gateway_url=gateway_url,
                    api_key=main_tenant.api_key,
                    logical_model="gpt-4o-mini",
                    max_tokens=256,
                    temp_dir=rag_runtime_dir,
                    tag="main",
                    protected_rag_root=discovered_rag_root,
                )

                # ============================================================
                # 场景 1：YAML 零代码接入验证（load_settings -> LLMFactory -> chat）
                # ============================================================
                s1_t0 = time.perf_counter()
                for mock_u in (primary_url, backup_url):
                    await _configure_mock(
                        mock_u,
                        {
                            "first_token_delay_ms": 5,
                            "first_token_jitter_ms": 0,
                            "tokens_per_second": 0.0,
                            "output_tokens": 24,
                            "output_text": SCENARIO_1_OUTPUT_TEXT,
                            "include_usage": True,
                            "faults": {"server_error_prob": 0.0},
                        },
                        reset_stats=True,
                    )

                s1_res = await _invoke_rag_action(
                    driver_mode=driver_mode,
                    action="scenario_1_chat",
                    yaml_path=main_yaml_path,
                    payload={
                        "prompt": (
                            "Verify zero-code YAML integration between MODULAR-RAG-MCP-SERVER "
                            "and FluxGate."
                        )
                    },
                    temp_dir=rag_runtime_dir,
                    rag_repo_root=discovered_rag_root,
                    rag_python=resolved_rag_python,
                )
                s1_usage = s1_res.get("usage")
                if (
                    s1_res.get("provider") != "openai"
                    or s1_res.get("content") != SCENARIO_1_OUTPUT_TEXT
                    or not isinstance(s1_usage, Mapping)
                    or int(s1_usage.get("prompt_tokens") or 0) <= 0
                    or int(s1_usage.get("completion_tokens") or 0) <= 0
                ):
                    raise AssertionError(f"Scenario 1 chat verification failed: {s1_res}")

                scenario_1_report: dict[str, Any] = {
                    "passed": True,
                    "elapsed_ms": round((time.perf_counter() - s1_t0) * 1000.0, 2),
                    "provider": s1_res["provider"],
                    "llm_class": s1_res["llm_class"],
                    "upstream_model_returned": s1_res["model"],
                    "response_preview": str(s1_res["content"])[:120],
                    "usage": dict(s1_usage),
                }

                # ============================================================
                # 场景 2：C5 ChunkRefiner 并发润色 + C6 MetadataEnricher 结构化抽取
                # ============================================================
                s2_t0 = time.perf_counter()
                for mock_u in (primary_url, backup_url):
                    await _configure_mock(
                        mock_u,
                        {
                            "first_token_delay_ms": 5,
                            "first_token_jitter_ms": 0,
                            "tokens_per_second": 0.0,
                            "output_tokens": 32,
                            "output_text": SCENARIO_2A_REFINED_TEXT,
                            "include_usage": True,
                            "faults": {"server_error_prob": 0.0},
                        },
                        reset_stats=False,
                    )

                s2a_res = await _invoke_rag_action(
                    driver_mode=driver_mode,
                    action="scenario_2a_chunk_refiner",
                    yaml_path=main_yaml_path,
                    payload={"chunks": _NOISY_CHUNKS_S2A},
                    temp_dir=rag_runtime_dir,
                    rag_repo_root=discovered_rag_root,
                    rag_python=resolved_rag_python,
                )
                s2a_chunks = list(s2a_res["chunks"])
                if len(s2a_chunks) != 3 or not all(
                    c["metadata"].get("refined_by") == "llm" for c in s2a_chunks
                ):
                    raise AssertionError(f"Scenario 2A ChunkRefiner failed: {s2a_res}")

                for mock_u in (primary_url, backup_url):
                    await _configure_mock(
                        mock_u,
                        {
                            "first_token_delay_ms": 5,
                            "first_token_jitter_ms": 0,
                            "tokens_per_second": 0.0,
                            "output_tokens": 48,
                            "output_text": SCENARIO_2B_METADATA_TEXT,
                            "include_usage": True,
                            "faults": {"server_error_prob": 0.0},
                        },
                        reset_stats=False,
                    )

                s2b_res = await _invoke_rag_action(
                    driver_mode=driver_mode,
                    action="scenario_2b_metadata_enricher",
                    yaml_path=main_yaml_path,
                    payload={"chunks": _ENRICH_CHUNKS_S2B},
                    temp_dir=rag_runtime_dir,
                    rag_repo_root=discovered_rag_root,
                    rag_python=resolved_rag_python,
                )
                s2b_chunks = list(s2b_res["chunks"])
                if len(s2b_chunks) != 2 or not all(
                    c["metadata"].get("enriched_by") == "llm"
                    and c["metadata"].get("title") == "FluxGate Zero-Overdraft Streaming Billing"
                    and isinstance(c["metadata"].get("tags"), list)
                    and len(c["metadata"]["tags"]) == 5
                    for c in s2b_chunks
                ):
                    raise AssertionError(f"Scenario 2B MetadataEnricher failed: {s2b_res}")

                scenario_2_report: dict[str, Any] = {
                    "passed": True,
                    "elapsed_ms": round((time.perf_counter() - s2_t0) * 1000.0, 2),
                    "chunk_refiner": {
                        "input_chunks": len(_NOISY_CHUNKS_S2A),
                        "refined_by_llm_count": sum(
                            1 for c in s2a_chunks if c["metadata"].get("refined_by") == "llm"
                        ),
                        "trace_stage": s2a_res["trace_stage"],
                    },
                    "metadata_enricher": {
                        "input_chunks": len(_ENRICH_CHUNKS_S2B),
                        "enriched_by_llm_count": sum(
                            1 for c in s2b_chunks if c["metadata"].get("enriched_by") == "llm"
                        ),
                        "sample_extracted_metadata": {
                            "title": s2b_chunks[0]["metadata"]["title"],
                            "summary": s2b_chunks[0]["metadata"]["summary"],
                            "tags": s2b_chunks[0]["metadata"]["tags"],
                        },
                        "trace_stage": s2b_res["trace_stage"],
                    },
                }

                # ============================================================
                # 场景 3：B7.7 LLMReranker × 主渠道 HTTP 500 首包前无感故障转移
                # ============================================================
                s3_t0 = time.perf_counter()
                rerank_json_str = json.dumps(SCENARIO_3_RERANK_ITEMS, ensure_ascii=False)
                await _configure_mock(
                    primary_url,
                    {
                        "first_token_delay_ms": 2,
                        "first_token_jitter_ms": 0,
                        "tokens_per_second": 0.0,
                        "output_tokens": 16,
                        "include_usage": True,
                        "faults": {"server_error_prob": 1.0},
                    },
                    reset_stats=True,
                )
                await _configure_mock(
                    backup_url,
                    {
                        "first_token_delay_ms": 5,
                        "first_token_jitter_ms": 0,
                        "tokens_per_second": 0.0,
                        "output_tokens": 64,
                        "output_text": rerank_json_str,
                        "include_usage": True,
                        "faults": {"server_error_prob": 0.0},
                    },
                    reset_stats=True,
                )

                s3_res = await _invoke_rag_action(
                    driver_mode=driver_mode,
                    action="scenario_3_llm_reranker",
                    yaml_path=main_yaml_path,
                    payload={"query": _RERANK_QUERY_S3, "candidates": _RERANK_CANDIDATES_S3},
                    temp_dir=rag_runtime_dir,
                    rag_repo_root=discovered_rag_root,
                    rag_python=resolved_rag_python,
                )
                reranked = list(s3_res["reranked"])
                primary_s3_stats = await _fetch_mock_stats(primary_url)
                backup_s3_stats = await _fetch_mock_stats(backup_url)

                # 立即恢复 Primary 健康
                await _configure_mock(
                    primary_url,
                    {
                        "first_token_delay_ms": 5,
                        "first_token_jitter_ms": 0,
                        "tokens_per_second": 0.0,
                        "output_tokens": 24,
                        "output_text": SCENARIO_1_OUTPUT_TEXT,
                        "include_usage": True,
                        "faults": {"server_error_prob": 0.0},
                    },
                    reset_stats=False,
                )

                if (
                    len(reranked) != 3
                    or reranked[0]["id"] != "p2"
                    or float(reranked[0]["rerank_score"]) != 3.0
                    or int(primary_s3_stats["requests_total"]) < 1
                    or int(backup_s3_stats["requests_total"]) != 1
                ):
                    raise AssertionError(
                        f"Scenario 3 LLMReranker failover failed: reranked={reranked}, "
                        f"primary={primary_s3_stats}, backup={backup_s3_stats}"
                    )

                scenario_3_report: dict[str, Any] = {
                    "passed": True,
                    "elapsed_ms": round((time.perf_counter() - s3_t0) * 1000.0, 2),
                    "reranker_class": s3_res["reranker_class"],
                    "top_passage_id": reranked[0]["id"],
                    "top_rerank_score": float(reranked[0]["rerank_score"]),
                    "ordered_passage_ids": [str(item["id"]) for item in reranked],
                    "primary_fault_attempts": int(primary_s3_stats["requests_total"]),
                    "backup_served_requests": int(backup_s3_stats["requests_total"]),
                }

                # ============================================================
                # 场景 4：402 insufficient_quota 零透支拦截 × 下游优雅降级 + 账实核验
                # ============================================================
                s4_t0 = time.perf_counter()
                tight_manifest = await seed_environment(
                    SeedConfig(
                        gateway_url=gateway_url,
                        admin_token=admin_token,
                        primary_upstream_url=primary_url,
                        backup_upstream_url=backup_url,
                        logical_model="gpt-4o-mini",
                        upstream_model="mock-gpt-4o-mini",
                        tenants=1,
                        balance_micros=1,
                        rpm_limit=6000,
                        tpm_limit=10_000_000,
                        concurrency_limit=200,
                        input_micros_per_1m=150_000,
                        output_micros_per_1m=600_000,
                        default_max_tokens=256,
                        channel_api_key=channel_api_key,
                        tenant_name_prefix="m7-rag-tight",
                    )
                )
                tight_tenant = tight_manifest.tenants[0]
                secret_replacements[tight_tenant.api_key] = mask_fluxgate_key(tight_tenant.api_key)

                tight_yaml_path = rag_runtime_dir / "settings.tight.runtime.yaml"
                render_runtime_rag_yaml(
                    template_path=DEFAULT_TEMPLATE_YAML,
                    output_yaml_path=tight_yaml_path,
                    gateway_url=gateway_url,
                    api_key=tight_tenant.api_key,
                    logical_model="gpt-4o-mini",
                    max_tokens=256,
                    temp_dir=rag_runtime_dir,
                    tag="tight",
                    protected_rag_root=discovered_rag_root,
                )

                primary_before_s4 = int((await _fetch_mock_stats(primary_url))["requests_total"])
                backup_before_s4 = int((await _fetch_mock_stats(backup_url))["requests_total"])

                s4_res = await _invoke_rag_action(
                    driver_mode=driver_mode,
                    action="scenario_4_quota_degradation",
                    yaml_path=tight_yaml_path,
                    payload={"chunks": _NOISY_CHUNKS_S4},
                    temp_dir=rag_runtime_dir,
                    rag_repo_root=discovered_rag_root,
                    rag_python=resolved_rag_python,
                )

                primary_after_s4 = int((await _fetch_mock_stats(primary_url))["requests_total"])
                backup_after_s4 = int((await _fetch_mock_stats(backup_url))["requests_total"])
                upstream_leaked_s4 = (primary_after_s4 - primary_before_s4) + (
                    backup_after_s4 - backup_before_s4
                )

                s4_chunks = list(s4_res["chunks"])
                if (
                    not s4_res.get("direct_probe_caught_openai_llm_error")
                    or not s4_res.get("direct_probe_http_402")
                    or len(s4_chunks) != 2
                    or not all(
                        c["metadata"].get("refined_by") == "rule"
                        and "<div>" not in c["text"]
                        and "<!--" not in c["text"]
                        for c in s4_chunks
                    )
                    or upstream_leaked_s4 != 0
                ):
                    raise AssertionError(
                        f"Scenario 4 quota 402 graceful degradation failed: "
                        f"res={s4_res}, upstream_leaked={upstream_leaked_s4}"
                    )

                # 验证临时 trace_file 已写入合法 JSONL 且隔离在临时目录
                main_trace_path = Path(str(s1_res["trace_file"]))
                tight_trace_path = Path(str(s4_res["trace_file"]))
                assert_path_outside_repo(
                    main_trace_path, discovered_rag_root, label="main_trace_path"
                )
                assert_path_outside_repo(
                    tight_trace_path, discovered_rag_root, label="tight_trace_path"
                )
                main_trace_lines = [
                    ln
                    for ln in main_trace_path.read_text(encoding="utf-8").splitlines()
                    if ln.strip()
                ]
                tight_trace_lines = [
                    ln
                    for ln in tight_trace_path.read_text(encoding="utf-8").splitlines()
                    if ln.strip()
                ]
                if len(main_trace_lines) != 4 or len(tight_trace_lines) != 1:
                    raise AssertionError(
                        f"Unexpected isolated trace line counts: "
                        f"main={len(main_trace_lines)}, tight={len(tight_trace_lines)}"
                    )

                accounting_audit = await _audit_tenants_via_admin_and_storage(
                    gateway_url=gateway_url,
                    admin_token=admin_token,
                    session_factory=session_factory,
                    redis_client=redis_client,
                    settings=runtime_settings,
                    tenant_specs=[
                        (main_tenant.tenant_id, 100_000_000),
                        (tight_tenant.tenant_id, 1),
                    ],
                    backup_channel_id=main_manifest.backup_channel_id,
                )

                scenario_4_report: dict[str, Any] = {
                    "passed": True,
                    "elapsed_ms": round((time.perf_counter() - s4_t0) * 1000.0, 2),
                    "direct_probe_http_402_verified": True,
                    "direct_probe_error_type": s4_res["direct_probe_error_type"],
                    "direct_probe_error_message": s4_res["direct_probe_error"],
                    "chunk_refiner_fallback": {
                        "input_chunks": len(_NOISY_CHUNKS_S4),
                        "refined_by_rule_count": sum(
                            1 for c in s4_chunks if c["metadata"].get("refined_by") == "rule"
                        ),
                        "html_and_footer_stripped": True,
                        "trace_stage": s4_res["trace_stage"],
                    },
                    "upstream_requests_leaked_on_402": upstream_leaked_s4,
                    "isolated_trace_lines": {
                        "main_tenant_traces": len(main_trace_lines),
                        "tight_tenant_traces": len(tight_trace_lines),
                    },
                    "accounting_and_reconciler_audit": accounting_audit,
                }
            finally:
                for managed in reversed(subprocesses):
                    await asyncio.to_thread(_stop_managed_process, managed)
                subprocesses.clear()

        total_elapsed_s = round(time.perf_counter() - started_mono, 3)
        raw_report: dict[str, Any] = {
            "run_id": str(uuid.uuid4()),
            "generated_at": datetime.now(UTC).isoformat(),
            "milestone": "M7",
            "driver_mode": driver_mode,
            "environment": {
                "platform": platform.platform(),
                "system": platform.system(),
                "fluxgate_python_version": platform.python_version(),
                "rag_driver_python_version": rag_python_ver,
                "rag_repo_detected": discovered_rag_root is not None,
                "rag_repo_folder_name": (
                    discovered_rag_root.name if discovered_rag_root is not None else None
                ),
                "mysql_version": mysql_ver,
                "redis_version": redis_ver,
                "topology": (
                    "MODULAR-RAG-MCP-SERVER (YAML OpenAILLM) -> FluxGate (uvicorn + workers) "
                    "-> Primary/Backup mock_upstream"
                ),
            },
            "tenants": {
                "main_tenant": {
                    "tenant_id": main_tenant.tenant_id,
                    "key_id": main_tenant.key_id,
                    "key_prefix": mask_fluxgate_key(main_tenant.api_key),
                    "initial_balance_micros": 100_000_000,
                },
                "tight_quota_tenant": {
                    "tenant_id": tight_tenant.tenant_id,
                    "key_id": tight_tenant.key_id,
                    "key_prefix": mask_fluxgate_key(tight_tenant.api_key),
                    "initial_balance_micros": 1,
                },
            },
            "scenarios": {
                "scenario_1_yaml_zero_code_chat": scenario_1_report,
                "scenario_2_concurrent_refiner_and_enricher": scenario_2_report,
                "scenario_3_llm_reranker_transparent_failover": scenario_3_report,
                "scenario_4_quota_402_graceful_degradation_and_audit": scenario_4_report,
            },
            "summary": {
                "all_passed": bool(
                    scenario_1_report["passed"]
                    and scenario_2_report["passed"]
                    and scenario_3_report["passed"]
                    and scenario_4_report["passed"]
                ),
                "driver_mode": driver_mode,
                "total_gateway_llm_calls_succeeded": 7,
                "total_gateway_402_interceptions": 3,
                "section_1_3_max_discrepancy_micros": 0,
                "total_elapsed_seconds": total_elapsed_s,
            },
        }

        sanitized_report: dict[str, Any] = sanitize_report_payload(
            raw_report,
            secret_replacements=secret_replacements,
            path_replacements=path_replacements,
        )
        serialized = json.dumps(sanitized_report, indent=2, ensure_ascii=False) + "\n"
        for raw_secret in secret_replacements:
            if raw_secret and raw_secret in serialized:
                raise AssertionError("Raw secret leaked into serialized M7 report JSON")
        if _RAW_SK_RE.search(serialized) or _RAW_LONG_FG_RE.search(serialized):
            raise AssertionError("Unredacted sk-/fg- credential leaked into M7 report JSON")
        if _WIN_USER_HOME_RE.search(serialized) or _POSIX_USER_HOME_RE.search(serialized):
            raise AssertionError("Local user directory path leaked into M7 report JSON")

        target_out = output_path if output_path is not None else DEFAULT_OUTPUT_JSON
        target_out.parent.mkdir(parents=True, exist_ok=True)
        target_out.write_text(serialized, encoding="utf-8")
        return sanitized_report
    finally:
        for managed in reversed(subprocesses):
            await asyncio.to_thread(_stop_managed_process, managed)
        if storage_claimed:
            with contextlib.suppress(Exception):
                await cleanup_benchmark_storage(mysql_engine, redis_client)
        await redis_client.aclose()
        await close_mysql(mysql_engine)


def build_arg_parser() -> argparse.ArgumentParser:
    """构造 ``scripts/demo_rag_mcp.py`` 命令行参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="demo_rag_mcp.py",
        description=(
            "Run M7 zero-invasion YAML closed-loop integration demo between "
            "MODULAR-RAG-MCP-SERVER and FluxGate."
        ),
    )
    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT_JSON),
        help="Output JSON report path (default: benchmarks/results/m7_rag_mcp_demo.json)",
    )
    parser.add_argument(
        "--force-clean",
        action="store_true",
        default=False,
        help="Clean existing MySQL business rows and Redis prefixes before running the demo",
    )
    parser.add_argument(
        "--rag-repo",
        default=None,
        help="Optional path to MODULAR-RAG-MCP-SERVER repo (outer or inner directory)",
    )
    parser.add_argument(
        "--rag-python",
        default=None,
        help="Optional Python interpreter for read-only MODULAR-RAG-MCP-SERVER subprocess",
    )
    parser.add_argument(
        "--standalone-fallback",
        action="store_true",
        default=False,
        help="Force protocol-equivalent standalone YAML + HTTP client mode",
    )
    parser.add_argument(
        "--require-real-rag",
        action="store_true",
        default=False,
        help="Fail if local MODULAR-RAG-MCP-SERVER repository is not detected",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 同步入口。"""
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    out_path = Path(str(args.output))
    report = asyncio.run(
        run_rag_mcp_demo(
            output_path=out_path,
            force_clean=bool(args.force_clean),
            rag_repo=args.rag_repo,
            rag_python=args.rag_python,
            standalone_fallback=bool(args.standalone_fallback),
            require_real_rag=bool(args.require_real_rag),
        )
    )
    print(
        json.dumps(
            {
                "output": str(out_path),
                "driver_mode": report["driver_mode"],
                "summary": report["summary"],
            },
            ensure_ascii=False,
        )
    )
    return 0 if report["summary"]["all_passed"] else 1


__all__ = [
    "BUSINESS_TABLES",
    "DEFAULT_OUTPUT_JSON",
    "DEFAULT_RAG_CONDA_PYTHON",
    "DEFAULT_RAG_REPO_CANDIDATES",
    "DEFAULT_TEMPLATE_YAML",
    "DRIVER_MODE_REAL",
    "DRIVER_MODE_STANDALONE",
    "REDIS_BENCH_PREFIXES",
    "assert_path_outside_repo",
    "build_arg_parser",
    "discover_rag_mcp_repo",
    "discover_rag_python",
    "main",
    "mask_fluxgate_key",
    "redact_secrets",
    "render_runtime_rag_yaml",
    "resolve_rag_mcp_root",
    "run_rag_mcp_demo",
    "sanitize_report_payload",
    "validate_rag_settings_dict",
]


if __name__ == "__main__":
    raise SystemExit(main())
