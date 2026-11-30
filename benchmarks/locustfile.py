"""FluxGate Locust 全链路混合负载压测脚本（对应 DEV_SPEC 第 5、6.12.2 节）。

支持标准启动方式（Web UI 与 Headless）：
    locust -f benchmarks/locustfile.py --host http://127.0.0.1:8000
    python -m locust -f benchmarks/locustfile.py --headless \\
        --host http://127.0.0.1:8000 -u 50 -r 50 -t 12s

环境变量：
- ``BENCH_SEED_FILE``：``seed_demo.py --output-json`` 生成的凭证 JSON 文件路径
- ``BENCH_API_KEYS``：逗号分隔 ``fg-...`` 列表（多租户轮询或随机抽样）
- ``BENCH_KEY_STRATEGY``：``round_robin``（默认）或 ``random``
- ``BENCH_MODEL``：逻辑模型名（默认 ``gpt-4o-mini``，未显式设置时优先取 ``BENCH_SEED_FILE``）
- ``BENCH_MAX_TOKENS``：单次补全 ``max_tokens``（默认 ``32``）
- ``BENCH_WAIT_MIN_S`` / ``BENCH_WAIT_MAX_S``：请求间思考等待秒数（默认均为 ``0.0``）
- ``BENCH_ALLOW_429``：``1`` / ``true`` 时将预期内的 429 记为独立统计项 ``... [429]``，不计入失败
- ``BENCH_ALLOW_402``：``1`` / ``true`` 时将预期内的 402 记为独立统计项 ``... [402]``，不计入失败
- ``BENCH_WEIGHT_STREAM`` / ``BENCH_WEIGHT_SYNC`` / ``BENCH_WEIGHT_MODELS``：权重（默认 70:25:5）
"""

from __future__ import annotations

import contextlib
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from locust import HttpUser, between, task
from requests.adapters import HTTPAdapter

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from benchmarks import (  # noqa: E402
    MODELS_ENDPOINT_NAME,
    SSE_TTFT_METRIC_NAME,
    SSE_TTFT_METRIC_TYPE,
    STREAM_ENDPOINT_NAME,
    SYNC_ENDPOINT_NAME,
    BenchRuntimeConfig,
    consume_sse_chunks,
    drain_and_close_stream_response,
    format_locust_status_failure,
    handle_expected_locust_rejection,
    load_bench_config,
    set_locust_request_meta,
)

_DEFAULT_PROMPT = "Provide a concise overview of token bucket rate limiting in API gateways."
_RUNTIME_CONFIG = load_bench_config()


class FluxGateUser(HttpUser):
    """FluxGate 网关真实业务混合负载模型（SSE 流式 70% : 同步对话 25% : 模型发现 5%）。"""

    wait_time = between(_RUNTIME_CONFIG.wait_min_s, _RUNTIME_CONFIG.wait_max_s)

    def on_start(self) -> None:
        self._cfg = load_bench_config()
        adapter = HTTPAdapter(pool_connections=256, pool_maxsize=256)
        self.client.mount("http://", adapter)
        self.client.mount("https://", adapter)

    def _auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._cfg.pick_api_key()}"}

    @task(_RUNTIME_CONFIG.weight_stream)
    def chat_completions_stream(self) -> None:
        """权重 70：SSE 流式对话，实时上报 ``chat_sse_ttft`` 首包毫秒分布并校验 ``[DONE]``。"""
        cfg = self._cfg
        headers = self._auth_headers()
        payload = {
            "model": cfg.model,
            "messages": [{"role": "user", "content": _DEFAULT_PROMPT}],
            "stream": True,
            "max_tokens": cfg.max_tokens,
        }
        t0 = time.perf_counter()
        with self.client.post(
            "/v1/chat/completions",
            json=payload,
            headers=headers,
            stream=True,
            catch_response=True,
            name=STREAM_ENDPOINT_NAME,
            timeout=(5.0, 30.0),
        ) as response:
            try:
                if response.status_code != 200:
                    drain_and_close_stream_response(response)
                    if handle_expected_locust_rejection(
                        response, base_name=STREAM_ENDPOINT_NAME, cfg=cfg
                    ):
                        return
                    response.failure(format_locust_status_failure(response))
                    return

                def _report_ttft(ttft_ms: float) -> None:
                    self.environment.events.request.fire(
                        request_type=SSE_TTFT_METRIC_TYPE,
                        name=SSE_TTFT_METRIC_NAME,
                        response_time=ttft_ms,
                        response_length=0,
                        exception=None,
                        context={},
                    )

                try:
                    sse_result = consume_sse_chunks(
                        response.iter_content(chunk_size=None),
                        t0=t0,
                        on_first_data=_report_ttft,
                    )
                except Exception as exc:
                    elapsed_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
                    set_locust_request_meta(response, elapsed_ms=elapsed_ms)
                    response.failure(f"SSE transport error: {type(exc).__name__}: {exc}")
                    return

                set_locust_request_meta(
                    response,
                    elapsed_ms=sse_result.total_ms,
                    length=sse_result.total_bytes,
                )
                if not sse_result.ok:
                    response.failure(
                        f"SSE stream failed ({sse_result.error_code}): {sse_result.error_message}"
                    )
                    return
                response.success()
            finally:
                with contextlib.suppress(Exception):
                    response.close()

    @task(_RUNTIME_CONFIG.weight_sync)
    def chat_completions_sync(self) -> None:
        """权重 25：非流式对话，校验 HTTP 200 与合法 ``choices`` JSON 结构。"""
        cfg = self._cfg
        headers = self._auth_headers()
        payload = {
            "model": cfg.model,
            "messages": [{"role": "user", "content": _DEFAULT_PROMPT}],
            "stream": False,
            "max_tokens": cfg.max_tokens,
        }
        with self.client.post(
            "/v1/chat/completions",
            json=payload,
            headers=headers,
            stream=False,
            catch_response=True,
            name=SYNC_ENDPOINT_NAME,
            timeout=(5.0, 30.0),
        ) as response:
            if handle_expected_locust_rejection(response, base_name=SYNC_ENDPOINT_NAME, cfg=cfg):
                return
            if response.status_code != 200:
                response.failure(format_locust_status_failure(response))
                return
            try:
                body = response.json()
            except ValueError:
                response.failure("Invalid JSON response in sync completion")
                return
            choices = body.get("choices") if isinstance(body, Mapping) else None
            if not isinstance(choices, Sequence) or not choices:
                response.failure("Missing or empty 'choices' in sync completion")
                return
            first = choices[0]
            if not isinstance(first, Mapping) or not isinstance(first.get("message"), Mapping):
                response.failure("Malformed choices[0].message in sync completion")
                return
            response.success()

    @task(_RUNTIME_CONFIG.weight_models)
    def list_models(self) -> None:
        """权重 5：查询 ``GET /v1/models``，校验列表包含目标逻辑模型。"""
        cfg = self._cfg
        headers = self._auth_headers()
        with self.client.get(
            "/v1/models",
            headers=headers,
            catch_response=True,
            name=MODELS_ENDPOINT_NAME,
            timeout=(5.0, 15.0),
        ) as response:
            if handle_expected_locust_rejection(response, base_name=MODELS_ENDPOINT_NAME, cfg=cfg):
                return
            if response.status_code != 200:
                response.failure(format_locust_status_failure(response))
                return
            try:
                body = response.json()
            except ValueError:
                response.failure("Invalid JSON response from /v1/models")
                return
            if not isinstance(body, Mapping) or body.get("object") != "list":
                response.failure("Unexpected /v1/models envelope")
                return
            items = body.get("data")
            if not isinstance(items, Sequence):
                response.failure("Missing 'data' list in /v1/models")
                return
            model_ids = {
                str(item.get("id")) for item in items if isinstance(item, Mapping) and "id" in item
            }
            if cfg.model not in model_ids:
                response.failure(f"Target model {cfg.model!r} missing from /v1/models")
                return
            response.success()


__all__ = [
    "BenchRuntimeConfig",
    "FluxGateUser",
    "MODELS_ENDPOINT_NAME",
    "SSE_TTFT_METRIC_NAME",
    "SSE_TTFT_METRIC_TYPE",
    "STREAM_ENDPOINT_NAME",
    "SYNC_ENDPOINT_NAME",
    "load_bench_config",
]
