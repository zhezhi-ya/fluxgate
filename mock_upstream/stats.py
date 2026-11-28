"""线程与协程安全的 Mock 运行统计收集器（对应 DEV_SPEC 6.7.1）。"""

import copy
import threading
from collections.abc import Mapping
from typing import Any, Literal

FaultKind = Literal["rate_limit", "server_error", "timeout", "midstream_abort"]

MASK_PREFIX = "****"
VISIBLE_SUFFIX_LEN = 4


def mask_authorization_header(raw_value: str) -> str:
    """脱敏 Authorization 请求头：仅保留凭证末 4 位，不泄露完整密钥明文。"""
    stripped = raw_value.strip()
    if stripped.lower().startswith("bearer "):
        credential = stripped[7:].strip()
    else:
        credential = stripped

    if len(credential) <= VISIBLE_SUFFIX_LEN:
        return MASK_PREFIX
    return f"{MASK_PREFIX}{credential[-VISIBLE_SUFFIX_LEN:]}"


def sanitize_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """将请求头键统一转为小写，并对 authorization 做脱敏处理。"""
    sanitized: dict[str, str] = {}
    for key, value in headers.items():
        lower_key = key.lower()
        if lower_key == "authorization":
            sanitized[lower_key] = mask_authorization_header(value)
        else:
            sanitized[lower_key] = value
    return sanitized


def _empty_fault_counts() -> dict[FaultKind, int]:
    return {
        "rate_limit": 0,
        "server_error": 0,
        "timeout": 0,
        "midstream_abort": 0,
    }


class MockStats:
    """使用 ``threading.Lock`` 保护并发计数的统计中心（同步无 ``await``，天然免疫取消打断）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._requests_total: int = 0
        self._active_streams: int = 0
        self._streams_completed: int = 0
        self._streams_closed_by_client: int = 0
        self._faults_injected: dict[FaultKind, int] = _empty_fault_counts()
        self._last_request: dict[str, Any] | None = None
        self._completion_seq: int = 0
        self._active_timeout_holds: int = 0

    def record_request(self, *, headers: Mapping[str, str], body: dict[str, Any]) -> int:
        """登记一次对话请求并返回单调递增序号 ``n``（用于构造 ``chatcmpl-mock-<n>``）。"""
        safe_headers = sanitize_headers(headers)
        body_copy = copy.deepcopy(body)
        with self._lock:
            self._requests_total += 1
            self._completion_seq += 1
            self._last_request = {
                "headers": safe_headers,
                "body": body_copy,
            }
            return self._completion_seq

    def record_fault(self, fault: FaultKind) -> None:
        """记录一次注入的故障计数。"""
        with self._lock:
            self._faults_injected[fault] += 1

    def on_stream_start(self) -> None:
        """流式响应开始时增加活跃流计数。"""
        with self._lock:
            self._active_streams += 1

    def on_stream_end(self, *, outcome: Literal["completed", "client_closed", "aborted"]) -> None:
        """流式响应结束时原子回落活跃流并按结局累加统计。"""
        with self._lock:
            self._active_streams = max(0, self._active_streams - 1)
            if outcome == "completed":
                self._streams_completed += 1
            elif outcome == "client_closed":
                self._streams_closed_by_client += 1

    def inc_timeout_hold(self) -> None:
        """记录进入 timeout 故障挂起的在途连接数（仅供内部/测试观测释放，不入对外 JSON）。"""
        with self._lock:
            self._active_timeout_holds += 1

    def dec_timeout_hold(self) -> None:
        """释放进入 timeout 故障挂起的在途连接数。"""
        with self._lock:
            self._active_timeout_holds = max(0, self._active_timeout_holds - 1)

    @property
    def active_timeout_holds(self) -> int:
        """当前处于 timeout 故障挂起中的连接数。"""
        with self._lock:
            return self._active_timeout_holds

    def snapshot(self) -> dict[str, Any]:
        """导出 ``GET /mock/stats`` 标准 JSON 快照。"""
        with self._lock:
            return {
                "requests_total": self._requests_total,
                "active_streams": self._active_streams,
                "streams_completed": self._streams_completed,
                "streams_closed_by_client": self._streams_closed_by_client,
                "faults_injected": dict(self._faults_injected),
                "last_request": copy.deepcopy(self._last_request),
            }

    def reset(self) -> dict[str, Any]:
        """清零累计统计与 ``last_request``（保留真实仍在途的 ``active_streams`` 计数）。"""
        with self._lock:
            self._requests_total = 0
            self._streams_completed = 0
            self._streams_closed_by_client = 0
            self._faults_injected = _empty_fault_counts()
            self._last_request = None
            self._completion_seq = 0
            return {
                "requests_total": self._requests_total,
                "active_streams": self._active_streams,
                "streams_completed": self._streams_completed,
                "streams_closed_by_client": self._streams_closed_by_client,
                "faults_injected": dict(self._faults_injected),
                "last_request": None,
            }
