"""Prometheus 指标注册、低基数打点封装与 Redis 实时抓取桥接（DEV_SPEC 6.5、6.11.4）。

低基数标签铁律：
- 严禁将 ``request_id``、``internal_request_id``、``api_key_id``、``tenant_id`` 或未匹配路由的
  原始 URL Path 放入任何 Prometheus Label！
- HTTP 路由标签仅取匹配后的路由模板（如 ``/admin/tenants/{tenant_id}``），
  未命中统一为 ``"unmatched"``。
- ``/metrics`` 抓取前以 ``1.0s`` 超时 best-effort 采集 Redis Stream 积压、Pending、熔断状态与
  ``Reconciler`` 跨进程对账 Hash（``metrics:reconciler``）；Redis 不可用时置
  ``fluxgate_redis_scrape_up = 0`` 并正常返回进程内指标，绝不抛出 5xx。
"""

import asyncio
import logging
import threading
import time
from collections.abc import Mapping
from typing import Any, Final

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from redis.exceptions import RedisError, ResponseError

logger = logging.getLogger(__name__)

RECONCILER_METRICS_HASH_KEY: Final = "metrics:reconciler"
CB_CHANNEL_SCAN_PREFIX: Final = "cb:channel:"

STREAM_BACKLOG_TARGETS: Final[tuple[tuple[str, str], ...]] = (
    ("billing_ledger", "stream:billing_ledger"),
    ("request_logs", "stream:request_logs"),
    ("billing_dlq", "stream:billing_dlq"),
)

STREAM_PENDING_TARGETS: Final[tuple[tuple[str, str, str], ...]] = (
    ("billing_ledger", "stream:billing_ledger", "fluxgate_billing"),
    ("request_logs", "stream:request_logs", "fluxgate_request_logs"),
)

CB_STATE_VALUES: Final[dict[str, int]] = {
    "closed": 0,
    "half_open": 1,
    "open": 2,
}

HTTP_DURATION_BUCKETS: Final[tuple[float, ...]] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
    120.0,
)

PROXY_TTFT_BUCKETS: Final[tuple[float, ...]] = (
    0.01,
    0.025,
    0.05,
    0.1,
    0.2,
    0.35,
    0.5,
    0.75,
    1.0,
    1.5,
    2.5,
    5.0,
    10.0,
    30.0,
)

# 1–2. 全局 HTTP 请求计数与耗时直方图（低基数：method, route, status）
FLUXGATE_HTTP_REQUESTS_TOTAL = Counter(
    "fluxgate_http_requests_total",
    "Total number of HTTP requests processed by FluxGate.",
    labelnames=("method", "route", "status"),
)

FLUXGATE_HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "fluxgate_http_request_duration_seconds",
    "End-to-end HTTP request duration in seconds (including full SSE streaming).",
    labelnames=("method", "route"),
    buckets=HTTP_DURATION_BUCKETS,
)

# 3–5. 数据面反向代理、TTFT 与首包前跨渠道故障转移指标
FLUXGATE_PROXY_REQUESTS_TOTAL = Counter(
    "fluxgate_proxy_requests_total",
    "Total number of upstream proxy requests finalized.",
    labelnames=("model", "channel_id", "outcome", "status"),
)

FLUXGATE_PROXY_TTFT_SECONDS = Histogram(
    "fluxgate_proxy_ttft_seconds",
    "Upstream streaming Time-To-First-Token (TTFT) in seconds.",
    labelnames=("model", "channel_id"),
    buckets=PROXY_TTFT_BUCKETS,
)

FLUXGATE_ROUTER_FAILOVER_TOTAL = Counter(
    "fluxgate_router_failover_total",
    "Total number of pre-first-byte failovers across upstream channels.",
    labelnames=("model", "from_channel_id", "reason"),
)

# 6–8. 分布式三态熔断器状态、转移与拦截计数
FLUXGATE_CIRCUIT_BREAKER_STATE = Gauge(
    "fluxgate_circuit_breaker_state",
    "Current circuit breaker state per channel (0=closed, 1=half_open, 2=open).",
    labelnames=("channel_id",),
)

FLUXGATE_CIRCUIT_BREAKER_TRANSITIONS_TOTAL = Counter(
    "fluxgate_circuit_breaker_transitions_total",
    "Total number of circuit breaker state transitions.",
    labelnames=("channel_id", "to_state"),
)

FLUXGATE_CIRCUIT_BREAKER_REJECTED_TOTAL = Counter(
    "fluxgate_circuit_breaker_rejected_total",
    "Total number of candidate attempts skipped due to circuit breaker state.",
    labelnames=("channel_id", "state"),
)

# 9–10. 限流拒绝与配额/未定价拒绝计数
FLUXGATE_RATELIMIT_REJECTED_TOTAL = Counter(
    "fluxgate_ratelimit_rejected_total",
    "Total number of requests rejected by the multi-dimensional rate limiter.",
    labelnames=("dimension",),
)

FLUXGATE_QUOTA_REJECTED_TOTAL = Counter(
    "fluxgate_quota_rejected_total",
    "Total number of requests rejected due to insufficient quota or missing pricing.",
    labelnames=("reason",),
)

# 11–12. Redis Stream 积压与消费者组 Pending 长度
FLUXGATE_STREAM_BACKLOG_ENTRIES = Gauge(
    "fluxgate_stream_backlog_entries",
    "Current number of entries in Redis Streams (XLEN).",
    labelnames=("stream",),
)

FLUXGATE_STREAM_PENDING_ENTRIES = Gauge(
    "fluxgate_stream_pending_entries",
    "Current number of unacknowledged pending entries in Redis Stream consumer groups (XPENDING).",
    labelnames=("stream", "group"),
)

# 13. 跨进程 Reconciler 对账指标桥接（来自 Redis Hash metrics:reconciler）与抓取探活
FLUXGATE_RECONCILER_RECLAIMED_TOTAL = Gauge(
    "fluxgate_reconciler_reclaimed_total",
    "Cumulative number of expired inflight reservations reclaimed by Reconciler.",
)

FLUXGATE_RECONCILER_DRIFT_DETECTED_TOTAL = Gauge(
    "fluxgate_reconciler_drift_detected_total",
    "Cumulative number of balance invariant drifts detected by Reconciler.",
)

FLUXGATE_RECONCILER_DRIFT_REPAIRED_TOTAL = Gauge(
    "fluxgate_reconciler_drift_repaired_total",
    "Cumulative number of Redis balance drifts repaired via CAS by Reconciler.",
)

FLUXGATE_RECONCILER_LAST_MAX_DRIFT_MICROS = Gauge(
    "fluxgate_reconciler_last_max_drift_micros",
    "Maximum absolute balance drift (in micros) observed during the last Reconciler run.",
)

FLUXGATE_RECONCILER_LAST_RUN_TIMESTAMP_SECONDS = Gauge(
    "fluxgate_reconciler_last_run_timestamp_seconds",
    "Unix timestamp (seconds) of the last completed Reconciler run.",
)

FLUXGATE_REDIS_SCRAPE_UP = Gauge(
    "fluxgate_redis_scrape_up",
    "Whether the real-time Redis metrics scrape succeeded on /metrics (1=up, 0=down).",
)

_KNOWN_HTTP_METHODS: Final[frozenset[str]] = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"}
)
_KNOWN_RATELIMIT_DIMENSIONS: Final[frozenset[str]] = frozenset(
    {"requests", "tokens", "concurrency", "request_too_large"}
)
_KNOWN_QUOTA_REASONS: Final[frozenset[str]] = frozenset(
    {"insufficient_quota", "pricing_not_configured"}
)

_TRACKED_CB_LOCK = threading.Lock()
_TRACKED_CB_CHANNELS: set[str] = set()

_WARN_INTERVAL_S: Final = 30.0
_last_scrape_warn_at: float | None = None


def _warn_scrape_throttled(message: str, *args: object, exc: BaseException | None = None) -> None:
    global _last_scrape_warn_at
    now = time.monotonic()
    if _last_scrape_warn_at is not None and now - _last_scrape_warn_at < _WARN_INTERVAL_S:
        return
    _last_scrape_warn_at = now
    logger.warning(message, *args, exc_info=exc)


def _to_str(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _safe_nonneg_float(raw: object) -> float:
    if raw is None:
        return 0.0
    try:
        val = float(_to_str(raw))
    except (TypeError, ValueError):
        return 0.0
    if val < 0.0 or val != val or val == float("inf"):
        return 0.0
    return val


def observe_http_request(
    *,
    method: str,
    route: str,
    status_code: int,
    duration_seconds: float,
) -> None:
    """记录单次 HTTP 请求的低基数计数与端到端耗时。"""
    upper_method = method.upper()
    safe_method = upper_method if upper_method in _KNOWN_HTTP_METHODS else "OTHER"
    safe_route = route if route else "unmatched"
    safe_status = str(int(status_code))
    FLUXGATE_HTTP_REQUESTS_TOTAL.labels(
        method=safe_method,
        route=safe_route,
        status=safe_status,
    ).inc()
    FLUXGATE_HTTP_REQUEST_DURATION_SECONDS.labels(
        method=safe_method,
        route=safe_route,
    ).observe(max(0.0, float(duration_seconds)))


def record_proxy_request(
    *,
    model: str,
    channel_id: int | None,
    outcome: str,
    status: int,
) -> None:
    """记录一次数据面代理收尾结果（无渠道时 ``channel_id="none"``）。"""
    channel_label = str(int(channel_id)) if channel_id is not None else "none"
    FLUXGATE_PROXY_REQUESTS_TOTAL.labels(
        model=model,
        channel_id=channel_label,
        outcome=outcome,
        status=str(int(status)),
    ).inc()


def observe_proxy_ttft(*, model: str, channel_id: int, ttft_seconds: float) -> None:
    """记录流式请求首包延迟（TTFT，秒）。"""
    FLUXGATE_PROXY_TTFT_SECONDS.labels(
        model=model,
        channel_id=str(int(channel_id)),
    ).observe(max(0.0, float(ttft_seconds)))


def record_router_failover(*, model: str, from_channel_id: int, reason: str) -> None:
    """记录一次首包前跨渠道故障转移切换。"""
    FLUXGATE_ROUTER_FAILOVER_TOTAL.labels(
        model=model,
        from_channel_id=str(int(from_channel_id)),
        reason=reason,
    ).inc()


def record_cb_state(channel_id: int | str, state: str) -> None:
    """更新单渠道熔断状态 Gauge（0=closed, 1=half_open, 2=open）。"""
    cid_label = str(channel_id)
    val = CB_STATE_VALUES.get(state)
    if val is None or not cid_label.isascii() or not cid_label.isdigit():
        return
    with _TRACKED_CB_LOCK:
        _TRACKED_CB_CHANNELS.add(cid_label)
    FLUXGATE_CIRCUIT_BREAKER_STATE.labels(channel_id=cid_label).set(val)


def record_cb_transition(channel_id: int, to_state: str) -> None:
    """记录一次熔断器状态转移计数。"""
    if to_state not in CB_STATE_VALUES:
        return
    FLUXGATE_CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
        channel_id=str(int(channel_id)),
        to_state=to_state,
    ).inc()


def record_cb_rejected(channel_id: int, state: str) -> None:
    """记录一次因熔断器 OPEN 或 HALF_OPEN 探测占用而跳过候选渠道的计数。"""
    if state not in ("open", "half_open"):
        return
    FLUXGATE_CIRCUIT_BREAKER_REJECTED_TOTAL.labels(
        channel_id=str(int(channel_id)),
        state=state,
    ).inc()


def record_ratelimit_rejected(dimension: str) -> None:
    """记录一次多维限流拒绝（dimension 属于 requests|tokens|concurrency|request_too_large）。"""
    if dimension not in _KNOWN_RATELIMIT_DIMENSIONS:
        return
    FLUXGATE_RATELIMIT_REJECTED_TOTAL.labels(dimension=dimension).inc()


def record_quota_rejected(reason: str) -> None:
    """记录配额不足或未配置定价拒绝（reason 属于 insufficient_quota|pricing_not_configured）。"""
    if reason not in _KNOWN_QUOTA_REASONS:
        return
    FLUXGATE_QUOTA_REJECTED_TOTAL.labels(reason=reason).inc()


async def scrape_redis_metrics(redis_client: Any, *, timeout_s: float = 1.0) -> bool:
    """在 ``timeout_s`` 预算内 best-effort 抓取 Redis 实时指标；返回是否成功。"""
    if redis_client is None or not hasattr(redis_client, "xlen"):
        FLUXGATE_REDIS_SCRAPE_UP.set(0)
        return False

    try:
        async with asyncio.timeout(max(0.05, timeout_s)):
            # 1. Stream 积压长度（XLEN 对不存在的 Key 返回 0，同时验证 Redis 连接可用）
            for stream_label, stream_key in STREAM_BACKLOG_TARGETS:
                xlen_val = int(await redis_client.xlen(stream_key))
                FLUXGATE_STREAM_BACKLOG_ENTRIES.labels(stream=stream_label).set(max(0, xlen_val))

            # 2. Stream 消费者组 Pending 总数（Worker 尚未建组时报 NOGROUP，视为 0 条而不算故障）
            if hasattr(redis_client, "xpending"):
                for stream_label, stream_key, group_name in STREAM_PENDING_TARGETS:
                    pending_total = 0
                    try:
                        summary: Any = await redis_client.xpending(stream_key, group_name)
                        if isinstance(summary, Mapping):
                            pending_total = int(summary.get("pending", 0) or 0)
                        elif isinstance(summary, (list, tuple)) and len(summary) > 0:
                            pending_total = int(summary[0] or 0)
                    except ResponseError as exc:
                        err_text = str(exc).lower()
                        if "nogroup" not in err_text and "no such key" not in err_text:
                            raise
                    FLUXGATE_STREAM_PENDING_ENTRIES.labels(
                        stream=stream_label,
                        group=group_name,
                    ).set(max(0, pending_total))

            # 3. 跨进程 Reconciler 对账指标桥接（metrics:reconciler Hash）
            if hasattr(redis_client, "hgetall"):
                raw_hash: Any = await redis_client.hgetall(RECONCILER_METRICS_HASH_KEY)
                normalized = (
                    {_to_str(k): _to_str(v) for k, v in raw_hash.items()}
                    if isinstance(raw_hash, Mapping)
                    else {}
                )
                FLUXGATE_RECONCILER_RECLAIMED_TOTAL.set(
                    _safe_nonneg_float(normalized.get("reclaimed_total"))
                )
                FLUXGATE_RECONCILER_DRIFT_DETECTED_TOTAL.set(
                    _safe_nonneg_float(normalized.get("drift_detected_total"))
                )
                FLUXGATE_RECONCILER_DRIFT_REPAIRED_TOTAL.set(
                    _safe_nonneg_float(normalized.get("drift_repaired_total"))
                )
                FLUXGATE_RECONCILER_LAST_MAX_DRIFT_MICROS.set(
                    _safe_nonneg_float(normalized.get("last_max_abs_drift_micros"))
                )
                last_run_ms = _safe_nonneg_float(normalized.get("last_run_timestamp_ms"))
                FLUXGATE_RECONCILER_LAST_RUN_TIMESTAMP_SECONDS.set(last_run_ms / 1000.0)

            # 4. 扫描 cb:channel:* 同步各渠道实时熔断状态（过期消失的 Key 归零为 closed）
            if hasattr(redis_client, "scan_iter") and hasattr(redis_client, "hget"):
                seen_cids: set[str] = set()
                cb_keys = [
                    _to_str(k)
                    async for k in redis_client.scan_iter(
                        match=f"{CB_CHANNEL_SCAN_PREFIX}*",
                        count=200,
                    )
                ]
                for key in cb_keys:
                    cid = key.removeprefix(CB_CHANNEL_SCAN_PREFIX)
                    if not cid or not cid.isascii() or not cid.isdigit():
                        continue
                    raw_state = await redis_client.hget(key, "state")
                    state_str = _to_str(raw_state) if raw_state is not None else "closed"
                    if state_str not in CB_STATE_VALUES:
                        state_str = "closed"
                    seen_cids.add(cid)
                    record_cb_state(cid, state_str)

                with _TRACKED_CB_LOCK:
                    stale_cids = list(_TRACKED_CB_CHANNELS - seen_cids)
                for stale_cid in stale_cids:
                    FLUXGATE_CIRCUIT_BREAKER_STATE.labels(channel_id=stale_cid).set(0)

            FLUXGATE_REDIS_SCRAPE_UP.set(1)
            return True
    except (RedisError, OSError, TimeoutError) as exc:
        FLUXGATE_REDIS_SCRAPE_UP.set(0)
        _warn_scrape_throttled(
            "event=metrics_redis_scrape_failed error=%s (serving in-process metrics with "
            "fluxgate_redis_scrape_up=0)",
            type(exc).__name__,
            exc=exc,
        )
        return False
    except Exception as exc:
        FLUXGATE_REDIS_SCRAPE_UP.set(0)
        _warn_scrape_throttled(
            "event=metrics_redis_scrape_unexpected_error error=%s",
            type(exc).__name__,
            exc=exc,
        )
        return False


def render_prometheus_metrics(registry: CollectorRegistry = REGISTRY) -> tuple[bytes, str]:
    """序列化 Prometheus 文本暴露负载与 Content-Type。"""
    return generate_latest(registry), CONTENT_TYPE_LATEST
