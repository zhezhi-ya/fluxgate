"""首包前跨渠道故障转移执行计划与错误分类会话（对应 DEV_SPEC 第 6.4、6.11.1 章）。

核心保证：
1. **密钥预检容错（``prepare_failover_plan``）**：
   - 若 ``FERNET_KEY`` 缺失或格式非法（``CryptoConfigurationError``），立即 fail-fast 抛出 503；
   - 若多候选渠道中个别渠道密文损坏或适配器不支持，剔除损坏渠道并输出**脱敏** ``WARNING``
     （仅含 ``channel_id``，永不含密文或明文），继续路由其余健康渠道；
   - 若全部候选渠道均无法解密/适配，则在 ``prefreeze`` 之前抛出 503 ``ServiceUnavailableError``。
2. **首包前故障分类（``classify_failure_disposition``）**：
   - 可重试且计入熔断失败：上游 ``429``、``5xx``、``401/403/407``（映射 502）、首包/连接/写超时
     （504）、连接失败/SSRF 拦截（502）、首事件前 SSE 协议错误/空流/首事件错误对象（502）、
     非流式响应超限或非法 JSON（502）。
   - 不可重试且不计单渠道熔断失败：上游其他 ``4xx``（如 ``400/404/413/422``）、``httpx.PoolTimeout``
     （``503 upstream_unavailable``）；若占用了 ``HALF_OPEN`` 探测槽则立即 ``abort_probe``。
3. **内存及时释放**：仅保留单份白名单 ``payload``，按当前尝试候选按需构造 ``UpstreamRequest``；
   一旦收到首包或结束重试循环，``release_resources()`` 立即清空 ``payload`` 与全部候选密钥引用。
"""

import logging
import math
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Any, Final

from fluxgate.config import Settings
from fluxgate.core.crypto import CryptoConfigurationError, CryptoDecryptionError, decrypt_secret
from fluxgate.core.observability.metrics import record_router_failover
from fluxgate.core.proxy.adapters import get_adapter
from fluxgate.core.proxy.adapters.base import ProviderAdapter, UpstreamRequest
from fluxgate.core.router.channel_selector import Candidate, RandomSource
from fluxgate.core.router.circuit_breaker import AcquireTicket, CircuitBreaker
from fluxgate.core.router.load_balancer import iter_weighted_priority
from fluxgate.errors import ServiceUnavailableError

logger = logging.getLogger(__name__)

_KNOWN_FAILOVER_REASONS: Final[dict[str, str]] = {
    "upstream_429": "upstream_429",
    "upstream_status_5xx": "upstream_5xx",
    "upstream_auth_rejected": "upstream_auth_rejected",
    "timeout": "timeout",
    "first_byte_timeout": "timeout",
    "blocked_address": "blocked_address",
    "connect_error": "connect_error",
    "unexpected_content_type": "unexpected_content_type",
    "protocol_error": "protocol_error",
    "empty_stream": "empty_stream",
    "response_too_large": "response_too_large",
    "invalid_json": "invalid_json",
}


def normalize_failover_reason(reason: str) -> str:
    """将内部短错误码规整为严格闭合的低基数 Prometheus ``reason`` 标签值。"""
    mapped = _KNOWN_FAILOVER_REASONS.get(reason)
    if mapped is not None:
        return mapped
    if reason.startswith("transport_error"):
        return "transport_error"
    if reason.startswith("upstream_status_"):
        return "upstream_5xx"
    return "upstream_error"


@dataclass(slots=True, frozen=True)
class FailureDisposition:
    """首包前失败的故障转移与熔断处置决策。"""

    retryable: bool
    record_cb_failure: bool
    abort_half_open_probe: bool
    metric_reason: str


def classify_failure_disposition(
    *,
    status: int,
    code: str,
    reason: str,
) -> FailureDisposition:
    """按 DEV_SPEC 6.11.1 判定首包前失败是否可重试、是否记熔断失败及是否需释放半开探测槽。"""
    if code == "upstream_unavailable" or reason == "pool_timeout":
        return FailureDisposition(
            retryable=False,
            record_cb_failure=False,
            abort_half_open_probe=True,
            metric_reason="pool_timeout",
        )
    if code == "upstream_client_error" or (400 <= status < 500 and status != 429):
        return FailureDisposition(
            retryable=False,
            record_cb_failure=False,
            abort_half_open_probe=True,
            metric_reason="client_4xx",
        )
    return FailureDisposition(
        retryable=True,
        record_cb_failure=True,
        abort_half_open_probe=False,
        metric_reason=normalize_failover_reason(reason),
    )


class PreparedCandidate:
    """已完成适配器解析与密钥解密预检的候选渠道（流开始后立即通过 ``clear_secret`` 擦除引用）。"""

    __slots__ = (
        "_api_key",
        "adapter",
        "base_url",
        "candidate",
        "channel_id",
        "timeout_ms",
        "upstream_model",
    )

    def __init__(
        self,
        *,
        candidate: Candidate,
        adapter: ProviderAdapter,
        api_key: str,
    ) -> None:
        self.candidate = candidate
        self.adapter = adapter
        self.base_url = candidate.channel.base_url
        self.upstream_model = candidate.upstream_model
        self.channel_id = int(candidate.channel.id)
        self.timeout_ms = int(candidate.channel.timeout_ms)
        self._api_key: str | None = api_key

    def build_request(self, payload: dict[str, Any]) -> UpstreamRequest:
        if self._api_key is None:
            raise RuntimeError("PreparedCandidate secret has already been released")
        return self.adapter.build_request(
            base_url=self.base_url,
            api_key=self._api_key,
            upstream_model=self.upstream_model,
            payload=payload,
        )

    def clear_secret(self) -> None:
        self._api_key = None


class FailoverPlan:
    """单次请求的首包前多候选故障转移计划（持有待发 ``payload`` 并在响应确定后立即释放）。"""

    def __init__(
        self,
        *,
        candidates: list[PreparedCandidate],
        payload: dict[str, Any],
        max_retries: int,
        failover_timeout_s: float,
        rng: RandomSource | None = None,
    ) -> None:
        if not candidates:
            raise ValueError("FailoverPlan requires at least one prepared candidate")
        self._candidates: list[PreparedCandidate] = list(candidates)
        self._payload: dict[str, Any] | None = payload
        self.max_retries = max(0, int(max_retries))
        self.failover_timeout_s = max(0.001, float(failover_timeout_s))
        self.rng = rng

    @property
    def initial_channel_id(self) -> int:
        return self._candidates[0].channel_id

    @property
    def max_timeout_ms(self) -> int:
        return max((c.timeout_ms for c in self._candidates), default=5000)

    @property
    def is_released(self) -> bool:
        return self._payload is None and len(self._candidates) == 0

    def iter_candidates(self) -> tuple[dict[int, PreparedCandidate], Iterator[Candidate]]:
        by_id = {item.channel_id: item for item in self._candidates}
        raw_candidates = [item.candidate for item in self._candidates]
        return by_id, iter_weighted_priority(raw_candidates, rng=self.rng)

    def build_upstream_request(self, prepared: PreparedCandidate) -> UpstreamRequest:
        if self._payload is None:
            raise RuntimeError("FailoverPlan payload has already been released")
        return prepared.build_request(self._payload)

    def release_resources(self) -> None:
        """立即释放原始 payload 与全部候选渠道的解密密钥引用（防长连接 SSE 驻留内存）。"""
        self._payload = None
        for item in self._candidates:
            item.clear_secret()
        self._candidates.clear()


def prepare_failover_plan(
    candidates: Sequence[Candidate],
    *,
    payload: dict[str, Any],
    settings: Settings,
    rng: RandomSource | None = None,
) -> FailoverPlan:
    """在 ``prefreeze`` 之前执行渠道密钥解密预检与容错过滤，构造 ``FailoverPlan``。"""
    prepared: list[PreparedCandidate] = []
    skipped_channel_ids: list[int] = []
    first_error: ServiceUnavailableError | None = None

    for cand in candidates:
        cid = int(cand.channel.id)
        try:
            adapter = get_adapter(cand.channel.provider_type)
            api_key = decrypt_secret(cand.channel.api_key_enc, settings=settings)
        except CryptoConfigurationError:
            for prev in prepared:
                prev.clear_secret()
            raise
        except (CryptoDecryptionError, ServiceUnavailableError) as exc:
            if first_error is None:
                first_error = exc
            skipped_channel_ids.append(cid)
            continue

        prepared.append(PreparedCandidate(candidate=cand, adapter=adapter, api_key=api_key))

    if not prepared:
        if first_error is not None:
            raise first_error
        raise ServiceUnavailableError("No usable upstream channel available")

    for bad_cid in skipped_channel_ids:
        logger.warning(
            "event=router_channel_skipped_unreadable channel_id=%s "
            "(secret unreadable or provider unsupported; routing remaining healthy channels)",
            bad_cid,
            extra={"event": "router_channel_skipped_unreadable", "channel_id": bad_cid},
        )

    return FailoverPlan(
        candidates=prepared,
        payload=payload,
        max_retries=settings.router_max_retries,
        failover_timeout_s=settings.router_failover_timeout_seconds,
        rng=rng,
    )


@dataclass(slots=True, frozen=True)
class AttemptSpec:
    """单次真实上游尝试的执行上下文。"""

    channel_id: int
    upstream: UpstreamRequest
    ticket: AcquireTicket
    first_byte_timeout_s: float
    fallback_count: int


class FailoverSession:
    """驱动单次请求首包前选路、熔断准入、超时预算裁剪与重试计数状态机。"""

    def __init__(
        self,
        plan: FailoverPlan,
        *,
        model: str,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        self._plan = plan
        self._model = model
        self._timer = timer
        self._by_id, self._iter = plan.iter_candidates()
        self._deadline = timer() + plan.failover_timeout_s
        self._max_attempts = 1 + plan.max_retries
        self.attempts_made = 0
        self.fallback_count = 0
        self.last_channel_id: int | None = None
        self.last_failure: Any = None
        self._pending_failover: tuple[int, str] | None = None
        self._min_retry_after_ms: int | None = None
        self.budget_exhausted = False

    @property
    def all_circuits_open(self) -> bool:
        return (
            self.attempts_made == 0
            and not self.budget_exhausted
            and self._min_retry_after_ms is not None
        )

    def retry_after_seconds(self) -> int:
        if self._min_retry_after_ms is None:
            return 1
        return max(1, math.ceil(self._min_retry_after_ms / 1000))

    async def next_attempt(self, circuit_breaker: CircuitBreaker) -> AttemptSpec | None:
        """从候选序列中按熔断准入取出下一个可执行上游尝试；无可用候选或预算耗尽返回 ``None``。"""
        if self.attempts_made >= self._max_attempts:
            return None

        for cand in self._iter:
            remaining = self._deadline - self._timer()
            if remaining <= 0:
                self.budget_exhausted = True
                return None

            prepared = self._by_id.get(int(cand.channel.id))
            if prepared is None:
                continue

            ticket = await circuit_breaker.acquire(
                prepared.channel_id,
                channel_timeout_ms=prepared.timeout_ms,
            )
            if not ticket.allowed:
                retry_ms = max(1, int(ticket.retry_after_ms))
                if self._min_retry_after_ms is None or retry_ms < self._min_retry_after_ms:
                    self._min_retry_after_ms = retry_ms
                continue

            remaining = self._deadline - self._timer()
            if remaining <= 0:
                self.budget_exhausted = True
                if ticket.mode == "half_open":
                    await circuit_breaker.abort_probe(ticket)
                return None

            if self._pending_failover is not None:
                from_cid, metric_reason = self._pending_failover
                self._pending_failover = None
                self.fallback_count += 1
                record_router_failover(
                    model=self._model,
                    from_channel_id=from_cid,
                    reason=metric_reason,
                )

            self.attempts_made += 1
            self.last_channel_id = prepared.channel_id
            attempt_timeout_s = min(prepared.timeout_ms / 1000.0, remaining)
            upstream = self._plan.build_upstream_request(prepared)
            return AttemptSpec(
                channel_id=prepared.channel_id,
                upstream=upstream,
                ticket=ticket,
                first_byte_timeout_s=attempt_timeout_s,
                fallback_count=self.fallback_count,
            )

        return None

    async def on_success(self, circuit_breaker: CircuitBreaker, ticket: AcquireTicket) -> None:
        """首包成功（或非流式响应成功）：记录熔断成功并立即释放请求体与候选密钥。"""
        self._plan.release_resources()
        await circuit_breaker.record_success(ticket)

    async def on_failure(
        self,
        circuit_breaker: CircuitBreaker,
        ticket: AcquireTicket,
        *,
        status: int,
        code: str,
        reason: str,
        failure_obj: Any,
    ) -> bool:
        """处理单次首包前失败；返回 ``True`` 表示可继续尝试下一候选，``False`` 表示终止重试。"""
        self.last_failure = failure_obj
        disp = classify_failure_disposition(status=status, code=code, reason=reason)
        if disp.record_cb_failure:
            await circuit_breaker.record_failure(ticket)
        elif disp.abort_half_open_probe and ticket.mode == "half_open":
            await circuit_breaker.abort_probe(ticket)

        if not disp.retryable:
            self._plan.release_resources()
            return False

        if self.attempts_made >= self._max_attempts or self._timer() >= self._deadline:
            if self._timer() >= self._deadline:
                self.budget_exhausted = True
            self._plan.release_resources()
            return False

        self._pending_failover = (ticket.channel_id, disp.metric_reason)
        return True

    def release(self) -> None:
        self._plan.release_resources()


__all__ = [
    "AttemptSpec",
    "FailoverPlan",
    "FailoverSession",
    "FailureDisposition",
    "PreparedCandidate",
    "classify_failure_disposition",
    "normalize_failover_reason",
    "prepare_failover_plan",
]
