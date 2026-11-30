"""基于 Redis + Lua 的分布式三态熔断器（对应 DEV_SPEC 第 6.4、6.11.2、7.2 章）。

状态机与并发安全：
- ``CLOSED``：正常放行；窗口 ``cb_window_seconds`` 内可重试失败次数达到 ``cb_failure_threshold``
  时递增 ``epoch`` 并切换为 ``OPEN``（冷却 ``cb_open_cooldown_seconds``）。跨 ``epoch`` 的滞后慢请求
  失败会被 ``cb_record.lua`` 识别并丢弃，绝不误伤已恢复渠道。
- ``OPEN``：冷却期内拒绝请求并返回剩余 ``retry_after_ms``；冷却期满瞬间由 ``cb_acquire.lua``
  原子切换至 ``HALF_OPEN`` 并仅授予 **1 个**请求探测租约（``probe_lease_ms`` 防探测进程强杀卡死）。
- ``HALF_OPEN``：探测在途期间并发请求全部快速跳过；探测成功递增 ``epoch``、清空失败窗口并恢复
  ``CLOSED``；探测失败递增 ``epoch`` 并重回 ``OPEN``；若探测遇客户端 4xx / 断连 / 连接池满等
  非渠道故障，调用 ``abort_probe`` 立即释放探测名额供下一请求接力探测。
- **Redis 故障降级（Fail-Open）**：熔断器属于可用性治理组件，当 Redis 超时/断连时自动进入进程内
  ``1.0s`` 短退避 + 半开单协程探测门闩，期间视为 ``"closed"`` 放行并限频 ``WARNING``，绝不因
  熔断器 Redis 故障导致健康上游 5xx。
"""

import asyncio
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final, Literal

from redis.exceptions import RedisError

from fluxgate.config import Settings, get_settings
from fluxgate.core.observability.metrics import (
    record_cb_rejected,
    record_cb_state,
    record_cb_transition,
)
from fluxgate.storage.redis.lua_registry import LuaScriptRegistry, get_lua_registry

logger = logging.getLogger(__name__)

CB_ACQUIRE_SCRIPT: Final = "cb_acquire.lua"
CB_RECORD_SCRIPT: Final = "cb_record.lua"

CB_CHANNEL_KEY_PREFIX: Final = "cb:channel:"
CB_FAILURES_KEY_PREFIX: Final = "cb:failures:"

MIN_CB_STATE_TTL_MS: Final = 300_000
PROBE_LEASE_EXTRA_MS: Final = 5_000
FAILURES_EXTRA_TTL_MS: Final = 60_000

REDIS_RETRY_BACKOFF_SECONDS: Final = 1.0
_CB_OP_TIMEOUT_S: Final = 2.0
_WARN_INTERVAL_S: Final = 30.0
_REDIS_FAILURES: Final = (RedisError, OSError, TimeoutError)
_VALID_STATES: Final[frozenset[str]] = frozenset({"closed", "open", "half_open"})

CircuitState = Literal["closed", "open", "half_open"]
AcquireMode = Literal["closed", "half_open", "open"]
RecordEvent = Literal["success", "failure", "abort_probe"]

_last_warn_at: dict[str, float] = {}


def _warn_throttled(
    key: str,
    message: str,
    *args: object,
    exc: BaseException | None = None,
    now: float | None = None,
) -> None:
    current = time.monotonic() if now is None else now
    last = _last_warn_at.get(key)
    if last is not None and current - last < _WARN_INTERVAL_S:
        return
    _last_warn_at[key] = current
    logger.warning(message, *args, exc_info=exc)


def cb_channel_key(channel_id: int) -> str:
    """单渠道熔断状态 Hash Key：``cb:channel:{channel_id}``。"""
    return f"{CB_CHANNEL_KEY_PREFIX}{channel_id}"


def cb_failures_key(channel_id: int) -> str:
    """单渠道滑动窗口失败事件 ZSET Key：``cb:failures:{channel_id}``。"""
    return f"{CB_FAILURES_KEY_PREFIX}{channel_id}"


def compute_probe_lease_ms(channel_timeout_ms: int, open_cooldown_ms: int) -> int:
    """计算 HALF_OPEN 探测租约毫秒数：``max(channel_timeout_ms + 5000, open_cooldown_ms)``。"""
    return max(int(channel_timeout_ms) + PROBE_LEASE_EXTRA_MS, int(open_cooldown_ms))


def compute_state_ttl_ms(window_ms: int, open_cooldown_ms: int) -> int:
    """计算状态兜底 TTL：``max(window_ms * 2, open_cooldown_ms * 10, 300_000)``。"""
    return max(int(window_ms) * 2, int(open_cooldown_ms) * 10, MIN_CB_STATE_TTL_MS)


@dataclass(slots=True, frozen=True)
class AcquireTicket:
    """一次 ``CircuitBreaker.acquire`` 准入判定返回句柄。"""

    allowed: bool
    channel_id: int
    attempt_id: str
    mode: AcquireMode
    epoch: int
    retry_after_ms: int
    degraded_noop: bool = False


class CircuitBreaker:
    """分布式三态熔断器进程级单例（挂载于 ``app.state.circuit_breaker``）。"""

    def __init__(
        self,
        redis: Any | None,
        settings: Settings | None = None,
        *,
        timer: Callable[[], float] = time.monotonic,
        redis_retry_backoff_seconds: float = REDIS_RETRY_BACKOFF_SECONDS,
    ) -> None:
        self._settings = settings if settings is not None else get_settings()
        self._timer = timer
        self._backoff = redis_retry_backoff_seconds
        if redis is not None and hasattr(redis, "evalsha"):
            self._redis: Any | None = redis
            self._registry: LuaScriptRegistry | None = get_lua_registry(redis)
        else:
            self._redis = None
            self._registry = None
        self._degraded = False
        self._redis_down_until = 0.0
        self._probing = False
        self._last_backend_exc: BaseException | None = None
        self._known_states: dict[int, CircuitState] = {}
        self._pending: set[asyncio.Future[Any]] = set()

    @property
    def registry(self) -> LuaScriptRegistry | None:
        return self._registry

    @property
    def settings(self) -> Settings:
        return self._settings

    @property
    def is_degraded(self) -> bool:
        return self._degraded

    def _track(self, task: "asyncio.Future[Any]") -> "asyncio.Future[Any]":
        self._pending.add(task)
        task.add_done_callback(self._on_task_done)
        return task

    def _on_task_done(self, task: "asyncio.Future[Any]") -> None:
        self._pending.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None and not isinstance(exc, (*_REDIS_FAILURES, TypeError, ValueError)):
                logger.error("CircuitBreaker background task failed", exc_info=exc)

    async def aclose(self, timeout: float = 5.0) -> None:
        """停机前排空所有在途的熔断状态记录与探测释放任务。"""
        pending = [t for t in self._pending if not t.done()]
        if pending:
            await asyncio.wait(pending, timeout=timeout)

    def _mark_degraded(self, exc: BaseException) -> None:
        self._degraded = True
        self._redis_down_until = self._timer() + self._backoff
        self._probing = False
        self._last_backend_exc = exc

    def _mark_healthy(self) -> None:
        self._degraded = False
        self._redis_down_until = 0.0
        self._probing = False
        self._last_backend_exc = None

    def _fail_open_ticket(
        self,
        channel_id: int,
        attempt_id: str,
        exc: BaseException,
    ) -> AcquireTicket:
        _warn_throttled(
            "cb_acquire_fail_open",
            "Circuit breaker Redis backend unavailable (%s); failing open as closed",
            type(exc).__name__,
            exc=exc,
            now=self._timer(),
        )
        return AcquireTicket(
            allowed=True,
            channel_id=channel_id,
            attempt_id=attempt_id,
            mode="closed",
            epoch=0,
            retry_after_ms=0,
            degraded_noop=True,
        )

    def _timing_args(self, channel_timeout_ms: int) -> tuple[int, int, int, int]:
        window_ms = self._settings.cb_window_seconds * 1000
        open_cooldown_ms = self._settings.cb_open_cooldown_seconds * 1000
        probe_lease_ms = compute_probe_lease_ms(channel_timeout_ms, open_cooldown_ms)
        state_ttl_ms = max(
            compute_state_ttl_ms(window_ms, open_cooldown_ms),
            probe_lease_ms * 2,
        )
        return window_ms, open_cooldown_ms, probe_lease_ms, state_ttl_ms

    async def _call_acquire(
        self,
        registry: LuaScriptRegistry,
        channel_id: int,
        attempt_id: str,
        channel_timeout_ms: int,
    ) -> tuple[int, str, int, int]:
        _, open_cooldown_ms, probe_lease_ms, state_ttl_ms = self._timing_args(channel_timeout_ms)
        async with asyncio.timeout(_CB_OP_TIMEOUT_S):
            raw: Any = await registry.run(
                CB_ACQUIRE_SCRIPT,
                keys=[cb_channel_key(channel_id), cb_failures_key(channel_id)],
                args=[attempt_id, open_cooldown_ms, probe_lease_ms, state_ttl_ms],
            )
        allowed_code, mode_or_state, epoch, retry_after_ms = raw
        state_str = (
            mode_or_state.decode("utf-8", errors="replace")
            if isinstance(mode_or_state, bytes)
            else str(mode_or_state)
        )
        return int(allowed_code), state_str, int(epoch), int(retry_after_ms)

    def _on_cancelled_acquire_done(
        self,
        channel_id: int,
        attempt_id: str,
        is_probe: bool,
        task: "asyncio.Future[tuple[int, str, int, int]]",
    ) -> None:
        """准入协程在途被取消后：若底层脚本实际抢到了 HALF_OPEN 探测名额，立即后台释放。"""
        if task.cancelled():
            if is_probe:
                self._probing = False
            return
        exc = task.exception()
        if exc is not None:
            if isinstance(exc, (*_REDIS_FAILURES, TypeError, ValueError)):
                self._mark_degraded(exc)
            elif is_probe:
                self._probing = False
            return

        allowed_code, state_str, epoch, _ = task.result()
        if allowed_code in (0, 1, 2) and state_str in _VALID_STATES:
            self._mark_healthy()
        else:
            self._mark_degraded(
                ValueError(f"Unexpected cb_acquire result: {(allowed_code, state_str)!r}")
            )
            return

        if allowed_code == 2 and state_str == "half_open":
            orphan_ticket = AcquireTicket(
                allowed=True,
                channel_id=channel_id,
                attempt_id=attempt_id,
                mode="half_open",
                epoch=epoch,
                retry_after_ms=0,
            )
            self._track(asyncio.ensure_future(self.abort_probe(orphan_ticket)))

    async def acquire(
        self,
        channel_id: int,
        *,
        channel_timeout_ms: int = 5000,
        attempt_id: str | None = None,
    ) -> AcquireTicket:
        """请求前熔断准入判定；Redis 异常时走 1.0s 短退避 fail-open 放行。"""
        aid = attempt_id if attempt_id else uuid.uuid4().hex
        registry = self._registry
        if registry is None:
            return AcquireTicket(
                allowed=True,
                channel_id=channel_id,
                attempt_id=aid,
                mode="closed",
                epoch=0,
                retry_after_ms=0,
                degraded_noop=True,
            )

        is_probe = False
        if self._degraded:
            if self._probing or self._timer() < self._redis_down_until:
                cached_exc = self._last_backend_exc or TimeoutError("Redis circuit breaker backoff")
                return self._fail_open_ticket(channel_id, aid, cached_exc)
            self._probing = True
            is_probe = True

        task: asyncio.Future[tuple[int, str, int, int]] = asyncio.ensure_future(
            self._call_acquire(registry, channel_id, aid, channel_timeout_ms)
        )
        try:
            allowed_code, state_str, epoch, retry_after_ms = await asyncio.shield(task)
        except asyncio.CancelledError:
            self._track(task)
            task.add_done_callback(
                lambda done: self._on_cancelled_acquire_done(channel_id, aid, is_probe, done)
            )
            raise
        except (*_REDIS_FAILURES, TypeError, ValueError) as exc:
            self._mark_degraded(exc)
            return self._fail_open_ticket(channel_id, aid, exc)
        except BaseException:
            if is_probe:
                self._probing = False
            raise

        if allowed_code not in (0, 1, 2) or state_str not in _VALID_STATES:
            bad_exc = ValueError(f"Unexpected cb_acquire result: {(allowed_code, state_str)!r}")
            self._mark_degraded(bad_exc)
            return self._fail_open_ticket(channel_id, aid, bad_exc)

        self._mark_healthy()
        record_cb_state(channel_id, state_str)

        if allowed_code == 0:
            reject_state: AcquireMode = "open" if state_str == "open" else "half_open"
            self._known_states[channel_id] = reject_state
            record_cb_rejected(channel_id, reject_state)
            return AcquireTicket(
                allowed=False,
                channel_id=channel_id,
                attempt_id=aid,
                mode=reject_state,
                epoch=epoch,
                retry_after_ms=max(1, retry_after_ms),
            )

        if allowed_code == 2:
            if self._known_states.get(channel_id) != "half_open":
                record_cb_transition(channel_id, "half_open")
            self._known_states[channel_id] = "half_open"
            return AcquireTicket(
                allowed=True,
                channel_id=channel_id,
                attempt_id=aid,
                mode="half_open",
                epoch=epoch,
                retry_after_ms=0,
            )

        self._known_states[channel_id] = "closed"
        return AcquireTicket(
            allowed=True,
            channel_id=channel_id,
            attempt_id=aid,
            mode="closed",
            epoch=epoch,
            retry_after_ms=0,
        )

    async def _call_record(
        self,
        registry: LuaScriptRegistry,
        ticket: AcquireTicket,
        event: RecordEvent,
    ) -> tuple[str, bool]:
        window_ms = self._settings.cb_window_seconds * 1000
        open_cooldown_ms = self._settings.cb_open_cooldown_seconds * 1000
        state_ttl_ms = compute_state_ttl_ms(window_ms, open_cooldown_ms)
        async with asyncio.timeout(_CB_OP_TIMEOUT_S):
            raw: Any = await registry.run(
                CB_RECORD_SCRIPT,
                keys=[cb_channel_key(ticket.channel_id), cb_failures_key(ticket.channel_id)],
                args=[
                    ticket.attempt_id,
                    ticket.mode,
                    ticket.epoch,
                    event,
                    window_ms,
                    self._settings.cb_failure_threshold,
                    open_cooldown_ms,
                    state_ttl_ms,
                ],
            )
        raw_state, raw_transitioned = raw
        new_state = (
            raw_state.decode("utf-8", errors="replace")
            if isinstance(raw_state, bytes)
            else str(raw_state)
        )
        return new_state, int(raw_transitioned) == 1

    def _apply_record_outcome(
        self,
        channel_id: int,
        new_state: str,
        transitioned: bool,
    ) -> CircuitState | None:
        if new_state not in _VALID_STATES:
            self._mark_degraded(ValueError(f"Unexpected cb_record state: {new_state!r}"))
            return None
        self._mark_healthy()
        typed_state: CircuitState = (
            "open"
            if new_state == "open"
            else ("half_open" if new_state == "half_open" else "closed")
        )
        self._known_states[channel_id] = typed_state
        record_cb_state(channel_id, typed_state)
        if transitioned:
            record_cb_transition(channel_id, typed_state)
        return typed_state

    def _on_cancelled_record_done(
        self,
        channel_id: int,
        is_probe: bool,
        task: "asyncio.Future[tuple[str, bool]]",
    ) -> None:
        """记录协程在途被取消后：同步底层执行结果以刷新降级退避或恢复健康及指标状态。"""
        if task.cancelled():
            if is_probe:
                self._probing = False
            return
        exc = task.exception()
        if exc is not None:
            if isinstance(exc, (*_REDIS_FAILURES, TypeError, ValueError)):
                self._mark_degraded(exc)
            elif is_probe:
                self._probing = False
            return

        new_state, transitioned = task.result()
        self._apply_record_outcome(channel_id, new_state, transitioned)

    async def _record(self, ticket: AcquireTicket, event: RecordEvent) -> tuple[CircuitState, bool]:
        if not ticket.allowed or ticket.degraded_noop:
            return "closed", False
        if event == "abort_probe" and ticket.mode != "half_open":
            return "closed", False

        registry = self._registry
        if registry is None:
            return "closed", False

        is_probe = False
        if self._degraded:
            if self._probing or self._timer() < self._redis_down_until:
                cached_exc = self._last_backend_exc or TimeoutError("Redis circuit breaker backoff")
                _warn_throttled(
                    "cb_record_fail_open",
                    "Circuit breaker Redis backend unavailable during %s (%s); skipping record",
                    event,
                    type(cached_exc).__name__,
                    exc=cached_exc,
                    now=self._timer(),
                )
                return "closed", False
            self._probing = True
            is_probe = True

        task = self._track(asyncio.ensure_future(self._call_record(registry, ticket, event)))
        try:
            new_state, transitioned = await asyncio.shield(task)
        except asyncio.CancelledError:
            task.add_done_callback(
                lambda done: self._on_cancelled_record_done(ticket.channel_id, is_probe, done)
            )
            raise
        except (*_REDIS_FAILURES, TypeError, ValueError) as exc:
            self._mark_degraded(exc)
            _warn_throttled(
                "cb_record_fail_open",
                "Circuit breaker Redis backend unavailable during %s (%s); skipping record",
                event,
                type(exc).__name__,
                exc=exc,
                now=self._timer(),
            )
            return "closed", False
        except BaseException:
            if is_probe:
                self._probing = False
            raise

        typed_state = self._apply_record_outcome(ticket.channel_id, new_state, transitioned)
        if typed_state is None:
            return "closed", False
        return typed_state, transitioned

    async def record_success(self, ticket: AcquireTicket) -> tuple[CircuitState, bool]:
        """记录首包成功（或非流式响应成功）：HALF_OPEN 探测成功时恢复为 CLOSED。"""
        return await self._record(ticket, "success")

    async def record_failure(self, ticket: AcquireTicket) -> tuple[CircuitState, bool]:
        """记录可重试上游故障：达阈值触发 OPEN，或 HALF_OPEN 探测失败重回 OPEN。"""
        return await self._record(ticket, "failure")

    async def abort_probe(self, ticket: AcquireTicket) -> tuple[CircuitState, bool]:
        """非渠道故障（如客户端 4xx、断连、连接池耗尽）时释放 HALF_OPEN 探测槽而不计失败。"""
        return await self._record(ticket, "abort_probe")


__all__ = [
    "AcquireMode",
    "AcquireTicket",
    "CB_ACQUIRE_SCRIPT",
    "CB_CHANNEL_KEY_PREFIX",
    "CB_FAILURES_KEY_PREFIX",
    "CB_RECORD_SCRIPT",
    "CircuitBreaker",
    "CircuitState",
    "MIN_CB_STATE_TTL_MS",
    "PROBE_LEASE_EXTRA_MS",
    "REDIS_RETRY_BACKOFF_SECONDS",
    "RecordEvent",
    "cb_channel_key",
    "cb_failures_key",
    "compute_probe_lease_ms",
    "compute_state_ttl_ms",
]
