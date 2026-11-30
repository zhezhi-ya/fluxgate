"""多维原子限流器（DEV_SPEC 6.2、6.9.2）：``Limiter.acquire`` → ``Lease``（续租/幂等释放/回补）。

职责划分：
* RPM 滑动窗口、TPM 令牌桶、并发租约在 ``rate_limit.lua`` 内一次原子完成（全有或全无）；
  本模块负责脚本调用（``get_lua_registry(redis).run(...)``）、错误映射与 Redis 故障策略。
* ``Lease`` 封装并发槽与预扣 TPM：``renew_loop()`` 周期续租，``release(refund_tokens)``
  在 ``asyncio.shield`` 保护下幂等释放并发租约并回补多余预估 Token。
* Redis 故障策略：acquire 阶段遵循 ``rate_limit_fail_open``（``true`` 放行返回空租约并限频告警；
  ``false`` 抛 503）；acquire 之后的 ``renew_loop`` / ``release`` 故障仅限频告警，不影响响应流。
"""

import asyncio
import logging
import math
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Final

from redis.exceptions import RedisError

from fluxgate.config import Settings, get_settings
from fluxgate.core.auth.key_authenticator import AuthContext
from fluxgate.core.billing.tokenizer import estimate_text_tokens
from fluxgate.core.observability.metrics import record_ratelimit_rejected
from fluxgate.errors import RateLimitExceededError as BaseRateLimitExceededError
from fluxgate.errors import ServiceUnavailableError
from fluxgate.storage.redis.lua_registry import (
    LuaScriptRegistry,
    RedisScriptClient,
    get_lua_registry,
)

if TYPE_CHECKING:
    from fluxgate.core.proxy.stream_proxy import StreamResult

logger = logging.getLogger(__name__)

RATE_LIMIT_SCRIPT: Final = "rate_limit"
RATE_LIMIT_RELEASE_SCRIPT: Final = "rate_limit_release"
RATE_LIMIT_RENEW_SCRIPT: Final = "rate_limit_renew"

# RPM 滑动窗口固定 60 秒（毫秒）
RPM_WINDOW_MS: Final = 60_000

CODE_OK: Final = 0
CODE_RPM: Final = 1
CODE_TPM: Final = 2
CODE_CONCURRENCY: Final = 3
CODE_TOO_LARGE: Final = 4
_KNOWN_REJECT_CODES: Final = frozenset({CODE_RPM, CODE_TPM, CODE_CONCURRENCY, CODE_TOO_LARGE})

# acquire 之后的 renew / release 单次超时，避免 Redis 半开连接无限期拖住停机排空
_POST_ACQUIRE_TIMEOUT_S: Final = 5.0
REDIS_RETRY_BACKOFF_SECONDS: Final = 1.0
_WARN_INTERVAL_S: Final = 30.0
_last_warn_at: dict[str, float] = {}

# 视为限流后端不可用的异常集合（编程异常如 KeyError 不在此列，严禁被 fail-open 静默吞没）
_REDIS_FAILURES: Final = (RedisError, OSError, TimeoutError)


def _warn_throttled(
    key: str,
    message: str,
    *args: object,
    exc: BaseException | None = None,
    now: float | None = None,
) -> None:
    """按 ``key`` 限频输出 WARNING，防止 Redis 故障期间高频刷屏。"""
    current = time.monotonic() if now is None else now
    last = _last_warn_at.get(key)
    if last is not None and current - last < _WARN_INTERVAL_S:
        return
    _last_warn_at[key] = current
    logger.warning(message, *args, exc_info=exc)


class RateLimitExceededError(BaseRateLimitExceededError):
    """限流拒绝异常（继承 ``fluxgate.errors.RateLimitExceededError``，HTTP 429）。

    - ``code in {1, 2, 3}``：``type="rate_limit_error"``，``code="rate_limit_exceeded"``，
      ``param="requests"|"tokens"|"concurrency"``，响应头带整数秒 ``Retry-After >= 1``；
    - ``code == 4``：``type="rate_limit_error"``，``code="request_too_large"``，``param="tokens"``，
      **不带** ``Retry-After``。
    """

    def __init__(
        self, reject_code: int, retry_after_ms: int, *, limit: int, est_tokens: int
    ) -> None:
        self.reject_code = reject_code
        self.retry_after_ms = retry_after_ms
        headers: dict[str, str] | None = None
        if reject_code == CODE_TOO_LARGE:
            code = "request_too_large"
            param = "tokens"
            message = (
                f"Request is too large: estimated {est_tokens} tokens exceeds the per-minute "
                f"token limit ({limit}) and can never succeed. Reduce the prompt or max_tokens."
            )
        else:
            code = "rate_limit_exceeded"
            retry_after_s = max(1, math.ceil(retry_after_ms / 1000))
            headers = {"Retry-After": str(retry_after_s)}
            if reject_code == CODE_RPM:
                param = "requests"
                message = (
                    f"Rate limit reached: more than {limit} requests per minute. "
                    f"Please retry after {retry_after_s}s."
                )
            elif reject_code == CODE_TPM:
                param = "tokens"
                message = (
                    f"Rate limit reached: token limit of {limit} per minute exceeded. "
                    f"Please retry after {retry_after_s}s."
                )
            else:
                param = "concurrency"
                message = (
                    f"Rate limit reached: concurrent request limit ({limit}) exceeded. "
                    f"Please retry after {retry_after_s}s."
                )
        super().__init__(message, code=code, param=param, headers=headers)


class Lease:
    """一次 ``Limiter.acquire`` 成功后持有的限流租约句柄。

    状态机与并发/取消安全：
    - 内部状态拆分为正交的 ``_stopped``（控制 ``renew_loop`` 退出）与 ``_release_claimed``
      （控制 Redis 并发槽释放与 TPM 回补执行权）；
    - ``handoff_to_settlement()`` 将释放权移交给下游原子结算脚本（如 ``quota_settle.lua``）：
      首次调用置 ``_release_claimed = True`` 返回 ``True``，**不置** ``_stopped = True``，
      使流式续租照常运行；此后 ``release()`` 仅置 ``_stopped = True`` 停止续租，不再执行释放脚本；
    - 未移交时 ``release()`` 同步置位 ``_stopped`` 与 ``_release_claimed``，在独立任务 +
      ``asyncio.shield`` 保护下仅执行一次释放与回补；
    - ``renew_loop`` 在 ``_stopped`` 置位或成员在 Redis 中消失后停止，``rate_limit_renew.lua``
      使用 ``ZADD XX`` 保证永不复活已释放/已清理成员。
    """

    def __init__(
        self,
        limiter: "Limiter | None",
        *,
        member: str,
        conc_key: str,
        tpm_key: str,
        capacity: int,
        est_tokens: int,
        lease_ttl_ms: int,
        renew_interval_s: float,
    ) -> None:
        self._limiter = limiter
        self.member = member
        self._conc_key = conc_key
        self._tpm_key = tpm_key
        self._capacity = capacity
        self.est_tokens = est_tokens
        self._lease_ttl_ms = lease_ttl_ms
        self._renew_interval_s = renew_interval_s
        self._stopped = False
        self._release_claimed = False
        self.refunded_tokens = 0

    @classmethod
    def noop(cls, est_tokens: int = 0) -> "Lease":
        """构造空租约（``rate_limit_fail_open=true`` 放行时返回）：续租与释放均为空操作。"""
        return cls(
            None,
            member="",
            conc_key="",
            tpm_key="",
            capacity=0,
            est_tokens=est_tokens,
            lease_ttl_ms=0,
            renew_interval_s=0.0,
        )

    @property
    def is_noop(self) -> bool:
        return self._limiter is None

    @property
    def released(self) -> bool:
        return self._stopped and self._release_claimed

    @property
    def stopped(self) -> bool:
        return self._stopped

    @property
    def release_claimed(self) -> bool:
        return self._release_claimed

    def handoff_to_settlement(self) -> bool:
        """声明由外部结算脚本接管 Redis 并发租约释放与 TPM 回补所有权。

        首次成功声明置 ``_release_claimed = True`` 并返回 ``True``（保留 ``_stopped = False``
        以维持 ``renew_loop`` 周期续租）；此前已释放或重复移交时返回 ``False``。
        """
        if self._release_claimed:
            return False
        self._release_claimed = True
        return True

    async def renew_loop(self) -> None:
        """周期续租并发槽直至被取消、租约已停止或成员已不存在；Redis 故障仅限频告警并继续重试。"""
        limiter = self._limiter
        if limiter is None:
            return
        while not self._stopped:
            await asyncio.sleep(self._renew_interval_s)
            if self._stopped:
                return
            try:
                async with asyncio.timeout(_POST_ACQUIRE_TIMEOUT_S):
                    renewed = await limiter.registry.run(
                        RATE_LIMIT_RENEW_SCRIPT,
                        keys=[self._conc_key],
                        args=[self.member, self._lease_ttl_ms],
                    )
            except _REDIS_FAILURES as exc:
                _warn_throttled(
                    "renew_failed",
                    "Concurrency lease renewal failed (%s); the lease may expire after its TTL",
                    type(exc).__name__,
                    exc=exc,
                )
                continue
            if int(renewed) == 0:
                logger.warning(
                    "Concurrency lease %s no longer exists in Redis; stop renewing", self.member
                )
                return

    async def release(self, refund_tokens: int = 0) -> None:
        """幂等停止续租，并在释放权未移交时释放并发租约及回补 TPM（RPM 不回补）；永不抛异常。"""
        self._stopped = True
        if self._release_claimed:
            return
        self._release_claimed = True
        limiter = self._limiter
        if limiter is None:
            return
        refund = max(0, int(refund_tokens))
        self.refunded_tokens = refund
        task = limiter.track(asyncio.ensure_future(self._do_release(limiter, refund)))
        await asyncio.shield(task)

    async def release_for_result(self, result: "StreamResult", prompt_tokens_est: int) -> None:
        """按 ``StreamResult`` 计算回补量并释放租约（若释放权已移交则仅停止续租）。"""
        if self._release_claimed:
            self._stopped = True
            return
        refund = 0
        if not self.is_noop:
            try:
                refund = await refund_for_result(result, self.est_tokens, prompt_tokens_est)
            except Exception:
                logger.exception("Failed to compute the TPM refund for lease %s", self.member)
        await self.release(refund)

    async def _do_release(self, limiter: "Limiter", refund: int) -> None:
        try:
            async with asyncio.timeout(_POST_ACQUIRE_TIMEOUT_S):
                await limiter.registry.run(
                    RATE_LIMIT_RELEASE_SCRIPT,
                    keys=[self._conc_key, self._tpm_key],
                    args=[self.member, refund, self._capacity],
                )
        except _REDIS_FAILURES as exc:
            _warn_throttled(
                "release_failed",
                "Failed to release concurrency lease %s (%s); it will expire by TTL",
                self.member,
                type(exc).__name__,
                exc=exc,
            )
        except Exception:
            logger.exception("Unexpected failure while releasing concurrency lease %s", self.member)


class Limiter:
    """多维原子限流器进程级单例（挂载于 ``app.state.limiter``）。

    内置短退避窗口（``_redis_down_until``，默认 1.0s）与半开单协程探测门闩（``_probing``）：
    - Redis 故障后退避期内并发请求零等待直走 ``_on_backend_failure``，不挤压连接池；
    - 退避到期后仅放行 1 个协程探测 Redis：探测成功清零退避恢复全流量，探测失败续期退避，
      探测未返回前其余并发协程继续走快速降级路径。
    """

    def __init__(
        self,
        redis: RedisScriptClient,
        settings: Settings | None = None,
        *,
        timer: Callable[[], float] = time.monotonic,
        redis_retry_backoff_seconds: float = REDIS_RETRY_BACKOFF_SECONDS,
    ) -> None:
        self._registry: LuaScriptRegistry = get_lua_registry(redis)
        self._settings = settings if settings is not None else get_settings()
        self._timer = timer
        self._backoff = redis_retry_backoff_seconds
        self._redis_down_until = 0.0
        self._degraded = False
        self._probing = False
        self._last_backend_exc: BaseException | None = None
        self._pending: set[asyncio.Future[Any]] = set()

    @property
    def registry(self) -> LuaScriptRegistry:
        return self._registry

    @property
    def settings(self) -> Settings:
        return self._settings

    def track(self, task: "asyncio.Future[Any]") -> "asyncio.Future[Any]":
        """持有后台任务强引用防止提前 GC，``aclose`` 停机时排空。"""
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)
        return task

    async def aclose(self, timeout: float = 10.0) -> None:
        """等待在途的租约释放后台任务完成（在关闭 Redis 连接池之前调用）。"""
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

    def _make_lease(self, ctx: AuthContext, member: str, est_tokens: int) -> Lease:
        settings = self._settings
        return Lease(
            self,
            member=member,
            conc_key=f"conc:tenant:{ctx.tenant_id}",
            tpm_key=f"rl:tpm:{ctx.api_key_id}",
            capacity=ctx.tpm_limit,
            est_tokens=est_tokens,
            lease_ttl_ms=settings.concurrency_lease_ttl_seconds * 1000,
            renew_interval_s=float(settings.concurrency_lease_renew_interval_seconds),
        )

    async def _call_acquire(
        self, ctx: AuthContext, member: str, est_tokens: int
    ) -> tuple[int, int]:
        raw: Any = await self._registry.run(
            RATE_LIMIT_SCRIPT,
            keys=[
                f"rl:rpm:{ctx.api_key_id}",
                f"rl:tpm:{ctx.api_key_id}",
                f"conc:tenant:{ctx.tenant_id}",
            ],
            args=[
                member,
                ctx.rpm_limit,
                ctx.tpm_limit,
                est_tokens,
                ctx.concurrency_limit,
                self._settings.concurrency_lease_ttl_seconds * 1000,
                RPM_WINDOW_MS,
            ],
        )
        code, retry_after_ms = raw
        return int(code), int(retry_after_ms)

    def _on_cancelled_acquire_done(
        self,
        ctx: AuthContext,
        member: str,
        est_tokens: int,
        is_probe: bool,
        task: "asyncio.Future[tuple[int, int]]",
    ) -> None:
        """acquire 等待途中被取消后，待后台 EVALSHA 完成时结算探测门闩并回收孤儿租约。"""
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
        code, _ = task.result()
        if code == CODE_OK or code in _KNOWN_REJECT_CODES:
            self._mark_healthy()
        else:
            self._mark_degraded(ValueError(f"Unexpected rate_limit return code: {code}"))
        if code == CODE_OK:
            lease = self._make_lease(ctx, member, est_tokens)
            self.track(asyncio.ensure_future(lease.release(est_tokens)))

    async def acquire(self, ctx: AuthContext, request_id: str, est_tokens: int) -> Lease:
        """原子判定并占用 RPM / TPM / 并发槽；超限抛 ``RateLimitExceededError``（429）。

        ``request_id`` 须为服务端生成的 ``internal_request_id``（强约束 1，禁止用客户端请求头）。
        """
        est = max(1, int(est_tokens))
        is_probe = False
        if self._degraded:
            if self._probing or self._timer() < self._redis_down_until:
                cached_exc = self._last_backend_exc or TimeoutError("Redis circuit breaker open")
                return self._on_backend_failure(cached_exc, est)
            self._probing = True
            is_probe = True

        task: asyncio.Future[tuple[int, int]] = asyncio.ensure_future(
            self._call_acquire(ctx, request_id, est)
        )
        try:
            code, retry_after_ms = await asyncio.shield(task)
        except asyncio.CancelledError:
            self.track(task)
            task.add_done_callback(
                lambda t: self._on_cancelled_acquire_done(ctx, request_id, est, is_probe, t)
            )
            raise
        except (*_REDIS_FAILURES, TypeError, ValueError) as exc:
            self._mark_degraded(exc)
            return self._on_backend_failure(exc, est)
        except BaseException:
            if is_probe:
                self._probing = False
            raise

        if code == CODE_OK:
            self._mark_healthy()
            return self._make_lease(ctx, request_id, est)
        if code not in _KNOWN_REJECT_CODES:
            bad_code_exc = ValueError(f"Unexpected rate_limit return code: {code}")
            self._mark_degraded(bad_code_exc)
            return self._on_backend_failure(bad_code_exc, est)
        self._mark_healthy()
        dimension = {
            CODE_RPM: "requests",
            CODE_TPM: "tokens",
            CODE_CONCURRENCY: "concurrency",
            CODE_TOO_LARGE: "request_too_large",
        }[code]
        record_ratelimit_rejected(dimension)
        limit = {
            CODE_RPM: ctx.rpm_limit,
            CODE_TPM: ctx.tpm_limit,
            CODE_TOO_LARGE: ctx.tpm_limit,
            CODE_CONCURRENCY: ctx.concurrency_limit,
        }[code]
        raise RateLimitExceededError(code, retry_after_ms, limit=limit, est_tokens=est)

    def _on_backend_failure(self, exc: BaseException, est_tokens: int) -> Lease:
        now = self._timer()
        if self._settings.rate_limit_fail_open:
            _warn_throttled(
                "acquire_failed_open",
                "Rate limiter backend unavailable (%s); failing open (rate_limit_fail_open=true)",
                type(exc).__name__,
                exc=exc,
                now=now,
            )
            return Lease.noop(est_tokens)
        _warn_throttled(
            "acquire_failed_closed",
            "Rate limiter backend unavailable (%s); rejecting with 503 "
            "(rate_limit_fail_open=false)",
            type(exc).__name__,
            exc=exc,
            now=now,
        )
        raise ServiceUnavailableError("Rate limiting backend is unavailable") from None


async def actual_tokens(result: "StreamResult", prompt_tokens_est: int) -> int:
    """计算请求实际消耗的 Token 数（用于 TPM 回补）：
    - 上游返回了 ``usage``：取 ``usage.total_tokens``；
    - 首包前失败或未产生任何输出（``output_text_len <= 0``）：取 ``0``；
    - 产生了输出但缺失 ``usage``：取 ``prompt_tokens_est + estimate_text_tokens(output_text)``。
    """
    if result.usage is not None:
        return max(0, result.usage.total_tokens)
    if result.output_text_len <= 0:
        return 0
    output = await estimate_text_tokens(result.output_text)
    retained = len(result.output_text)
    if result.output_text_len > retained:
        output += math.ceil((result.output_text_len - retained) / 3)
    return max(0, prompt_tokens_est) + output


def compute_refund(est_tokens: int, actual: int) -> int:
    """``refund = max(0, est_tokens - actual)``，仅正数回补。"""
    return max(0, est_tokens - actual)


async def refund_for_result(result: "StreamResult", est_tokens: int, prompt_tokens_est: int) -> int:
    return compute_refund(est_tokens, await actual_tokens(result, prompt_tokens_est))


__all__ = [
    "CODE_CONCURRENCY",
    "CODE_OK",
    "CODE_RPM",
    "CODE_TOO_LARGE",
    "CODE_TPM",
    "RPM_WINDOW_MS",
    "Lease",
    "Limiter",
    "RateLimitExceededError",
    "actual_tokens",
    "compute_refund",
    "refund_for_result",
]
