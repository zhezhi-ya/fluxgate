"""流式预冻结、冷启动懒加载与幂等多退少补结算管理器（DEV_SPEC 6.3、6.10.1~6.10.3、强约束 1/3/8）。

核心职责：
1. **Fail-Closed 资金安全**：与限流可配置 fail-open 不同，计费后端（Redis / 懒加载期 MySQL）
   任何不可用一律抛出 ``503 ServiceUnavailableError``，严禁免费放行未扣费的模型调用。
2. **冷启动带锁懒加载**：当 ``quota:balance:{tid}`` 不存在时，经进程内 ``Singleflight`` +
   Redis 分布式锁 ``quota:lock:init:{tid}`` 单飞回源：
   - 先扫描在途 ``quota:reservation:*`` 求 ``inflight_sum``，并扫描 ``stream:billing_ledger``
     收集该租户的 ``(request_id, amount_micros)``；
   - 在单次 MySQL ``REPEATABLE READ`` 只读事务中读取 ``(balance_micros, max_recharge_id)``
     及已落库 ``quota_ledgers.request_id`` 集合，扣除未落库消费 ``unpersisted_stream_sum`` 与在途
     ``inflight_sum`` 后调用 ``quota_init_balance.lua`` 原子写入余额与充值水位。
3. **取消安全预冻结（``prefreeze``）**：在 ``asyncio.shield`` 保护下执行 ``quota_prefreeze.lua``；
   若调用方协程在 ``EVALSHA`` 途中被取消且底层实际预冻结成功，立即在后台触发 ``actual_cost=0``
   全额退款结算，并结合 ``lease.handoff_to_settlement()`` 状态位确保并发槽释放且 TPM 绝不双倍回补。
4. **三重幂等结算（``settle_for_result`` / ``abort_reservation``）**：按三种场景计算实际费用并按
   ``max_freeze`` 封顶；在独立后台 Task + ``asyncio.shield`` 保护下执行 ``quota_settle.lua``
   （以 ``DEL quota:reservation:{req_id} == 1`` 为全部副作用唯一门控）；停机由 ``aclose()`` 排空。
"""

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from functools import partial
from typing import TYPE_CHECKING, Any, Final

from redis.exceptions import RedisError, ResponseError
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import Settings, get_settings
from fluxgate.core.auth.auth_cache import Singleflight
from fluxgate.core.auth.key_authenticator import AuthContext
from fluxgate.core.billing.pricing import PricingFact, calc_token_cost_micros
from fluxgate.core.billing.tokenizer import FALLBACK_CHARS_PER_TOKEN, estimate_text_tokens
from fluxgate.core.observability.metrics import record_quota_rejected
from fluxgate.errors import (
    NotFoundError,
    PermissionDeniedError,
    QuotaExceededError,
    ServiceUnavailableError,
)
from fluxgate.storage.mysql.models import LedgerChangeType, QuotaLedger, Tenant, TenantStatus
from fluxgate.storage.redis.balance_sync import quota_balance_key, quota_recharge_watermark_key
from fluxgate.storage.redis.lua_registry import (
    LuaScriptRegistry,
    acquire_lock,
    get_lua_registry,
    release_lock,
)

if TYPE_CHECKING:
    from fluxgate.core.proxy.stream_proxy import StreamResult
    from fluxgate.core.ratelimit.limiter import Lease

logger = logging.getLogger(__name__)

QUOTA_INIT_BALANCE_SCRIPT: Final = "quota_init_balance.lua"
QUOTA_PREFREEZE_SCRIPT: Final = "quota_prefreeze.lua"
QUOTA_RENEW_SCRIPT: Final = "quota_renew.lua"
QUOTA_SETTLE_SCRIPT: Final = "quota_settle.lua"

QUOTA_INFLIGHT_ZSET_KEY: Final = "quota:inflight_zset"
QUOTA_RESERVATION_KEY_PREFIX: Final = "quota:reservation:"
QUOTA_INIT_LOCK_KEY_PREFIX: Final = "quota:lock:init:"
BILLING_LEDGER_STREAM_KEY: Final = "stream:billing_ledger"
REQUEST_LOGS_STREAM_KEY: Final = "stream:request_logs"

MIN_RESERVATION_HASH_PEXPIRE_MS: Final = 86_400_000  # 24h 安全兜底（晚于 Reconciler 回收窗口）
LOCK_POLL_INTERVAL_SECONDS: Final = 0.02
LOCK_MAX_WAIT_SECONDS: Final = 1.0
_POST_PREFREEZE_TIMEOUT_S: Final = 5.0
_WARN_INTERVAL_S: Final = 30.0
_BACKEND_FAILURES: Final = (RedisError, OSError, TimeoutError, SQLAlchemyError)
_CONSUME_REQUEST_ID_PREFIX: Final = "consume:"
_MAX_LEDGER_REQUEST_ID_LEN: Final = 191
_MYSQL_BIGINT_MAX: Final = (1 << 63) - 1
_MAX_STREAM_SEQ: Final = (1 << 64) - 1

_last_warn_at: dict[str, float] = {}


def _warn_throttled(
    key: str,
    message: str,
    *args: object,
    exc: BaseException | None = None,
) -> None:
    now = time.monotonic()
    last = _last_warn_at.get(key)
    if last is not None and now - last < _WARN_INTERVAL_S:
        return
    _last_warn_at[key] = now
    logger.warning(message, *args, exc_info=exc)


def quota_reservation_key(internal_request_id: str) -> str:
    """单次请求预冻结凭证 Hash Key（DEV_SPEC 6.10.3 / 7.2）。"""
    return f"{QUOTA_RESERVATION_KEY_PREFIX}{internal_request_id}"


def quota_init_lock_key(tenant_id: int) -> str:
    """租户余额冷启动懒加载互斥锁 Key（DEV_SPEC 6.10.2）。"""
    return f"{QUOTA_INIT_LOCK_KEY_PREFIX}{tenant_id}"


def _to_str(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _parse_positive_bigint_str(raw: str | None) -> int | None:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        return None
    val = int(raw, 10)
    if val <= 0 or val > _MYSQL_BIGINT_MAX:
        return None
    return val


def _extract_tenant_stream_consume(
    fields_map: Mapping[Any, Any],
    *,
    target_tenant_id: int,
) -> tuple[str, int] | None:
    """按与 ``BillingConsumer.parse_billing_message`` 一致的口径提取有效消费流水字段。"""
    normalized = {_to_str(k): _to_str(v) for k, v in fields_map.items()}
    tid = _parse_positive_bigint_str(normalized.get("tenant_id"))
    if tid != target_tenant_id:
        return None

    req_id = normalized.get("request_id")
    if (
        req_id is None
        or not req_id.startswith(_CONSUME_REQUEST_ID_PREFIX)
        or len(req_id) <= len(_CONSUME_REQUEST_ID_PREFIX)
        or len(req_id) > _MAX_LEDGER_REQUEST_ID_LEN
        or "\x00" in req_id
    ):
        return None
    suffix = req_id[len(_CONSUME_REQUEST_ID_PREFIX) :]
    if not suffix or suffix != suffix.strip():
        return None

    amt = _parse_positive_bigint_str(normalized.get("amount_micros"))
    if amt is None:
        return None
    return req_id, amt


def _next_stream_min_id(entry_id: str) -> str:
    """根据 Redis Stream ID ``<ms>-<seq>`` 计算严格大于它的下一查询起点。"""
    ms_part, sep, seq_part = entry_id.partition("-")
    if (
        sep
        and ms_part.isascii()
        and seq_part.isascii()
        and ms_part.isdigit()
        and seq_part.isdigit()
    ):
        ms = int(ms_part, 10)
        seq = int(seq_part, 10)
        if seq < _MAX_STREAM_SEQ:
            return f"{ms}-{seq + 1}"
        return f"{ms + 1}-0"
    return f"({entry_id}"


@dataclass(slots=True)
class Reservation:
    """一次 ``QuotaManager.prefreeze`` 成功后持有的预冻结凭证句柄。"""

    internal_request_id: str
    request_id: str
    tenant_id: int
    api_key_id: int
    model: str
    max_freeze: int
    prompt_tokens_est: int
    est_tokens: int
    tpm_limit: int
    input_micros_per_1m: int
    output_micros_per_1m: int
    lease_is_noop: bool
    channel_id: int | None = None
    is_stream: bool = False
    settled: bool = False
    _inflight_settle: "asyncio.Future[SettlementOutcome] | None" = field(default=None, repr=False)


@dataclass(slots=True, frozen=True)
class SettlementOutcome:
    """结算执行结果（``applied=False`` 表示凭证已被幂等消费或回收）。"""

    applied: bool
    actual_cost: int
    prompt_tokens: int
    completion_tokens: int
    usage_source: str
    tpm_refund: int


@dataclass(slots=True)
class QuotaManagerStats:
    """``QuotaManager`` 进程内统计计数（供测试断言与可观测使用）。"""

    prefreeze_ok: int = 0
    prefreeze_insufficient: int = 0
    lazy_init_triggered: int = 0
    mysql_init_lookup: int = 0
    lock_acquired: int = 0
    lock_wait_hit: int = 0
    lock_wait_fallback: int = 0
    singleflight_joined: int = 0
    settle_applied: int = 0
    settle_noop: int = 0
    backend_errors: int = 0

    def snapshot(self) -> dict[str, int]:
        return {f.name: int(getattr(self, f.name)) for f in fields(self)}


async def compute_settlement_amounts(
    reservation: Reservation,
    result: "StreamResult",
) -> tuple[int, int, int, str, int]:
    """按 DEV_SPEC 6.10.2 三种场景计算 ``(prompt_tokens, completion_tokens, actual_cost,
    usage_source, tpm_refund)``。

    1. 首包前失败（``result.ttft_ms is None and result.status != 200``）：
       ``prompt_tokens=0, completion_tokens=0, actual_cost=0, usage_source="none"``，全退 TPM；
    2. 上游返回 ``result.usage``：
       ``usage_source="upstream"``，按官方 ``prompt_tokens/completion_tokens`` 计费并受
       ``max_freeze`` 封顶；
    3. 首包已到达或 ``status == 200`` 但无 ``usage``（含断连、断流、上游省略 usage）：
       ``usage_source="estimated"``，``prompt_tokens = prompt_tokens_est``，输出按
       ``estimate_text_tokens`` 估算（截断部分补计 ``ceil(extra / 3)``），受 ``max_freeze`` 封顶。
    若 ``reservation.lease_is_noop`` 为真（限流 fail-open 未扣 TPM），``tpm_refund`` 恒为 ``0``。
    """
    if result.ttft_ms is None and result.status != 200:
        tpm_refund = 0 if reservation.lease_is_noop else max(0, reservation.est_tokens)
        return 0, 0, 0, "none", tpm_refund

    if result.usage is not None:
        prompt_tokens = max(0, int(result.usage.prompt_tokens))
        completion_tokens = max(0, int(result.usage.completion_tokens))
        raw_cost = calc_token_cost_micros(
            prompt_tokens,
            completion_tokens,
            reservation.input_micros_per_1m,
            reservation.output_micros_per_1m,
        )
        actual_cost = min(raw_cost, reservation.max_freeze)
        actual_total = max(0, int(result.usage.total_tokens))
        tpm_refund = (
            0 if reservation.lease_is_noop else max(0, reservation.est_tokens - actual_total)
        )
        return prompt_tokens, completion_tokens, actual_cost, "upstream", tpm_refund

    prompt_tokens = max(0, reservation.prompt_tokens_est)
    completion_tokens = await estimate_text_tokens(result.output_text)
    retained_len = len(result.output_text)
    if result.output_text_len > retained_len:
        extra_chars = result.output_text_len - retained_len
        completion_tokens += (
            extra_chars + FALLBACK_CHARS_PER_TOKEN - 1
        ) // FALLBACK_CHARS_PER_TOKEN

    raw_cost = calc_token_cost_micros(
        prompt_tokens,
        completion_tokens,
        reservation.input_micros_per_1m,
        reservation.output_micros_per_1m,
    )
    actual_cost = min(raw_cost, reservation.max_freeze)
    actual_total = prompt_tokens + completion_tokens
    tpm_refund = 0 if reservation.lease_is_noop else max(0, reservation.est_tokens - actual_total)
    return prompt_tokens, completion_tokens, actual_cost, "estimated", tpm_refund


class QuotaManager:
    """流式额度预冻结、冷启动懒加载与幂等结算进程级单例（挂载于 ``app.state.quota_manager``）。"""

    def __init__(
        self,
        redis: Any,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings | None = None,
        *,
        timer: Callable[[], float] = time.monotonic,
        poll_interval: float = LOCK_POLL_INTERVAL_SECONDS,
        lock_wait_seconds: float = LOCK_MAX_WAIT_SECONDS,
    ) -> None:
        self._redis = redis
        self._registry: LuaScriptRegistry = get_lua_registry(redis)
        self._session_factory = session_factory
        self._settings = settings if settings is not None else get_settings()
        self._timer = timer
        self._poll_interval = poll_interval
        self._lock_wait_seconds = lock_wait_seconds
        self._init_flights: Singleflight[None] = Singleflight(on_join=self._on_init_join)
        self._pending: set[asyncio.Future[Any]] = set()
        self.stats = QuotaManagerStats()

    def _on_init_join(self) -> None:
        self.stats.singleflight_joined += 1

    @property
    def redis(self) -> Any:
        return self._redis

    @redis.setter
    def redis(self, client: Any) -> None:
        self._redis = client
        self._registry = get_lua_registry(client)

    @property
    def registry(self) -> LuaScriptRegistry:
        return self._registry

    @property
    def settings(self) -> Settings:
        return self._settings

    def track(self, task: "asyncio.Future[Any]") -> "asyncio.Future[Any]":
        """持有后台结算/补偿任务强引用防止 GC，停机 ``aclose`` 时统一排空。"""
        self._pending.add(task)
        task.add_done_callback(self._on_background_done)
        return task

    def _on_background_done(self, task: "asyncio.Future[Any]") -> None:
        self._pending.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.error("Quota background task failed", exc_info=exc)

    async def aclose(self, timeout: float = 10.0) -> None:
        """停机排空所有在途结算任务与懒加载回源任务（在关闭 Redis / MySQL 连接池前调用）。"""
        await self._init_flights.aclose()
        deadline = self._timer() + max(timeout, 0.0)
        while True:
            pending = [t for t in self._pending if not t.done()]
            if not pending:
                return
            remaining = deadline - self._timer()
            if remaining <= 0:
                logger.warning(
                    "QuotaManager shutdown drain timed out with %d unfinished task(s)",
                    len(pending),
                )
                return
            await asyncio.wait(pending, timeout=remaining)

    # ------------------------------------------------------------------ 预冻结

    async def prefreeze(
        self,
        *,
        auth: AuthContext,
        internal_request_id: str,
        request_id: str,
        model: str,
        pricing: PricingFact,
        prompt_tokens_est: int,
        effective_max_tokens: int,
        est_tokens: int,
        lease: "Lease",
        channel_id: int | None = None,
        is_stream: bool = False,
    ) -> Reservation:
        """原子预冻结最大可能费用；余额 Key 缺失时自动触发冷启动带锁懒加载并重试一次。

        - 余额不足：抛 ``QuotaExceededError``（HTTP 402 ``insufficient_quota``）；
        - Redis / MySQL 故障：**严禁 fail-open**，一律抛 ``ServiceUnavailableError``（HTTP 503）；
        - ``EVALSHA`` 在途被取消：若底层实际预冻结成功，自动在后台触发 ``actual_cost=0`` 退款结算。
        """
        max_freeze = calc_token_cost_micros(
            prompt_tokens_est,
            effective_max_tokens,
            pricing.input_micros_per_1m,
            pricing.output_micros_per_1m,
        )
        effective_est_tokens = 0 if lease.is_noop else max(0, int(est_tokens))
        reservation = Reservation(
            internal_request_id=internal_request_id,
            request_id=request_id,
            tenant_id=auth.tenant_id,
            api_key_id=auth.api_key_id,
            model=model,
            max_freeze=max_freeze,
            prompt_tokens_est=max(0, int(prompt_tokens_est)),
            est_tokens=effective_est_tokens,
            tpm_limit=max(0, int(auth.tpm_limit)),
            input_micros_per_1m=pricing.input_micros_per_1m,
            output_micros_per_1m=pricing.output_micros_per_1m,
            lease_is_noop=lease.is_noop,
            channel_id=channel_id,
            is_stream=is_stream,
        )

        try:
            code, _ = await self._run_prefreeze_shielded(reservation, lease)
            if code == -1:
                self.stats.lazy_init_triggered += 1
                await self._ensure_balance_initialized(auth.tenant_id)
                code, _ = await self._run_prefreeze_shielded(reservation, lease)
        except (
            NotFoundError,
            PermissionDeniedError,
            QuotaExceededError,
            ServiceUnavailableError,
            asyncio.CancelledError,
        ):
            raise
        except (*_BACKEND_FAILURES, TypeError, ValueError) as exc:
            self.stats.backend_errors += 1
            _warn_throttled(
                "prefreeze_backend_error",
                "Quota billing backend unavailable (%s); rejecting fail-closed with 503",
                type(exc).__name__,
                exc=exc,
            )
            raise ServiceUnavailableError("Quota billing backend is unavailable") from None

        if code == 1:
            self.stats.prefreeze_ok += 1
            return reservation
        if code == 0:
            self.stats.prefreeze_insufficient += 1
            record_quota_rejected("insufficient_quota")
            raise QuotaExceededError(
                "Insufficient quota balance to cover the estimated maximum cost of this request",
                code="insufficient_quota",
            )
        self.stats.backend_errors += 1
        raise ServiceUnavailableError("Quota balance could not be initialized; please retry")

    async def _call_prefreeze(self, reservation: Reservation) -> tuple[int, int]:
        ttl_ms = self._settings.quota_reservation_ttl_seconds * 1000
        hash_pexpire_ms = max(ttl_ms * 10, MIN_RESERVATION_HASH_PEXPIRE_MS)
        raw: Any = await self._registry.run(
            QUOTA_PREFREEZE_SCRIPT,
            keys=[
                quota_balance_key(reservation.tenant_id),
                quota_reservation_key(reservation.internal_request_id),
                QUOTA_INFLIGHT_ZSET_KEY,
            ],
            args=[
                reservation.internal_request_id,
                reservation.tenant_id,
                reservation.api_key_id,
                reservation.model,
                reservation.max_freeze,
                reservation.est_tokens,
                reservation.tpm_limit,
                ttl_ms,
                hash_pexpire_ms,
            ],
        )
        code, bal = raw
        return int(code), int(bal)

    async def _run_prefreeze_shielded(
        self,
        reservation: Reservation,
        lease: "Lease",
    ) -> tuple[int, int]:
        task: asyncio.Future[tuple[int, int]] = asyncio.ensure_future(
            self._call_prefreeze(reservation)
        )
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            self.track(task)
            task.add_done_callback(
                lambda done_task: self._on_cancelled_prefreeze_done(reservation, lease, done_task)
            )
            raise

    def _on_cancelled_prefreeze_done(
        self,
        reservation: Reservation,
        lease: "Lease",
        task: "asyncio.Future[tuple[int, int]]",
    ) -> None:
        """当调用方在 ``EVALSHA`` 在途被取消且底层实际预冻结成功时，立即触发全额退款结算。"""
        if task.cancelled() or task.exception() is not None:
            return
        code, _ = task.result()
        if code != 1:
            return
        # 若外层（如 chat.py 的 except BaseException）已抢先调用 lease.release 回补了 TPM，
        # handoff_to_settlement() 返回 False，此处强制 tpm_refund=0 防止双重回补（强约束 8）。
        claimed = lease.handoff_to_settlement()
        tpm_refund = reservation.est_tokens if (claimed and not reservation.lease_is_noop) else 0
        self.track(
            asyncio.ensure_future(
                self._execute_settle(
                    reservation,
                    actual_cost=0,
                    prompt_tokens=0,
                    completion_tokens=0,
                    usage_source="none",
                    tpm_refund=tpm_refund,
                    ttft_ms=None,
                    latency_ms=0,
                    status_code=499,
                    outcome="client_disconnected",
                )
            )
        )

    # ------------------------------------------------------------------ 冷启动带锁懒加载

    async def _ensure_balance_initialized(self, tenant_id: int) -> None:
        await self._init_flights.do(
            str(tenant_id),
            partial(self._init_balance_flight, tenant_id),
        )

    async def _init_balance_flight(self, tenant_id: int) -> None:
        bal_key = quota_balance_key(tenant_id)
        if int(await self._redis.exists(bal_key)) == 1:
            return

        lock_key = quota_init_lock_key(tenant_id)
        owner = uuid.uuid4().hex
        ttl_ms = self._settings.auth_fill_lock_ttl_seconds * 1000
        deadline = self._timer() + self._lock_wait_seconds

        acquired = await acquire_lock(self._redis, lock_key, owner, ttl_ms)
        while not acquired and self._timer() < deadline:
            await asyncio.sleep(self._poll_interval)
            if int(await self._redis.exists(bal_key)) == 1:
                self.stats.lock_wait_hit += 1
                return
            acquired = await acquire_lock(self._redis, lock_key, owner, ttl_ms)

        if not acquired:
            self.stats.lock_wait_fallback += 1
            await self._load_and_init_from_mysql(tenant_id)
            return

        self.stats.lock_acquired += 1
        try:
            if int(await self._redis.exists(bal_key)) == 1:
                return
            await self._load_and_init_from_mysql(tenant_id)
        finally:
            with contextlib.suppress(Exception):
                await release_lock(self._registry, lock_key, owner)

    async def _load_and_init_from_mysql(self, tenant_id: int) -> None:
        inflight_sum = await self._scan_tenant_inflight_sum(tenant_id)
        stream_items = await self._scan_tenant_stream_consumptions(tenant_id)
        mysql_balance, max_recharge_id, persisted_ids = await self._query_mysql_snapshot(
            tenant_id,
            list(stream_items.keys()),
        )
        unpersisted_stream_sum = sum(
            amt for req_id, amt in stream_items.items() if req_id not in persisted_ids
        )
        init_balance = max(0, mysql_balance - unpersisted_stream_sum - inflight_sum)
        await self._registry.run(
            QUOTA_INIT_BALANCE_SCRIPT,
            keys=[quota_balance_key(tenant_id), quota_recharge_watermark_key(tenant_id)],
            args=[init_balance, max_recharge_id],
        )

    async def _scan_tenant_inflight_sum(self, tenant_id: int) -> int:
        res_keys: list[str]
        if hasattr(self._redis, "zrange"):
            zmembers = await self._redis.zrange(QUOTA_INFLIGHT_ZSET_KEY, 0, -1)
            res_keys = list(
                dict.fromkeys(quota_reservation_key(_to_str(m)) for m in (zmembers or []))
            )
        elif hasattr(self._redis, "scan_iter"):
            res_keys = [
                _to_str(key)
                async for key in self._redis.scan_iter(
                    match=f"{QUOTA_RESERVATION_KEY_PREFIX}*",
                    count=500,
                )
            ]
        else:
            return 0

        if not res_keys:
            return 0

        target_tid = str(tenant_id)
        total = 0
        for idx in range(0, len(res_keys), 200):
            chunk = res_keys[idx : idx + 200]
            if hasattr(self._redis, "pipeline"):
                async with self._redis.pipeline(transaction=False) as pipe:
                    for key in chunk:
                        pipe.hmget(key, "tenant_id", "max_freeze")
                    rows = await pipe.execute()
            else:
                rows = [await self._redis.hmget(key, "tenant_id", "max_freeze") for key in chunk]
            for item in rows:
                if not item or len(item) < 2:
                    continue
                raw_tid, raw_freeze = item[0], item[1]
                if raw_tid is None or raw_freeze is None:
                    continue
                if _to_str(raw_tid) == target_tid:
                    with contextlib.suppress(TypeError, ValueError):
                        val = int(_to_str(raw_freeze), 10)
                        if val > 0:
                            total += val
        return total

    async def _scan_tenant_stream_consumptions(self, tenant_id: int) -> dict[str, int]:
        if not hasattr(self._redis, "xrange"):
            return {}

        max_id = "+"
        if hasattr(self._redis, "xinfo_stream"):
            try:
                info: Any = await self._redis.xinfo_stream(BILLING_LEDGER_STREAM_KEY)
            except ResponseError as exc:
                if "no such key" in str(exc).lower():
                    return {}
                raise
            last_gen_raw = info.get("last-generated-id") if isinstance(info, Mapping) else None
            max_id = _to_str(last_gen_raw) if last_gen_raw else "0-0"
            if max_id in ("0-0", "0", ""):
                return {}

        items: dict[str, int] = {}
        min_id = "-"
        batch_size = 500
        while True:
            entries = await self._redis.xrange(
                BILLING_LEDGER_STREAM_KEY,
                min=min_id,
                max=max_id,
                count=batch_size,
            )
            if not entries:
                break
            for _entry_id, fields_map in entries:
                if not isinstance(fields_map, Mapping):
                    continue
                extracted = _extract_tenant_stream_consume(
                    fields_map,
                    target_tenant_id=tenant_id,
                )
                if extracted is not None:
                    req_id, amt = extracted
                    if req_id not in items:
                        items[req_id] = amt
            if len(entries) < batch_size:
                break
            last_entry_id = _to_str(entries[-1][0])
            if last_entry_id == max_id:
                break
            min_id = _next_stream_min_id(last_entry_id)
        return items

    async def _query_mysql_snapshot(
        self,
        tenant_id: int,
        stream_req_ids: Sequence[str],
    ) -> tuple[int, int, set[str]]:
        """在单次 MySQL ``REPEATABLE READ`` 只读事务中读取余额、充值水位与已落库消费集合。"""
        self.stats.mysql_init_lookup += 1
        async with self._session_factory() as session:
            await session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
            try:
                tenant_row = (
                    await session.execute(
                        select(Tenant.balance_micros, Tenant.status).where(Tenant.id == tenant_id)
                    )
                ).one_or_none()
                if tenant_row is None:
                    raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")
                raw_balance, raw_status = tenant_row
                if str(raw_status) != TenantStatus.ACTIVE.value:
                    raise PermissionDeniedError("Tenant is suspended", code="tenant_suspended")

                max_recharge_raw = await session.scalar(
                    select(func.coalesce(func.max(QuotaLedger.id), 0)).where(
                        QuotaLedger.tenant_id == tenant_id,
                        QuotaLedger.change_type == LedgerChangeType.RECHARGE.value,
                    )
                )
                persisted_ids: set[str] = set()
                for idx in range(0, len(stream_req_ids), 500):
                    chunk = list(stream_req_ids[idx : idx + 500])
                    rows = (
                        await session.scalars(
                            select(QuotaLedger.request_id).where(QuotaLedger.request_id.in_(chunk))
                        )
                    ).all()
                    persisted_ids.update(rows)
                return int(raw_balance), int(max_recharge_raw or 0), persisted_ids
            finally:
                await session.rollback()

    # ------------------------------------------------------------------ 续租与伴随循环

    async def renew(self, reservation: Reservation) -> bool:
        """刷新单次在途预冻结凭证在 ``quota:inflight_zset`` 的超时分数；失败仅限频告警。"""
        if reservation.settled:
            return False
        ttl_ms = self._settings.quota_reservation_ttl_seconds * 1000
        try:
            async with asyncio.timeout(_POST_PREFREEZE_TIMEOUT_S):
                renewed = await self._registry.run(
                    QUOTA_RENEW_SCRIPT,
                    keys=[
                        quota_reservation_key(reservation.internal_request_id),
                        QUOTA_INFLIGHT_ZSET_KEY,
                    ],
                    args=[reservation.internal_request_id, ttl_ms],
                )
        except (RedisError, OSError, TimeoutError) as exc:
            _warn_throttled(
                "quota_renew_failed",
                "Quota reservation renewal failed (%s); reservation %s may expire after TTL",
                type(exc).__name__,
                reservation.internal_request_id,
                exc=exc,
            )
            return True
        return int(renewed) == 1

    async def renew_loop(self, reservation: Reservation) -> None:
        """流式期间按 ``concurrency_lease_renew_interval_seconds`` 周期续租预冻结凭证。"""
        interval_s = float(self._settings.concurrency_lease_renew_interval_seconds)
        while not reservation.settled:
            await asyncio.sleep(interval_s)
            if reservation.settled:
                return
            still_alive = await self.renew(reservation)
            if not still_alive:
                return

    async def companion_loop(self, reservation: Reservation, lease: "Lease") -> None:
        """并发驱动限流并发槽续租（``lease.renew_loop``）与预冻结凭证续租（``quota_renew.lua``）。"""
        lease_task = asyncio.create_task(lease.renew_loop())
        quota_task = asyncio.create_task(self.renew_loop(reservation))
        try:
            await asyncio.gather(lease_task, quota_task)
        except BaseException:
            lease_task.cancel()
            quota_task.cancel()
            await asyncio.gather(lease_task, quota_task, return_exceptions=True)
            raise

    # ------------------------------------------------------------------ 幂等结算

    async def settle_for_result(
        self,
        reservation: Reservation,
        result: "StreamResult",
        *,
        fallback_count: int = 0,
    ) -> SettlementOutcome:
        """按 ``StreamResult`` 计算实际消耗并在 ``asyncio.shield`` 保护下幂等执行结算。"""
        reservation.settled = True
        inflight = reservation._inflight_settle
        if inflight is not None and not inflight.done():
            return await asyncio.shield(inflight)

        task = self.track(
            asyncio.ensure_future(
                self._do_settle_for_result(reservation, result, fallback_count=fallback_count)
            )
        )
        reservation._inflight_settle = task
        return await asyncio.shield(task)

    async def abort_reservation(
        self,
        reservation: Reservation,
        *,
        status_code: int = 500,
        outcome: str = "upstream_error",
    ) -> SettlementOutcome:
        """在 ``ProxyResponse`` 接管前异常中断时，按 ``actual_cost=0`` 全额退款并释放并发槽。"""
        reservation.settled = True
        inflight = reservation._inflight_settle
        if inflight is not None and not inflight.done():
            return await asyncio.shield(inflight)

        tpm_refund = 0 if reservation.lease_is_noop else max(0, reservation.est_tokens)
        task = self.track(
            asyncio.ensure_future(
                self._execute_settle(
                    reservation,
                    actual_cost=0,
                    prompt_tokens=0,
                    completion_tokens=0,
                    usage_source="none",
                    tpm_refund=tpm_refund,
                    ttft_ms=None,
                    latency_ms=0,
                    status_code=status_code,
                    outcome=outcome,
                )
            )
        )
        reservation._inflight_settle = task
        return await asyncio.shield(task)

    async def _do_settle_for_result(
        self,
        reservation: Reservation,
        result: "StreamResult",
        *,
        fallback_count: int = 0,
    ) -> SettlementOutcome:
        (
            prompt_tokens,
            completion_tokens,
            actual_cost,
            usage_source,
            tpm_refund,
        ) = await compute_settlement_amounts(reservation, result)
        return await self._execute_settle(
            reservation,
            actual_cost=actual_cost,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            usage_source=usage_source,
            tpm_refund=tpm_refund,
            ttft_ms=result.ttft_ms,
            latency_ms=max(0, int(result.latency_ms)),
            status_code=max(100, int(result.status)),
            outcome=result.outcome.value,
            fallback_count=fallback_count,
        )

    async def _execute_settle(
        self,
        reservation: Reservation,
        *,
        actual_cost: int,
        prompt_tokens: int,
        completion_tokens: int,
        usage_source: str,
        tpm_refund: int,
        ttft_ms: int | None,
        latency_ms: int,
        status_code: int,
        outcome: str,
        fallback_count: int = 0,
    ) -> SettlementOutcome:
        keys = [
            quota_reservation_key(reservation.internal_request_id),
            quota_balance_key(reservation.tenant_id),
            QUOTA_INFLIGHT_ZSET_KEY,
            f"conc:tenant:{reservation.tenant_id}",
            f"rl:tpm:{reservation.api_key_id}",
            BILLING_LEDGER_STREAM_KEY,
            REQUEST_LOGS_STREAM_KEY,
        ]
        args: list[str | int] = [
            reservation.internal_request_id,
            reservation.request_id or reservation.internal_request_id,
            max(0, int(actual_cost)),
            max(0, int(prompt_tokens)),
            max(0, int(completion_tokens)),
            usage_source,
            max(0, int(tpm_refund)),
            str(reservation.channel_id) if reservation.channel_id is not None else "",
            str(max(0, int(ttft_ms))) if ttft_ms is not None else "",
            max(0, int(latency_ms)),
            "1" if reservation.is_stream else "0",
            max(0, int(fallback_count)),
            max(0, int(status_code)),
            outcome,
        ]
        try:
            async with asyncio.timeout(_POST_PREFREEZE_TIMEOUT_S):
                raw: Any = await self._registry.run(QUOTA_SETTLE_SCRIPT, keys=keys, args=args)
        except (RedisError, OSError, TimeoutError) as exc:
            self.stats.backend_errors += 1
            logger.error(
                "event=quota_settle_failed internal_request_id=%s tenant_id=%s actual_cost=%s "
                "error=%s (to be reclaimed/reconciled)",
                reservation.internal_request_id,
                reservation.tenant_id,
                actual_cost,
                type(exc).__name__,
                exc_info=exc,
            )
            return SettlementOutcome(
                applied=False,
                actual_cost=actual_cost,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                usage_source=usage_source,
                tpm_refund=tpm_refund,
            )

        settled_flag, settled_cost = int(raw[0]), int(raw[1])
        if settled_flag == 1:
            self.stats.settle_applied += 1
            return SettlementOutcome(
                applied=True,
                actual_cost=settled_cost,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                usage_source=usage_source,
                tpm_refund=tpm_refund,
            )
        self.stats.settle_noop += 1
        return SettlementOutcome(
            applied=False,
            actual_cost=0,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            usage_source=usage_source,
            tpm_refund=tpm_refund,
        )


__all__ = [
    "BILLING_LEDGER_STREAM_KEY",
    "MIN_RESERVATION_HASH_PEXPIRE_MS",
    "QUOTA_INFLIGHT_ZSET_KEY",
    "QUOTA_INIT_BALANCE_SCRIPT",
    "QUOTA_INIT_LOCK_KEY_PREFIX",
    "QUOTA_PREFREEZE_SCRIPT",
    "QUOTA_RENEW_SCRIPT",
    "QUOTA_RESERVATION_KEY_PREFIX",
    "QUOTA_SETTLE_SCRIPT",
    "REQUEST_LOGS_STREAM_KEY",
    "QuotaManager",
    "QuotaManagerStats",
    "Reservation",
    "SettlementOutcome",
    "compute_settlement_amounts",
    "quota_init_lock_key",
    "quota_reservation_key",
]
