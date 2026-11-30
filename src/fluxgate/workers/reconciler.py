"""对账与僵尸预占回收器 Worker（对应 DEV_SPEC 1.3 / 6.3 第 7 条 / 6.10.4 / 决策 D5）。

两阶段执行流程（由分布式锁 ``quota:lock:reconciler`` 保证全局单实例运行，长批次期间自动续期）：
- **阶段 1（僵尸预占回收）**：扫描 ``quota:inflight_zset`` 中 ``score <= now_ms`` 的超期项，调用
  ``quota_reclaim.lua`` 二次校验未续租且凭证仍存在后，原子删除凭证、清理 ``inflight_zset``
  与 ``conc:tenant:{tid}``、D5 全额退回 ``max_freeze`` 并按桶 ``cap`` 封顶回补 TPM。
- **阶段 2（1.3 资金不变式对账与无锁乐观 CAS 修复）**：枚举活跃租户（``quota:balance:*``、
  ``quota:reservation:*``、``stream:billing_ledger``），先采集 Redis 状态指纹，再在单次 MySQL
  ``REPEATABLE READ`` 只读事务中读取 ``(mysql_balance, max_recharge_id)`` 与已落库流水集合，
  计算 ``expected = max(0, mysql_balance - unpersisted_stream_sum - inflight_sum)``；若发生漂移，
  调用 ``quota_repair_balance.lua`` 在指纹未变的前提下原子覆盖 ``quota:balance:{tid}`` 并同步推进
  ``quota:recharge_watermark:{tid}``（并发穿插时放弃覆盖，单租户最多重试 3 次）。
"""

import asyncio
import contextlib
import logging
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Final

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError, WatchError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import Settings, get_settings
from fluxgate.storage.mysql.repositories.billing_sink import BillingSinkRepository
from fluxgate.storage.redis.locks import acquire_lock, release_lock
from fluxgate.storage.redis.lua_registry import LuaScriptRegistry, get_lua_registry
from fluxgate.workers.billing_consumer import (
    BILLING_STREAM_KEY,
    InvalidBillingMessageError,
    next_stream_id,
    parse_billing_message,
)

logger = logging.getLogger(__name__)

RECONCILER_LOCK_KEY: Final[str] = "quota:lock:reconciler"
RECONCILER_METRICS_KEY: Final[str] = "metrics:reconciler"
INFLIGHT_ZSET_KEY: Final[str] = "quota:inflight_zset"
RESERVATION_KEY_PREFIX: Final[str] = "quota:reservation:"
BALANCE_KEY_PREFIX: Final[str] = "quota:balance:"
WATERMARK_KEY_PREFIX: Final[str] = "quota:recharge_watermark:"

QUOTA_RECLAIM_SCRIPT: Final[str] = "quota_reclaim.lua"
QUOTA_REPAIR_BALANCE_SCRIPT: Final[str] = "quota_repair_balance.lua"

MAX_CAS_ATTEMPTS: Final[int] = 3
_STREAM_SCAN_BATCH: Final[int] = 500
_KEY_SCAN_COUNT: Final[int] = 200


@dataclass(frozen=True, slots=True)
class TenantRedisFingerprint:
    """采集瞬间（``T_a``）某租户在 Redis 侧的完整对账指纹。"""

    tenant_id: int
    has_balance_key: bool
    raw_balance: str
    current_balance: int | None
    inflight_sum: int
    inflight_count: int
    reservation_keys: tuple[str, ...]
    stream_count_for_tid: int
    last_stream_id: str
    stream_consumes: tuple[tuple[str, int], ...]


@dataclass(slots=True)
class ReconcileRunStats:
    """单轮 ``Reconciler.run_once()`` 执行统计。"""

    lock_acquired: bool
    expired_scanned: int = 0
    reservations_reclaimed: int = 0
    refunded_micros_total: int = 0
    tenants_checked: int = 0
    tenants_repaired: int = 0
    cas_aborts: int = 0
    drift_detected_count: int = 0
    max_abs_drift_micros: int = 0

    @property
    def reclaimed_count(self) -> int:
        """本轮回收僵尸预占数（对应 ``metrics:reconciler.reclaimed_total`` 增量）。"""
        return self.reservations_reclaimed

    @property
    def drift_repaired_count(self) -> int:
        """本轮修复漂移租户数（对应 ``metrics:reconciler.drift_repaired_total`` 增量）。"""
        return self.tenants_repaired


def _to_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _parse_positive_int(raw: str | None) -> int | None:
    if raw is None or not isinstance(raw, str) or not raw or not raw.isascii() or not raw.isdigit():
        return None
    val = int(raw, 10)
    return val if val > 0 else None


def _parse_signed_int(raw: str | None) -> int | None:
    if raw is None or not isinstance(raw, str) or not raw or not raw.isascii():
        return None
    digits = raw[1:] if raw.startswith("-") else raw
    if not digits or not digits.isdigit():
        return None
    return int(raw, 10)


class Reconciler:
    """全局单实例僵尸预占回收与 1.3 资金不变式对账器。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        redis: Redis,
        settings: Settings | None = None,
        *,
        registry: LuaScriptRegistry | None = None,
        lock_ttl_ms: int | None = None,
        timer: Callable[[], float] = time.monotonic,
        on_before_cas_hook: Callable[[int, TenantRedisFingerprint], Awaitable[None]] | None = None,
        on_inside_lock_hook: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis
        self._settings = settings if settings is not None else get_settings()
        self._registry = registry if registry is not None else get_lua_registry(redis)
        default_ttl_ms = max(self._settings.reconciler_interval_seconds * 2, 30) * 1000
        self._lock_ttl_ms = lock_ttl_ms if lock_ttl_ms is not None else default_ttl_ms
        self._timer = timer
        self._on_before_cas_hook = on_before_cas_hook
        self._on_inside_lock_hook = on_inside_lock_hook
        self._last_tenant_drift: tuple[bool, int] | None = None

    async def _publish_metrics(self, stats: ReconcileRunStats) -> None:
        """Best-effort 将对账与回收指标桥接写入 Redis Hash ``metrics:reconciler``（6.11.4）。"""
        if not hasattr(self._redis, "hincrby") or not hasattr(self._redis, "hset"):
            return
        redis_any: Any = self._redis
        try:
            if callable(getattr(self._redis, "time", None)):
                try:
                    now_ms = await self._redis_time_ms()
                except (RedisError, OSError, TimeoutError):
                    now_ms = int(time.time() * 1000)
            else:
                now_ms = int(time.time() * 1000)

            await redis_any.hincrby(
                RECONCILER_METRICS_KEY,
                "reclaimed_total",
                stats.reclaimed_count,
            )
            await redis_any.hincrby(
                RECONCILER_METRICS_KEY,
                "drift_detected_total",
                stats.drift_detected_count,
            )
            await redis_any.hincrby(
                RECONCILER_METRICS_KEY,
                "drift_repaired_total",
                stats.drift_repaired_count,
            )
            await redis_any.hset(
                RECONCILER_METRICS_KEY,
                mapping={
                    "last_max_abs_drift_micros": str(stats.max_abs_drift_micros),
                    "last_run_timestamp_ms": str(now_ms),
                },
            )
        except (RedisError, OSError, TimeoutError):
            logger.warning(
                "Failed to bridge reconciler metrics to Redis hash; ignoring best-effort error",
                extra={"event": "reconciler_metrics_bridge_failed"},
                exc_info=True,
            )

    async def _redis_time_ms(self) -> int:
        sec, usec = await self._redis.time()
        return int(sec) * 1000 + int(usec) // 1000

    async def _renew_lock_once(self, owner: str) -> bool:
        """使用 ``WATCH + GET + MULTI + PEXPIRE`` 仅在自身仍持有锁时原子续期。"""
        pipe: Any = self._redis.pipeline()
        async with pipe:
            try:
                await pipe.watch(RECONCILER_LOCK_KEY)
                cur_owner = await pipe.get(RECONCILER_LOCK_KEY)
                if cur_owner != owner:
                    await pipe.unwatch()
                    return False
                pipe.multi()
                pipe.pexpire(RECONCILER_LOCK_KEY, self._lock_ttl_ms)
                res = await pipe.execute()
                return bool(res and res[0])
            except WatchError:
                return False

    async def _lock_renewal_loop(
        self,
        owner: str,
        lost_event: asyncio.Event,
        *,
        initial_expires_at: float | None = None,
    ) -> None:
        ttl_s = self._lock_ttl_ms / 1000.0
        expires_at = (
            initial_expires_at if initial_expires_at is not None else (self._timer() + ttl_s)
        )
        interval_s = max(0.05, ttl_s / 3.0)
        while not lost_event.is_set():
            try:
                await asyncio.sleep(interval_s)
                if await self._renew_lock_once(owner):
                    expires_at = self._timer() + ttl_s
                else:
                    logger.warning(
                        "Reconciler distributed lock lost during batch execution",
                        extra={"event": "reconciler_lock_lost", "owner": owner},
                    )
                    lost_event.set()
                    return
            except asyncio.CancelledError:
                raise
            except Exception:
                if self._timer() >= expires_at:
                    logger.warning(
                        "Reconciler distributed lock expired locally after renewal failures",
                        extra={"event": "reconciler_lock_lost", "owner": owner},
                        exc_info=True,
                    )
                    lost_event.set()
                    return
                logger.warning("Failed to renew reconciler lock", exc_info=True)

    async def reclaim_expired_reservations(
        self,
        *,
        abort_check: Callable[[], bool] | None = None,
    ) -> tuple[int, int, int]:
        """执行阶段 1：扫描并回收超期僵尸预占，返回 ``(扫描条数, 成功回收数, 退还微元总额)``。"""
        now_ms = await self._redis_time_ms()
        expired_ids: list[str] = [
            _to_text(member) async for member in self._iter_expired_inflight_members(now_ms)
        ]

        scanned = 0
        reclaimed = 0
        refunded_total = 0

        for req_id in expired_ids:
            if abort_check is not None and abort_check():
                break
            scanned += 1
            res_key = f"{RESERVATION_KEY_PREFIX}{req_id}"
            res_hash_raw: Any = await self._redis.hgetall(res_key)
            tid_str = _to_text(res_hash_raw.get("tenant_id") or "0")
            key_id_str = _to_text(res_hash_raw.get("api_key_id") or "0")

            raw_res: Any = await self._registry.run(
                QUOTA_RECLAIM_SCRIPT,
                keys=[
                    res_key,
                    f"{BALANCE_KEY_PREFIX}{tid_str}",
                    INFLIGHT_ZSET_KEY,
                    f"conc:tenant:{tid_str}",
                    f"rl:tpm:{key_id_str}",
                ],
                args=[req_id],
            )
            did_reclaim = int(raw_res[0])
            refunded_micros = int(raw_res[1])
            if did_reclaim == 1:
                reclaimed += 1
                refunded_total += refunded_micros
                logger.warning(
                    "Reclaimed expired zombie quota reservation (D5 full refund)",
                    extra={
                        "event": "reconciler_reclaim",
                        "request_id": req_id,
                        "tenant_id": _parse_positive_int(tid_str) or tid_str,
                        "api_key_id": _parse_positive_int(key_id_str) or key_id_str,
                        "refunded_micros": refunded_micros,
                    },
                )

        return scanned, reclaimed, refunded_total

    async def _iter_expired_inflight_members(self, now_ms: int) -> Any:
        members = await self._redis.zrangebyscore(INFLIGHT_ZSET_KEY, "-inf", now_ms)
        for member in members:
            yield member

    async def _scan_stream_snapshot(self) -> tuple[str, list[tuple[str, dict[str, Any]]]]:
        """获取 ``stream:billing_ledger`` 当前 ``last-generated-id`` 及截止该 ID 的全部消息快照。"""
        try:
            info: Any = await self._redis.xinfo_stream(BILLING_STREAM_KEY)
        except ResponseError as exc:
            if "no such key" in str(exc).lower():
                return "0-0", []
            raise

        last_gen_raw = info.get("last-generated-id") if isinstance(info, dict) else None
        last_stream_id = str(last_gen_raw) if last_gen_raw else "0-0"
        if last_stream_id in ("0-0", "0", ""):
            return "0-0", []

        entries: list[tuple[str, dict[str, Any]]] = []
        cursor = "-"
        while True:
            batch: Any = await self._redis.xrange(
                BILLING_STREAM_KEY,
                min=cursor,
                max=last_stream_id,
                count=_STREAM_SCAN_BATCH,
            )
            if not batch:
                break
            for sid, fields in batch:
                entries.append((str(sid), dict(fields) if fields else {}))
            if len(batch) < _STREAM_SCAN_BATCH:
                break
            last_batch_id = str(batch[-1][0])
            if last_batch_id == last_stream_id:
                break
            cursor = next_stream_id(last_batch_id)

        return last_stream_id, entries

    async def _scan_redis_balances(self) -> dict[int, int | None]:
        """扫描 ``quota:balance:*`` 并批量读取当前整数余额（存在但内容损坏记为 ``None``）。"""
        bal_entries: list[tuple[int, str]] = []
        async for raw_key in self._redis.scan_iter(
            match=f"{BALANCE_KEY_PREFIX}*",
            count=_KEY_SCAN_COUNT,
        ):
            key_str = _to_text(raw_key)
            suffix = key_str[len(BALANCE_KEY_PREFIX) :]
            tid = _parse_positive_int(suffix)
            if tid is not None:
                bal_entries.append((tid, key_str))

        if not bal_entries:
            return {}

        balances: dict[int, int | None] = {}
        for idx in range(0, len(bal_entries), _STREAM_SCAN_BATCH):
            chunk = bal_entries[idx : idx + _STREAM_SCAN_BATCH]
            async with self._redis.pipeline(transaction=False) as pipe:
                for _tid, key_str in chunk:
                    pipe.exists(key_str)
                    pipe.get(key_str)
                raw_results = await pipe.execute()
            for pair_idx, (tid, _key_str) in enumerate(chunk):
                exists_flag = bool(raw_results[pair_idx * 2])
                raw_val = raw_results[pair_idx * 2 + 1]
                if not exists_flag or raw_val is None:
                    continue
                balances[tid] = _parse_signed_int(_to_text(raw_val))
        return balances

    async def _scan_global_inflight_by_tenant(self) -> dict[int, int]:
        """基于 ``ZRANGE quota:inflight_zset 0 -1`` + 批量 ``HMGET`` 按租户汇总在途冻结额。"""
        zmembers = await self._redis.zrange(INFLIGHT_ZSET_KEY, 0, -1)
        if not zmembers:
            return {}

        res_keys = list(dict.fromkeys(f"{RESERVATION_KEY_PREFIX}{_to_text(m)}" for m in zmembers))
        totals: dict[int, int] = {}
        for idx in range(0, len(res_keys), _STREAM_SCAN_BATCH):
            chunk = res_keys[idx : idx + _STREAM_SCAN_BATCH]
            async with self._redis.pipeline(transaction=False) as pipe:
                for res_key in chunk:
                    pipe.hmget(res_key, "tenant_id", "max_freeze")
                rows = await pipe.execute()
            for hm in rows:
                if not hm or hm[0] is None:
                    continue
                tid = _parse_positive_int(_to_text(hm[0]))
                if tid is None:
                    continue
                totals.setdefault(tid, 0)
                mf = _parse_signed_int(_to_text(hm[1]) if hm[1] is not None else "0") or 0
                if mf > 0:
                    totals[tid] += mf
        return totals

    async def _scan_stream_consumes_by_tenant(self) -> dict[int, dict[str, int]]:
        """一次性读取 ``stream:billing_ledger`` 快照并按 ``tenant_id`` 分桶去重消费记录。"""
        _last_id, stream_entries = await self._scan_stream_snapshot()
        buckets: dict[int, dict[str, int]] = {}
        for sid, fields in stream_entries:
            try:
                parsed = parse_billing_message(sid, fields)
            except InvalidBillingMessageError:
                continue
            tenant_map = buckets.setdefault(parsed.tenant_id, {})
            if parsed.request_id not in tenant_map:
                tenant_map[parsed.request_id] = parsed.amount_micros
        return buckets

    async def discover_active_tenant_ids(self) -> set[int]:
        """枚举当前在 Redis（余额键、在途预占、账务流）或 MySQL 有余额/充值记录的活跃租户 ID。"""
        tenant_ids: set[int] = set()

        async for bal_key in self._redis.scan_iter(
            match=f"{BALANCE_KEY_PREFIX}*",
            count=_KEY_SCAN_COUNT,
        ):
            suffix = _to_text(bal_key)[len(BALANCE_KEY_PREFIX) :]
            tid = _parse_positive_int(suffix)
            if tid is not None:
                tenant_ids.add(tid)

        inflight_by_tid = await self._scan_global_inflight_by_tenant()
        tenant_ids.update(inflight_by_tid.keys())

        _last_id, stream_entries = await self._scan_stream_snapshot()
        for _sid, fields in stream_entries:
            tid = _parse_positive_int(
                str(fields.get("tenant_id")) if "tenant_id" in fields else None
            )
            if tid is not None:
                tenant_ids.add(tid)

        async with self._session_factory() as session:
            if hasattr(session, "scalars"):
                tenant_ids.update(
                    await BillingSinkRepository(session).list_active_funded_tenant_ids()
                )

        return tenant_ids

    async def collect_tenant_fingerprint(self, tenant_id: int) -> TenantRedisFingerprint:
        """采集指定租户在 Redis 侧的完整指纹与未裁剪 Stream 消费列表。"""
        tid_str = str(tenant_id)
        bal_key = f"{BALANCE_KEY_PREFIX}{tenant_id}"

        # 基于 quota:inflight_zset 收集候选 reservation 键集合（免除全库 SCAN quota:reservation:*）
        zmembers_initial = await self._redis.zrange(INFLIGHT_ZSET_KEY, 0, -1)
        ordered_candidates = sorted(
            {f"{RESERVATION_KEY_PREFIX}{_to_text(member)}" for member in zmembers_initial}
        )

        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.exists(bal_key)
            pipe.get(bal_key)
            pipe.zrange(INFLIGHT_ZSET_KEY, 0, -1)
            for res_key in ordered_candidates:
                pipe.hmget(res_key, "tenant_id", "max_freeze")
            pipe_results = await pipe.execute()

        has_balance = bool(pipe_results[0])
        raw_bal_obj = pipe_results[1]
        raw_balance = str(raw_bal_obj) if (has_balance and raw_bal_obj is not None) else ""
        current_balance = _parse_signed_int(raw_balance) if has_balance else None

        zmembers_at_snap = [str(m) for m in (pipe_results[2] or [])]
        hmget_results = pipe_results[3:]

        inflight_sum = 0
        inflight_count = 0
        matched_res_keys: list[str] = []
        inspected: set[str] = set()

        for res_key, hm in zip(ordered_candidates, hmget_results, strict=True):
            inspected.add(res_key)
            if not hm or hm[0] is None:
                continue
            if str(hm[0]) == tid_str:
                inflight_count += 1
                mf = _parse_signed_int(str(hm[1]) if hm[1] is not None else "0") or 0
                if mf > 0:
                    inflight_sum += mf
                matched_res_keys.append(res_key)

        # 若扫描与 MULTI 之间刚新增了 inflight_zset 成员，补读并纳入指纹（期间变化由 CAS 拦截）
        extra_keys = [
            f"{RESERVATION_KEY_PREFIX}{m}"
            for m in zmembers_at_snap
            if f"{RESERVATION_KEY_PREFIX}{m}" not in inspected
        ]
        for extra_key in extra_keys:
            inspected.add(extra_key)
            hm_extra: Any = await self._redis.hmget(extra_key, "tenant_id", "max_freeze")
            if hm_extra and hm_extra[0] is not None and _to_text(hm_extra[0]) == tid_str:
                inflight_count += 1
                mf = (
                    _parse_signed_int(_to_text(hm_extra[1]) if hm_extra[1] is not None else "0")
                    or 0
                )
                if mf > 0:
                    inflight_sum += mf
                matched_res_keys.append(extra_key)

        last_stream_id, stream_entries = await self._scan_stream_snapshot()
        stream_count_for_tid = 0
        dedup_consumes: dict[str, int] = {}
        for sid, fields in stream_entries:
            try:
                parsed = parse_billing_message(sid, fields)
            except InvalidBillingMessageError:
                continue
            if parsed.tenant_id != tenant_id:
                continue
            stream_count_for_tid += 1
            if parsed.request_id not in dedup_consumes:
                dedup_consumes[parsed.request_id] = parsed.amount_micros

        return TenantRedisFingerprint(
            tenant_id=tenant_id,
            has_balance_key=has_balance,
            raw_balance=raw_balance,
            current_balance=current_balance,
            inflight_sum=inflight_sum,
            inflight_count=inflight_count,
            reservation_keys=tuple(matched_res_keys),
            stream_count_for_tid=stream_count_for_tid,
            last_stream_id=last_stream_id,
            stream_consumes=tuple(dedup_consumes.items()),
        )

    async def reconcile_tenant(
        self,
        tenant_id: int,
        *,
        max_attempts: int = MAX_CAS_ATTEMPTS,
        abort_check: Callable[[], bool] | None = None,
    ) -> tuple[bool, int]:
        """核验并按需无锁乐观 CAS 修复单个租户的 Redis 余额与充值水位。

        返回 ``(repaired, cas_aborts)``。
        """
        cas_aborts = 0
        detected_drift = False
        tenant_max_abs_drift = 0
        self._last_tenant_drift = (False, 0)
        for attempt in range(1, max_attempts + 1):
            if abort_check is not None and abort_check():
                self._last_tenant_drift = (detected_drift, tenant_max_abs_drift)
                return False, cas_aborts

            fingerprint = await self.collect_tenant_fingerprint(tenant_id)

            stream_req_ids = [req_id for req_id, _ in fingerprint.stream_consumes]
            async with self._session_factory() as session:
                sink = BillingSinkRepository(session)
                snapshot = await sink.fetch_tenant_reconcile_snapshot(tenant_id, stream_req_ids)

            if snapshot is None:
                self._last_tenant_drift = (detected_drift, tenant_max_abs_drift)
                return False, cas_aborts

            unpersisted_stream_sum = sum(
                amount
                for req_id, amount in fingerprint.stream_consumes
                if req_id not in snapshot.persisted_request_ids
            )
            expected_balance = max(
                0,
                snapshot.mysql_balance_micros - unpersisted_stream_sum - fingerprint.inflight_sum,
            )

            if fingerprint.has_balance_key and fingerprint.current_balance == expected_balance:
                self._last_tenant_drift = (detected_drift, tenant_max_abs_drift)
                return False, cas_aborts

            cur_bal_for_diff = (
                fingerprint.current_balance
                if (fingerprint.has_balance_key and fingerprint.current_balance is not None)
                else 0
            )
            detected_drift = True
            tenant_max_abs_drift = max(
                tenant_max_abs_drift,
                abs(cur_bal_for_diff - expected_balance),
            )
            self._last_tenant_drift = (True, tenant_max_abs_drift)

            if self._on_before_cas_hook is not None:
                await self._on_before_cas_hook(attempt, fingerprint)

            if abort_check is not None and abort_check():
                return False, cas_aborts

            applied = int(
                await self._registry.run(
                    QUOTA_REPAIR_BALANCE_SCRIPT,
                    keys=[
                        f"{BALANCE_KEY_PREFIX}{tenant_id}",
                        f"{WATERMARK_KEY_PREFIX}{tenant_id}",
                        INFLIGHT_ZSET_KEY,
                        BILLING_STREAM_KEY,
                        *fingerprint.reservation_keys,
                    ],
                    args=[
                        str(tenant_id),
                        "1" if fingerprint.has_balance_key else "0",
                        fingerprint.raw_balance if fingerprint.has_balance_key else "",
                        str(fingerprint.inflight_sum),
                        str(fingerprint.inflight_count),
                        fingerprint.last_stream_id,
                        str(expected_balance),
                        str(snapshot.max_recharge_id),
                    ],
                )
            )
            if applied == 1:
                logger.warning(
                    "Reconciler repaired Redis quota balance drift",
                    extra={
                        "event": "reconciler_drift_repaired",
                        "tenant_id": tenant_id,
                        "previous_balance_micros": fingerprint.current_balance,
                        "had_balance_key": fingerprint.has_balance_key,
                        "expected_balance_micros": expected_balance,
                        "mysql_balance_micros": snapshot.mysql_balance_micros,
                        "unpersisted_stream_micros": unpersisted_stream_sum,
                        "inflight_micros": fingerprint.inflight_sum,
                        "max_recharge_id": snapshot.max_recharge_id,
                    },
                )
                return True, cas_aborts

            cas_aborts += 1
            logger.info(
                "Reconciler optimistic CAS aborted due to concurrent mutation; retrying",
                extra={
                    "event": "reconciler_cas_retry",
                    "tenant_id": tenant_id,
                    "attempt": attempt,
                    "max_attempts": max_attempts,
                },
            )

        return False, cas_aborts

    async def run_once(self, *, stop_event: asyncio.Event | None = None) -> ReconcileRunStats:
        """在全局互斥锁保护下执行一轮完整的阶段 1（僵尸回收）+ 阶段 2（不变式对账修复）。"""
        owner = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex}"
        acquired = await acquire_lock(self._redis, RECONCILER_LOCK_KEY, owner, self._lock_ttl_ms)
        if not acquired:
            return ReconcileRunStats(lock_acquired=False)

        initial_expires_at = self._timer() + self._lock_ttl_ms / 1000.0
        stats = ReconcileRunStats(lock_acquired=True)
        lock_lost = asyncio.Event()
        renew_task = asyncio.create_task(
            self._lock_renewal_loop(owner, lock_lost, initial_expires_at=initial_expires_at)
        )

        def _should_abort() -> bool:
            return lock_lost.is_set() or (stop_event is not None and stop_event.is_set())

        try:
            if self._on_inside_lock_hook is not None:
                await self._on_inside_lock_hook()

            scanned, reclaimed, refunded = await self.reclaim_expired_reservations(
                abort_check=_should_abort
            )
            stats.expired_scanned = scanned
            stats.reservations_reclaimed = reclaimed
            stats.refunded_micros_total = refunded

            if _should_abort():
                if not lock_lost.is_set():
                    await self._publish_metrics(stats)
                return stats

            # 阶段 2 批量初筛：读取全局余额、在途预占（ZRANGE）与账务流快照，免除逐租户全库 SCAN
            redis_balances = await self._scan_redis_balances()
            inflight_by_tid = await self._scan_global_inflight_by_tenant()
            stream_by_tid = await self._scan_stream_consumes_by_tenant()

            if _should_abort():
                if not lock_lost.is_set():
                    await self._publish_metrics(stats)
                return stats

            redis_discovered_tids = set(redis_balances) | set(inflight_by_tid) | set(stream_by_tid)
            all_stream_req_ids = [
                req_id for req_map in stream_by_tid.values() for req_id in req_map
            ]

            async with self._session_factory() as session:
                sink = BillingSinkRepository(session)
                snapshots = await sink.fetch_tenants_reconcile_snapshots(
                    redis_discovered_tids,
                    all_stream_req_ids,
                    include_recharge_watermarks=False,
                    discover_funded_active_tenants=True,
                )

            tenant_ids = sorted(redis_discovered_tids | set(snapshots))
            for tid in tenant_ids:
                if _should_abort():
                    break
                stats.tenants_checked += 1
                snap = snapshots.get(tid)
                if snap is None:
                    continue

                prelim_unpersisted = sum(
                    amt
                    for req_id, amt in stream_by_tid.get(tid, {}).items()
                    if req_id not in snap.persisted_request_ids
                )
                prelim_inflight = inflight_by_tid.get(tid, 0)
                prelim_expected = max(
                    0,
                    snap.mysql_balance_micros - prelim_unpersisted - prelim_inflight,
                )
                prelim_cur_bal = redis_balances.get(tid)
                if (
                    tid in redis_balances
                    and prelim_cur_bal is not None
                    and prelim_cur_bal == prelim_expected
                ):
                    continue

                prelim_abs_drift = abs(
                    (prelim_cur_bal if prelim_cur_bal is not None else 0) - prelim_expected
                )
                self._last_tenant_drift = None
                repaired, aborts = await self.reconcile_tenant(
                    tid,
                    abort_check=_should_abort,
                )
                stats.cas_aborts += aborts
                if repaired:
                    stats.tenants_repaired += 1

                if self._last_tenant_drift is not None:
                    was_detected, exact_abs_drift = self._last_tenant_drift
                else:
                    was_detected, exact_abs_drift = True, prelim_abs_drift

                if was_detected:
                    stats.drift_detected_count += 1
                    stats.max_abs_drift_micros = max(
                        stats.max_abs_drift_micros,
                        exact_abs_drift,
                    )

            if not lock_lost.is_set():
                await self._publish_metrics(stats)
            return stats
        finally:
            renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renew_task
            if not lock_lost.is_set():
                with contextlib.suppress(Exception):
                    await release_lock(self._registry, RECONCILER_LOCK_KEY, owner)

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        """按 ``reconciler_interval_seconds`` 周期性执行对账与僵尸预占回收，支持优雅停机。"""
        stopper = stop_event if stop_event is not None else asyncio.Event()
        interval_s = float(self._settings.reconciler_interval_seconds)

        while not stopper.is_set():
            try:
                await self.run_once(stop_event=stopper)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unexpected error during Reconciler.run_once")

            try:
                await asyncio.wait_for(stopper.wait(), timeout=interval_s)
            except TimeoutError:
                continue


__all__ = [
    "BALANCE_KEY_PREFIX",
    "INFLIGHT_ZSET_KEY",
    "MAX_CAS_ATTEMPTS",
    "QUOTA_RECLAIM_SCRIPT",
    "QUOTA_REPAIR_BALANCE_SCRIPT",
    "RECONCILER_LOCK_KEY",
    "RECONCILER_METRICS_KEY",
    "RESERVATION_KEY_PREFIX",
    "WATERMARK_KEY_PREFIX",
    "ReconcileRunStats",
    "Reconciler",
    "TenantRedisFingerprint",
]
