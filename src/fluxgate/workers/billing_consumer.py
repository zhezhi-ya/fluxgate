"""异步账务 Stream 消费者 Worker（对应 DEV_SPEC 6.3 第 6 条 / 6.10.3 / 6.10.4 / 7.2）。

核心职责：
1. 幂等创建消费者组 ``fluxgate_billing``（``XGROUP CREATE ... 0 MKSTREAM``）。
2. 启动时通过 ``XAUTOCLAIM`` 游标循环扫空空闲 ``>= billing_claim_idle_ms`` 的遗留消息；
   运行期每隔 ``billing_autoclaim_interval_seconds`` 定期接管，主循环阻塞 ``XREADGROUP``。
3. 毒丸消息（字段缺失/格式非法/租户不存在/算术越界）立即转入 ``stream:billing_dlq`` 并 ``XACK``；
   瞬时数据库故障结合 ``XPENDING`` 的 ``times_delivered`` 与本地重试计数，未达上限保留在 PEL，
   达到 ``billing_max_deliveries`` 时写入 ``stream:billing_dlq`` 并 ``XACK``。
4. 定期基于 ``XINFO GROUPS`` + ``XPENDING`` 原子快照计算安全边界执行精确 ``XTRIM MINID``
   （严禁 ``MAXLEN ~``），确保未消费与未 ACK 消息 100% 零误删。
"""

import asyncio
import logging
import os
import socket
import time
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import Settings, get_settings
from fluxgate.storage.mysql.repositories.billing_sink import (
    CONSUME_REQUEST_ID_PREFIX,
    MAX_LEDGER_REQUEST_ID_LEN,
    MYSQL_BIGINT_MAX,
    BillingSinkRepository,
    UnrecoverableBillingError,
)

logger = logging.getLogger(__name__)

BILLING_STREAM_KEY: Final[str] = "stream:billing_ledger"
BILLING_GROUP_NAME: Final[str] = "fluxgate_billing"
BILLING_DLQ_STREAM_KEY: Final[str] = "stream:billing_dlq"

_MAX_LOCAL_ATTEMPT_TRACKING: Final[int] = 10_000
_MAX_STREAM_SEQ: Final[int] = (1 << 64) - 1
_DEFAULT_BLOCK_SENTINEL: Final[object] = object()


class InvalidBillingMessageError(UnrecoverableBillingError):
    """``stream:billing_ledger`` 消息字段缺失或格式非法（毒丸消息）。"""

    reason_code = "invalid_message"


@dataclass(frozen=True, slots=True)
class ParsedBillingMessage:
    """通过严格格式校验的账务消费消息。"""

    stream_id: str
    request_id: str
    tenant_id: int
    amount_micros: int
    raw_fields: dict[str, str]


@dataclass(slots=True)
class ConsumerBatchStats:
    """单轮 ``XREADGROUP`` 或 ``XAUTOCLAIM`` 处理统计。"""

    fetched: int = 0
    persisted: int = 0
    deduplicated: int = 0
    retried: int = 0
    routed_to_dlq: int = 0


def _parse_strict_positive_bigint(raw: str | None, *, field_name: str) -> int:
    if raw is None or not isinstance(raw, str) or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidBillingMessageError(
            f"Field {field_name!r} must be a positive ASCII integer string",
            reason_code=f"invalid_{field_name}",
        )
    value = int(raw, 10)
    if value <= 0 or value > MYSQL_BIGINT_MAX:
        raise InvalidBillingMessageError(
            f"Field {field_name!r} out of range (1..{MYSQL_BIGINT_MAX})",
            reason_code=f"invalid_{field_name}",
        )
    return value


def _to_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def parse_billing_message(
    stream_id: str,
    fields: Mapping[Any, Any] | None,
) -> ParsedBillingMessage:
    """校验并解析 ``stream:billing_ledger`` 消息（用于消费者与对账器共享一致口径）。"""
    if fields is None or not isinstance(fields, Mapping) or not fields:
        raise InvalidBillingMessageError(
            "Billing stream message has empty or non-mapping fields",
            reason_code="empty_fields",
        )

    normalized: dict[str, str] = {_to_text(k): _to_text(v) for k, v in fields.items()}

    request_id = normalized.get("request_id")
    if (
        request_id is None
        or not request_id.startswith(CONSUME_REQUEST_ID_PREFIX)
        or len(request_id) <= len(CONSUME_REQUEST_ID_PREFIX)
        or len(request_id) > MAX_LEDGER_REQUEST_ID_LEN
        or "\x00" in request_id
    ):
        raise InvalidBillingMessageError(
            "Field 'request_id' must be a non-empty 'consume:<id>' string (<=191 chars)",
            reason_code="invalid_request_id",
        )
    suffix = request_id[len(CONSUME_REQUEST_ID_PREFIX) :]
    if not suffix or suffix != suffix.strip():
        raise InvalidBillingMessageError(
            "Field 'request_id' suffix after 'consume:' must not be blank or padded",
            reason_code="invalid_request_id",
        )

    tenant_id = _parse_strict_positive_bigint(normalized.get("tenant_id"), field_name="tenant_id")
    amount_micros = _parse_strict_positive_bigint(
        normalized.get("amount_micros"),
        field_name="amount_micros",
    )

    return ParsedBillingMessage(
        stream_id=stream_id,
        request_id=request_id,
        tenant_id=tenant_id,
        amount_micros=amount_micros,
        raw_fields=normalized,
    )


def parse_stream_id(raw_id: str | None) -> tuple[int, int] | None:
    """解析 Redis Stream 条目 ID ``<ms>-<seq>``；非法格式返回 ``None``。"""
    if not raw_id or not isinstance(raw_id, str) or "-" not in raw_id:
        return None
    ms_part, sep, seq_part = raw_id.partition("-")
    if not sep or not ms_part.isascii() or not seq_part.isascii():
        return None
    if not ms_part.isdigit() or not seq_part.isdigit():
        return None
    ms = int(ms_part, 10)
    seq = int(seq_part, 10)
    if ms < 0 or seq < 0 or ms > _MAX_STREAM_SEQ or seq > _MAX_STREAM_SEQ:
        return None
    return ms, seq


def next_stream_id(raw_id: str) -> str:
    """返回严格大于 ``raw_id`` 的紧邻最小合法 Stream ID（用于精确 ``XTRIM MINID`` 或分页游标）。"""
    parsed = parse_stream_id(raw_id)
    if parsed is None:
        raise ValueError(f"Invalid Redis stream ID: {raw_id!r}")
    ms, seq = parsed
    if seq < _MAX_STREAM_SEQ:
        return f"{ms}-{seq + 1}"
    return f"{ms + 1}-0"


def compute_safe_trim_minid(
    *,
    last_delivered_id: str | None,
    pending_count: int,
    min_pending_id: str | None,
) -> str | None:
    """根据消费者组状态计算精确安全裁剪边界 ``min_safe_id``（传给 ``XTRIM MINID =``）。

    ``XTRIM stream MINID = threshold`` 仅移除 ID 严格小于 ``threshold`` 的条目：
    - 当 ``pending_count > 0`` 时：取 ``min_safe_id = min_pending_id``，仅裁剪严格小于最小
      未 ACK 消息的历史已确认消息，``min_pending_id`` 及其后消息 100% 保留。
    - 当 ``pending_count == 0`` 且 ``last_delivered_id != "0-0"`` 时：取紧邻下一 ID
      ``next_stream_id(last_delivered_id)``，清空已确认历史并 100% 保留未读新消息。
    """
    if pending_count < 0:
        return None

    if pending_count > 0:
        parsed_min = parse_stream_id(min_pending_id)
        if parsed_min is None or parsed_min == (0, 0):
            return None
        return f"{parsed_min[0]}-{parsed_min[1]}"

    parsed_last = parse_stream_id(last_delivered_id)
    if parsed_last is None or parsed_last == (0, 0):
        return None
    return next_stream_id(f"{parsed_last[0]}-{parsed_last[1]}")


def default_consumer_name() -> str:
    """生成进程实例唯一的默认消费者名。"""
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


class BillingConsumer:
    """``stream:billing_ledger`` 异步落库消费者。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        redis: Redis,
        settings: Settings | None = None,
        *,
        stream_redis: Redis | None = None,
        consumer_name: str | None = None,
        trim_every_batches: int = 10,
        on_after_read_hook: Callable[[str, dict[str, str]], Awaitable[None]] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis
        self._stream_redis = stream_redis if stream_redis is not None else redis
        self._settings = settings if settings is not None else get_settings()
        self._consumer_name = consumer_name or default_consumer_name()
        self._trim_every_batches = max(1, trim_every_batches)
        self._on_after_read_hook = on_after_read_hook
        self._attempt_counts: OrderedDict[str, int] = OrderedDict()

    @property
    def consumer_name(self) -> str:
        """当前消费者实例名。"""
        return self._consumer_name

    def _record_local_attempt(self, stream_id: str, count: int) -> None:
        self._attempt_counts[stream_id] = count
        self._attempt_counts.move_to_end(stream_id)
        while len(self._attempt_counts) > _MAX_LOCAL_ATTEMPT_TRACKING:
            self._attempt_counts.popitem(last=False)

    async def _redis_time_ms(self) -> int:
        try:
            sec, usec = await self._redis.time()
            return int(sec) * 1000 + int(usec) // 1000
        except Exception:
            return int(time.time() * 1000)

    async def _get_redis_deliveries(self, stream_id: str) -> int:
        try:
            entries: Any = await self._redis.xpending_range(
                BILLING_STREAM_KEY,
                BILLING_GROUP_NAME,
                min=stream_id,
                max=stream_id,
                count=1,
            )
            if entries and isinstance(entries, list):
                first = entries[0]
                if isinstance(first, Mapping) and "times_delivered" in first:
                    return max(1, int(first["times_delivered"]))
        except Exception:
            logger.debug(
                "Failed to query XPENDING delivery count for stream_id=%s",
                stream_id,
                exc_info=True,
            )
        return 1

    async def ensure_group(self) -> None:
        """幂等初始化消费者组 ``fluxgate_billing``（忽略 ``BUSYGROUP``）。"""
        try:
            await self._redis.xgroup_create(
                BILLING_STREAM_KEY,
                BILLING_GROUP_NAME,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _route_to_dlq(
        self,
        stream_id: str,
        raw_fields: Mapping[Any, Any] | None,
        *,
        deliveries: int,
        error_reason: str,
    ) -> None:
        """将消息写入 ``stream:billing_dlq``，成功后 ``XACK`` 原消息并记录结构化错误日志。"""
        failed_at_ms = await self._redis_time_ms()
        dlq_payload: dict[str, str] = {}
        if raw_fields and isinstance(raw_fields, Mapping):
            for key, value in raw_fields.items():
                dlq_payload[_to_text(key)] = _to_text(value)

        dlq_payload["original_stream_id"] = stream_id
        dlq_payload["deliveries"] = str(deliveries)
        dlq_payload["error_reason"] = error_reason
        dlq_payload["failed_at_ms"] = str(failed_at_ms)

        await self._redis.xadd(BILLING_DLQ_STREAM_KEY, dlq_payload)  # type: ignore[arg-type]
        await self._redis.xack(BILLING_STREAM_KEY, BILLING_GROUP_NAME, stream_id)
        self._attempt_counts.pop(stream_id, None)

        req_id = dlq_payload.get("request_id")
        tid = dlq_payload.get("tenant_id")
        logger.error(
            "Billing message routed to DLQ",
            extra={
                "event": "billing_dlq_routed",
                "original_stream_id": stream_id,
                "request_id": req_id,
                "tenant_id": tid,
                "deliveries": deliveries,
                "error_reason": error_reason,
            },
        )

    async def process_entry(
        self,
        stream_id: str,
        raw_fields: Mapping[Any, Any] | None,
    ) -> str:
        """处理单条 Stream 消息，返回处理结果标签（persisted / deduplicated / retried / dlq）。"""
        if self._on_after_read_hook is not None:
            normalized_hook_fields = (
                {_to_text(k): _to_text(v) for k, v in raw_fields.items()}
                if isinstance(raw_fields, Mapping)
                else {}
            )
            await self._on_after_read_hook(stream_id, normalized_hook_fields)

        try:
            msg = parse_billing_message(stream_id, raw_fields)
        except InvalidBillingMessageError as exc:
            deliveries = max(await self._get_redis_deliveries(stream_id), 1)
            await self._route_to_dlq(
                stream_id,
                raw_fields,
                deliveries=deliveries,
                error_reason=f"{exc.reason_code}: {exc}",
            )
            return "dlq"

        try:
            async with self._session_factory() as session:
                sink = BillingSinkRepository(session)
                sink_result = await sink.apply_consume(
                    request_id=msg.request_id,
                    tenant_id=msg.tenant_id,
                    amount_micros=msg.amount_micros,
                )
        except UnrecoverableBillingError as exc:
            deliveries = max(await self._get_redis_deliveries(stream_id), 1)
            await self._route_to_dlq(
                stream_id,
                msg.raw_fields,
                deliveries=deliveries,
                error_reason=f"{exc.reason_code}: {exc}",
            )
            return "dlq"
        except Exception as exc:
            redis_deliveries = await self._get_redis_deliveries(stream_id)
            prev_local = self._attempt_counts.get(stream_id, 0)
            deliveries = max(redis_deliveries, prev_local + 1)
            self._record_local_attempt(stream_id, deliveries)

            if deliveries >= self._settings.billing_max_deliveries:
                await self._route_to_dlq(
                    stream_id,
                    msg.raw_fields,
                    deliveries=deliveries,
                    error_reason=f"max_deliveries_exceeded:{type(exc).__name__}",
                )
                return "dlq"

            logger.warning(
                "Transient DB error while persisting billing message; keeping in PEL for retry",
                extra={
                    "event": "billing_consume_retry",
                    "stream_id": stream_id,
                    "request_id": msg.request_id,
                    "tenant_id": msg.tenant_id,
                    "deliveries": deliveries,
                    "max_deliveries": self._settings.billing_max_deliveries,
                    "error_type": type(exc).__name__,
                },
            )
            return "retried"

        await self._redis.xack(BILLING_STREAM_KEY, BILLING_GROUP_NAME, stream_id)
        self._attempt_counts.pop(stream_id, None)
        return "deduplicated" if sink_result.already_processed else "persisted"

    def _record_outcome(self, stats: ConsumerBatchStats, outcome: str) -> None:
        stats.fetched += 1
        if outcome == "persisted":
            stats.persisted += 1
        elif outcome == "deduplicated":
            stats.deduplicated += 1
        elif outcome == "retried":
            stats.retried += 1
        elif outcome == "dlq":
            stats.routed_to_dlq += 1

    async def reclaim_pending(
        self,
        *,
        stop_event: asyncio.Event | None = None,
    ) -> ConsumerBatchStats:
        """通过 ``XAUTOCLAIM`` 游标循环接管并处理所有超期未确认的 Pending 消息。"""
        stats = ConsumerBatchStats()
        cursor = "0-0"
        batch_size = self._settings.billing_stream_batch_size
        min_idle_ms = self._settings.billing_claim_idle_ms

        while stop_event is None or not stop_event.is_set():
            try:
                claimed_raw: Any = await self._redis.xautoclaim(
                    BILLING_STREAM_KEY,
                    BILLING_GROUP_NAME,
                    self._consumer_name,
                    min_idle_time=min_idle_ms,
                    start_id=cursor,
                    count=batch_size,
                )
            except ResponseError as exc:
                if "NOGROUP" in str(exc):
                    await self.ensure_group()
                    break
                raise

            if not claimed_raw or len(claimed_raw) < 2:
                break

            next_cursor = _to_text(claimed_raw[0]) if claimed_raw[0] is not None else "0-0"
            entries = claimed_raw[1] or []
            deleted_ids = (
                [_to_text(x) for x in claimed_raw[2] if x is not None]
                if len(claimed_raw) >= 3 and claimed_raw[2]
                else []
            )
            if deleted_ids:
                logger.error(
                    "XAUTOCLAIM detected deleted stream entries still pending in PEL",
                    extra={
                        "event": "billing_pel_entries_deleted",
                        "deleted_ids": [str(x) for x in deleted_ids],
                    },
                )

            for item in entries:
                if stop_event is not None and stop_event.is_set():
                    break
                if not item or len(item) < 2 or item[0] is None:
                    continue
                stream_id = _to_text(item[0]).strip()
                if not stream_id or stream_id == "None":
                    continue
                fields = item[1]
                if fields is None:
                    if parse_stream_id(stream_id) is not None and stream_id != "0-0":
                        # 条目在底层已被删除时直接 XACK 清理 PEL 幽灵项
                        await self._redis.xack(BILLING_STREAM_KEY, BILLING_GROUP_NAME, stream_id)
                    continue
                outcome = await self.process_entry(stream_id, fields)
                self._record_outcome(stats, outcome)

            if next_cursor in ("0-0", "0", "") or next_cursor == cursor:
                break
            cursor = next_cursor

        return stats

    async def read_and_process_once(
        self,
        *,
        block_ms: int | None | object = _DEFAULT_BLOCK_SENTINEL,
        stop_event: asyncio.Event | None = None,
    ) -> ConsumerBatchStats:
        """执行单轮 ``XREADGROUP ... >`` 拉取并处理新消息。"""
        stats = ConsumerBatchStats()
        effective_block: int | None = (
            self._settings.billing_block_ms
            if block_ms is _DEFAULT_BLOCK_SENTINEL
            else (int(block_ms) if isinstance(block_ms, int) else None)
        )

        try:
            response: Any = await self._stream_redis.xreadgroup(
                groupname=BILLING_GROUP_NAME,
                consumername=self._consumer_name,
                streams={BILLING_STREAM_KEY: ">"},
                count=self._settings.billing_stream_batch_size,
                block=effective_block,
            )
        except RedisTimeoutError:
            logger.debug("XREADGROUP socket read timed out; continuing consumer loop")
            return stats
        except ResponseError as exc:
            if "NOGROUP" in str(exc):
                await self.ensure_group()
                return stats
            raise

        if not response:
            return stats

        for _stream_name, entries in response:
            for stream_id_raw, fields in entries:
                if stop_event is not None and stop_event.is_set():
                    break
                outcome = await self.process_entry(str(stream_id_raw), fields)
                self._record_outcome(stats, outcome)

        return stats

    async def trim_stream(self) -> int:
        """在原子事务内读取消费者组进度与最小 Pending ID，执行精确 ``XTRIM MINID =`` 裁剪。"""
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.xinfo_groups(BILLING_STREAM_KEY)
                pipe.xpending(BILLING_STREAM_KEY, BILLING_GROUP_NAME)
                groups_info, pending_summary = await pipe.execute()
        except ResponseError as exc:
            msg = str(exc)
            if "no such key" in msg.lower() or "NOGROUP" in msg:
                return 0
            raise

        target_group: Mapping[str, Any] | None = None
        if isinstance(groups_info, list):
            for group in groups_info:
                if isinstance(group, Mapping) and group.get("name") == BILLING_GROUP_NAME:
                    target_group = group
                    break
        if target_group is None or not isinstance(pending_summary, Mapping):
            return 0

        last_delivered_raw = target_group.get("last-delivered-id")
        last_delivered_id = str(last_delivered_raw) if last_delivered_raw is not None else None
        pending_count = int(pending_summary.get("pending", 0) or 0)
        min_pending_raw = pending_summary.get("min")
        min_pending_id = str(min_pending_raw) if min_pending_raw is not None else None

        min_safe_id = compute_safe_trim_minid(
            last_delivered_id=last_delivered_id,
            pending_count=pending_count,
            min_pending_id=min_pending_id,
        )
        if min_safe_id is None:
            return 0

        trimmed = await self._redis.xtrim(
            BILLING_STREAM_KEY,
            minid=min_safe_id,
            approximate=False,
        )
        return int(trimmed)

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        """常驻运行异步账务消费循环，收到 ``stop_event`` 后完成当前单条事务并优雅退出。"""
        stopper = stop_event if stop_event is not None else asyncio.Event()
        await self.ensure_group()

        # 启动即执行一轮完整 XAUTOCLAIM 接管遗留消息，并做一次安全裁剪
        await self.reclaim_pending(stop_event=stopper)
        await self.trim_stream()

        autoclaim_interval = float(self._settings.billing_autoclaim_interval_seconds)
        last_autoclaim = time.monotonic()
        batches_since_trim = 0

        while not stopper.is_set():
            try:
                now_mono = time.monotonic()
                if now_mono - last_autoclaim >= autoclaim_interval:
                    await self.reclaim_pending(stop_event=stopper)
                    await self.trim_stream()
                    last_autoclaim = time.monotonic()
                    batches_since_trim = 0
                    if stopper.is_set():
                        break

                stats = await self.read_and_process_once(stop_event=stopper)
                if stats.fetched > 0:
                    batches_since_trim += 1
                    if batches_since_trim >= self._trim_every_batches:
                        await self.trim_stream()
                        batches_since_trim = 0
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unexpected error in BillingConsumer loop; backing off briefly")
                try:
                    await asyncio.wait_for(stopper.wait(), timeout=1.0)
                except TimeoutError:
                    continue


__all__ = [
    "BILLING_DLQ_STREAM_KEY",
    "BILLING_GROUP_NAME",
    "BILLING_STREAM_KEY",
    "BillingConsumer",
    "ConsumerBatchStats",
    "InvalidBillingMessageError",
    "ParsedBillingMessage",
    "compute_safe_trim_minid",
    "default_consumer_name",
    "next_stream_id",
    "parse_billing_message",
    "parse_stream_id",
]
