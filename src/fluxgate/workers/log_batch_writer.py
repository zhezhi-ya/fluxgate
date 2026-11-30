"""请求审计日志异步攒批落库 Worker（对应 DEV_SPEC 6.5、6.10.3、6.11.3、6.11.5、7.2）。

核心职责：
1. 消费 ``stream:request_logs``，幂等初始化消费者组 ``fluxgate_request_logs``
   （``XGROUP CREATE stream:request_logs fluxgate_request_logs 0 MKSTREAM``）。
2. 启动时及运行期每隔 ``log_writer_autoclaim_interval_seconds`` 执行完整游标循环的
   ``XAUTOCLAIM``（空闲阈值 ``log_writer_claim_idle_ms``，不在空页提前中断），接管孤儿消息。
3. 严格执行 17 字段 -> ``request_logs`` 15 个非自增列映射，单条毒丸消息在解析阶段立即剔除、
   记录脱敏 ``WARNING``（``event=log_message_malformed``）并单独 ``XACK``，绝不连累同批合法日志。
4. 内存攒批满 ``log_writer_batch_size`` 条或首条等待达 ``log_writer_flush_interval_ms`` 时，
   执行单条多值 ``Bulk Insert`` 并在提交成功后一次性 ``XACK``；瞬时 DB 故障保留在 PEL 待重试，
   达到 ``log_writer_max_deliveries`` 仍失败时告警 ``log_batch_dropped`` 并 ``XACK`` 释放 PEL。
5. 收到 ``stop_event`` 优雅停机退出前强制排空内存残余缓冲落库并 ``XACK``。
"""

import asyncio
import logging
import math
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import Settings, get_settings
from fluxgate.storage.mysql.models import UsageSource
from fluxgate.storage.mysql.repositories.billing_sink import MYSQL_BIGINT_MAX
from fluxgate.storage.mysql.repositories.request_logs import (
    RequestLogInsertRow,
    RequestLogRepository,
)
from fluxgate.workers.billing_consumer import default_consumer_name, parse_stream_id

logger = logging.getLogger(__name__)

LOG_STREAM_KEY: Final[str] = "stream:request_logs"
LOG_GROUP_NAME: Final[str] = "fluxgate_request_logs"

MYSQL_INT_MAX: Final[int] = 2_147_483_647
MAX_LOG_REQUEST_ID_LEN: Final[int] = 191
MAX_LOG_MODEL_LEN: Final[int] = 128
# MySQL DATETIME(6) 上界为 9999-12-31 23:59:59.999999 UTC（毫秒级最大 253_402_300_799_999）
_MAX_MYSQL_DATETIME_MS: Final[int] = 253_402_300_799_999
_EPOCH_UTC: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)

_VALID_USAGE_SOURCES: Final[frozenset[str]] = frozenset(member.value for member in UsageSource)
_MAX_LOCAL_ATTEMPT_TRACKING: Final[int] = 20_000
_DEFAULT_BLOCK_SENTINEL: Final[object] = object()


class InvalidLogMessageError(Exception):
    """``stream:request_logs`` 单条消息字段缺失或格式畸形（毒丸消息，不含敏感原文）。"""

    def __init__(self, message: str, *, reason_code: str = "invalid_log_message") -> None:
        super().__init__(message)
        self.reason_code = reason_code


@dataclass(frozen=True, slots=True)
class BufferedLogEntry:
    """内存待刷盘批次中的单条已校验日志项。"""

    stream_id: str
    row: RequestLogInsertRow
    enqueued_mono: float


@dataclass(slots=True)
class LogWriterBatchStats:
    """``LogBatchWriter`` 单轮拉取/接管/刷盘统计。"""

    fetched: int = 0
    buffered: int = 0
    persisted: int = 0
    flushed_batches: int = 0
    malformed_dropped: int = 0
    retried: int = 0
    dropped: int = 0


def _to_optional_text(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, bool):
        return None
    return str(value)


def _to_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _parse_strict_positive_bigint(raw: str | None, *, field_name: str) -> int:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidLogMessageError(
            f"Field {field_name!r} must be a positive ASCII integer string",
            reason_code=f"invalid_{field_name}",
        )
    val = int(raw, 10)
    if val <= 0 or val > MYSQL_BIGINT_MAX:
        raise InvalidLogMessageError(
            f"Field {field_name!r} out of positive BIGINT range",
            reason_code=f"invalid_{field_name}",
        )
    return val


def _parse_optional_positive_bigint(raw: str | None, *, field_name: str) -> int | None:
    if raw is None or raw == "":
        return None
    return _parse_strict_positive_bigint(raw, field_name=field_name)


def _parse_non_negative_bigint(raw: str | None, *, field_name: str) -> int:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidLogMessageError(
            f"Field {field_name!r} must be a non-negative ASCII integer string",
            reason_code=f"invalid_{field_name}",
        )
    val = int(raw, 10)
    if val < 0 or val > MYSQL_BIGINT_MAX:
        raise InvalidLogMessageError(
            f"Field {field_name!r} out of non-negative BIGINT range",
            reason_code=f"invalid_{field_name}",
        )
    return val


def _parse_clamped_non_negative_int(raw: str | None, *, field_name: str) -> int:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidLogMessageError(
            f"Field {field_name!r} must be a non-negative ASCII integer string",
            reason_code=f"invalid_{field_name}",
        )
    val = int(raw, 10)
    return min(val, MYSQL_INT_MAX)


def _parse_optional_clamped_non_negative_int(raw: str | None, *, field_name: str) -> int | None:
    if raw is None or raw == "":
        return None
    return _parse_clamped_non_negative_int(raw, field_name=field_name)


def _parse_status_code(raw: str | None) -> int:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidLogMessageError(
            "Field 'status_code' must be an HTTP status integer string",
            reason_code="invalid_status_code",
        )
    code = int(raw, 10)
    if code < 100 or code > 599:
        raise InvalidLogMessageError(
            "Field 'status_code' must be between 100 and 599",
            reason_code="invalid_status_code",
        )
    return code


def _parse_created_at_utc(raw: str | None) -> datetime:
    if raw is None or not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidLogMessageError(
            "Field 'created_at_ms' must be a non-negative epoch millisecond string",
            reason_code="invalid_created_at_ms",
        )
    ms = int(raw, 10)
    if ms < 0 or ms > _MAX_MYSQL_DATETIME_MS:
        raise InvalidLogMessageError(
            "Field 'created_at_ms' out of MySQL DATETIME(6) UTC range",
            reason_code="invalid_created_at_ms",
        )
    return _EPOCH_UTC + timedelta(milliseconds=ms)


def parse_request_log_message(
    _stream_id: str,
    fields: Mapping[Any, Any] | None,
) -> RequestLogInsertRow:
    """将 ``stream:request_logs`` 17 字段消息精确解析并映射为 ``request_logs`` 15 列字典。

    严格剔除表内不存在的 ``internal_request_id`` 与 ``outcome``，并处理空串转 ``None``、
    ``is_stream == "1"`` 布尔转换、``INT`` 溢出钳制及 ``created_at_ms`` UTC 微秒还原。
    """
    if fields is None or not isinstance(fields, Mapping) or not fields:
        raise InvalidLogMessageError(
            "Request log stream message has empty or non-mapping fields",
            reason_code="empty_fields",
        )

    normalized: dict[str, str | None] = {}
    for raw_k, raw_v in fields.items():
        if raw_k is None:
            continue
        normalized[_to_text(raw_k)] = _to_optional_text(raw_v)

    raw_request_id = normalized.get("request_id")
    raw_internal_id = normalized.get("internal_request_id")
    chosen_req_id = (
        raw_request_id
        if (raw_request_id is not None and raw_request_id.strip())
        else raw_internal_id
    )
    if chosen_req_id is None or not chosen_req_id.strip() or "\x00" in chosen_req_id:
        raise InvalidLogMessageError(
            "Field 'request_id' (and fallback 'internal_request_id') must be non-empty without NUL",
            reason_code="invalid_request_id",
        )
    request_id = chosen_req_id[:MAX_LOG_REQUEST_ID_LEN]
    if not request_id.strip():
        raise InvalidLogMessageError(
            "Field 'request_id' is blank after truncation",
            reason_code="invalid_request_id",
        )

    tenant_id = _parse_strict_positive_bigint(normalized.get("tenant_id"), field_name="tenant_id")
    api_key_id = _parse_optional_positive_bigint(
        normalized.get("api_key_id"),
        field_name="api_key_id",
    )

    raw_model = normalized.get("model")
    if raw_model is None or not raw_model.strip() or "\x00" in raw_model:
        raise InvalidLogMessageError(
            "Field 'model' must be a non-empty string without NUL",
            reason_code="invalid_model",
        )
    model = raw_model[:MAX_LOG_MODEL_LEN]
    if not model.strip():
        raise InvalidLogMessageError(
            "Field 'model' is blank after truncation",
            reason_code="invalid_model",
        )

    channel_id = _parse_optional_positive_bigint(
        normalized.get("channel_id"),
        field_name="channel_id",
    )
    prompt_tokens = _parse_clamped_non_negative_int(
        normalized.get("prompt_tokens"),
        field_name="prompt_tokens",
    )
    completion_tokens = _parse_clamped_non_negative_int(
        normalized.get("completion_tokens"),
        field_name="completion_tokens",
    )

    raw_usage_source = normalized.get("usage_source")
    if raw_usage_source is None or raw_usage_source not in _VALID_USAGE_SOURCES:
        raise InvalidLogMessageError(
            "Field 'usage_source' must be one of {'upstream', 'estimated', 'none'}",
            reason_code="invalid_usage_source",
        )

    cost_micros = _parse_non_negative_bigint(
        normalized.get("cost_micros"),
        field_name="cost_micros",
    )
    ttft_ms = _parse_optional_clamped_non_negative_int(
        normalized.get("ttft_ms"),
        field_name="ttft_ms",
    )
    latency_ms = _parse_clamped_non_negative_int(
        normalized.get("latency_ms"),
        field_name="latency_ms",
    )

    raw_is_stream = normalized.get("is_stream")
    if raw_is_stream not in ("0", "1"):
        raise InvalidLogMessageError(
            "Field 'is_stream' must be strictly '0' or '1'",
            reason_code="invalid_is_stream",
        )
    is_stream = raw_is_stream == "1"

    fallback_count = _parse_clamped_non_negative_int(
        normalized.get("fallback_count"),
        field_name="fallback_count",
    )
    status_code = _parse_status_code(normalized.get("status_code"))
    created_at = _parse_created_at_utc(normalized.get("created_at_ms"))

    return RequestLogInsertRow(
        request_id=request_id,
        tenant_id=tenant_id,
        api_key_id=api_key_id,
        model=model,
        channel_id=channel_id,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        usage_source=raw_usage_source,
        cost_micros=cost_micros,
        ttft_ms=ttft_ms,
        latency_ms=latency_ms,
        is_stream=is_stream,
        fallback_count=fallback_count,
        status_code=status_code,
        created_at=created_at,
    )


class LogBatchWriter:
    """``stream:request_logs`` 异步攒批落库 Worker。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        redis: Redis,
        settings: Settings | None = None,
        *,
        stream_redis: Redis | None = None,
        consumer_name: str | None = None,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis
        self._stream_redis = stream_redis if stream_redis is not None else redis
        self._settings = settings if settings is not None else get_settings()
        self._consumer_name = consumer_name or default_consumer_name()
        self._timer = timer
        self._buffer: list[BufferedLogEntry] = []
        self._buffered_ids: set[str] = set()
        self._attempt_counts: OrderedDict[str, int] = OrderedDict()

    @property
    def consumer_name(self) -> str:
        """当前日志批写消费者实例名。"""
        return self._consumer_name

    @property
    def buffered_count(self) -> int:
        """当前内存待刷盘缓冲中的日志条数。"""
        return len(self._buffer)

    def _record_local_attempt(self, stream_id: str, count: int) -> None:
        self._attempt_counts[stream_id] = count
        self._attempt_counts.move_to_end(stream_id)
        while len(self._attempt_counts) > _MAX_LOCAL_ATTEMPT_TRACKING:
            self._attempt_counts.popitem(last=False)

    async def _get_redis_deliveries(self, stream_id: str) -> int:
        try:
            entries: Any = await self._redis.xpending_range(
                LOG_STREAM_KEY,
                LOG_GROUP_NAME,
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
                "Failed to query XPENDING delivery count for log stream_id=%s",
                stream_id,
                exc_info=True,
            )
        return 1

    async def ensure_group(self) -> None:
        """幂等创建消费者组 ``fluxgate_request_logs``（忽略 ``BUSYGROUP``）。"""
        try:
            await self._redis.xgroup_create(
                LOG_STREAM_KEY,
                LOG_GROUP_NAME,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def should_flush(self) -> bool:
        """判断当前内存缓冲是否达到条数上限或最大刷盘时间间隔。"""
        if not self._buffer:
            return False
        if len(self._buffer) >= self._settings.log_writer_batch_size:
            return True
        elapsed_ms = (self._timer() - self._buffer[0].enqueued_mono) * 1000.0
        return elapsed_ms >= float(self._settings.log_writer_flush_interval_ms)

    def _next_block_ms(self) -> int:
        if not self._buffer:
            return self._settings.log_writer_flush_interval_ms
        elapsed_ms = (self._timer() - self._buffer[0].enqueued_mono) * 1000.0
        remaining_ms = math.ceil(float(self._settings.log_writer_flush_interval_ms) - elapsed_ms)
        # 严禁传 0（Redis BLOCK 0 表示无限期阻塞！）
        return max(1, remaining_ms)

    async def _ingest_raw_entry(
        self,
        stream_id: str,
        raw_fields: Mapping[Any, Any] | None,
        stats: LogWriterBatchStats,
    ) -> None:
        """校验单条日志消息：毒丸立即脱敏告警并 XACK；合法消息入内存缓冲并在满批时立即刷盘。"""
        stats.fetched += 1
        try:
            row = parse_request_log_message(stream_id, raw_fields)
        except InvalidLogMessageError as exc:
            await self._redis.xack(LOG_STREAM_KEY, LOG_GROUP_NAME, stream_id)
            self._attempt_counts.pop(stream_id, None)
            stats.malformed_dropped += 1
            logger.warning(
                "Malformed request log message discarded and XACKed",
                extra={
                    "event": "log_message_malformed",
                    "stream_id": stream_id,
                    "reason_code": exc.reason_code,
                },
            )
            return

        if stream_id not in self._buffered_ids:
            self._buffer.append(
                BufferedLogEntry(
                    stream_id=stream_id,
                    row=row,
                    enqueued_mono=self._timer(),
                )
            )
            self._buffered_ids.add(stream_id)
            stats.buffered += 1

        if len(self._buffer) >= self._settings.log_writer_batch_size:
            await self.flush_buffer(stats=stats)

    async def _flush_batch_core(
        self,
        batch: list[BufferedLogEntry],
        out_stats: LogWriterBatchStats,
    ) -> None:
        try:
            async with self._session_factory() as session:
                repo = RequestLogRepository(session)
                inserted = await repo.bulk_insert([entry.row for entry in batch], commit=True)
        except Exception as exc:
            max_deliveries = self._settings.log_writer_max_deliveries
            to_drop_ids: list[str] = []
            retried_count = 0

            for entry in batch:
                redis_deliveries = await self._get_redis_deliveries(entry.stream_id)
                prev_local = self._attempt_counts.get(entry.stream_id, 0)
                deliveries = max(redis_deliveries, prev_local + 1)
                if deliveries >= max_deliveries:
                    to_drop_ids.append(entry.stream_id)
                    self._attempt_counts.pop(entry.stream_id, None)
                else:
                    self._record_local_attempt(entry.stream_id, deliveries)
                    retried_count += 1

            if to_drop_ids:
                await self._redis.xack(LOG_STREAM_KEY, LOG_GROUP_NAME, *to_drop_ids)
                out_stats.dropped += len(to_drop_ids)
                logger.warning(
                    "Request log batch exceeded max deliveries; dropping and XACKing PEL entries",
                    extra={
                        "event": "log_batch_dropped",
                        "dropped_count": len(to_drop_ids),
                        "stream_ids": to_drop_ids,
                        "max_deliveries": max_deliveries,
                        "error_type": type(exc).__name__,
                    },
                )

            if retried_count > 0:
                out_stats.retried += retried_count
                logger.warning(
                    "Transient DB error while bulk-inserting logs; keeping in PEL for retry",
                    extra={
                        "event": "log_batch_retry",
                        "retry_count": retried_count,
                        "max_deliveries": max_deliveries,
                        "error_type": type(exc).__name__,
                    },
                )
            return

        ack_ids = [entry.stream_id for entry in batch]
        await self._redis.xack(LOG_STREAM_KEY, LOG_GROUP_NAME, *ack_ids)
        for sid in ack_ids:
            self._attempt_counts.pop(sid, None)

        out_stats.persisted += inserted
        out_stats.flushed_batches += 1

    async def flush_buffer(
        self,
        *,
        stats: LogWriterBatchStats | None = None,
    ) -> LogWriterBatchStats:
        """将当前内存缓冲一次性多值 ``Bulk Insert`` 落库并在提交后 ``XACK``。

        若发生瞬时 DB 异常：
        - 投递 ``< log_writer_max_deliveries`` 的消息保留在 PEL 等待后续 ``XAUTOCLAIM`` 重试；
        - 投递 ``>= log_writer_max_deliveries`` 的消息记录 ``log_batch_dropped`` 并 ``XACK``。
        """
        out_stats = stats if stats is not None else LogWriterBatchStats()
        if not self._buffer:
            return out_stats

        batch = list(self._buffer)
        self._buffer.clear()
        self._buffered_ids.clear()
        await asyncio.shield(self._flush_batch_core(batch, out_stats))
        return out_stats

    async def reclaim_pending(
        self,
        *,
        stop_event: asyncio.Event | None = None,
    ) -> LogWriterBatchStats:
        """通过 ``XAUTOCLAIM`` 完整游标循环接管超期未确认的孤儿日志消息并刷盘。"""
        stats = LogWriterBatchStats()
        cursor = "0-0"
        batch_size = self._settings.log_writer_batch_size
        min_idle_ms = self._settings.log_writer_claim_idle_ms

        while stop_event is None or not stop_event.is_set():
            try:
                claimed_raw: Any = await self._redis.xautoclaim(
                    LOG_STREAM_KEY,
                    LOG_GROUP_NAME,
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
                logger.warning(
                    "XAUTOCLAIM detected trimmed/deleted request_logs entries in PEL",
                    extra={
                        "event": "log_pel_entries_deleted",
                        "deleted_ids": [str(x) for x in deleted_ids],
                    },
                )

            for item in entries:
                if not item or len(item) < 2 or item[0] is None:
                    continue
                stream_id = _to_text(item[0]).strip()
                if not stream_id or stream_id == "None":
                    continue
                fields = item[1]
                if fields is None:
                    if parse_stream_id(stream_id) is not None and stream_id != "0-0":
                        await self._redis.xack(LOG_STREAM_KEY, LOG_GROUP_NAME, stream_id)
                    continue
                await self._ingest_raw_entry(stream_id, fields, stats)

            if next_cursor in ("0-0", "0", "") or next_cursor == cursor:
                break
            cursor = next_cursor

        if self._buffer:
            await self.flush_buffer(stats=stats)
        return stats

    async def read_and_process_once(
        self,
        *,
        block_ms: int | None | object = _DEFAULT_BLOCK_SENTINEL,
    ) -> LogWriterBatchStats:
        """执行单轮 ``XREADGROUP ... >`` 拉取，按攒批条数或等待时长条件触发批量刷盘。"""
        stats = LogWriterBatchStats()
        if self.should_flush():
            await self.flush_buffer(stats=stats)

        read_count = max(1, self._settings.log_writer_batch_size - len(self._buffer))
        effective_block: int | None = (
            self._next_block_ms()
            if block_ms is _DEFAULT_BLOCK_SENTINEL
            else (int(block_ms) if isinstance(block_ms, int) else None)
        )

        response: Any = None
        try:
            response = await self._stream_redis.xreadgroup(
                groupname=LOG_GROUP_NAME,
                consumername=self._consumer_name,
                streams={LOG_STREAM_KEY: ">"},
                count=read_count,
                block=effective_block,
            )
        except RedisTimeoutError:
            logger.debug("LogBatchWriter XREADGROUP socket read timed out; checking flush deadline")
        except ResponseError as exc:
            if "NOGROUP" in str(exc):
                await self.ensure_group()
            else:
                raise

        if response:
            for _stream_name, entries in response:
                for stream_id_raw, fields in entries:
                    await self._ingest_raw_entry(_to_text(stream_id_raw), fields, stats)

        if self.should_flush():
            await self.flush_buffer(stats=stats)
        return stats

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        """常驻运行请求日志异步攒批循环，收到 ``stop_event`` 后强制排空残余内存缓冲再退出。"""
        stopper = stop_event if stop_event is not None else asyncio.Event()
        await self.ensure_group()
        await self.reclaim_pending(stop_event=stopper)

        autoclaim_interval = float(self._settings.log_writer_autoclaim_interval_seconds)
        last_autoclaim = self._timer()

        try:
            while not stopper.is_set():
                try:
                    now_mono = self._timer()
                    if now_mono - last_autoclaim >= autoclaim_interval:
                        await self.reclaim_pending(stop_event=stopper)
                        last_autoclaim = self._timer()
                        if stopper.is_set():
                            break

                    await self.read_and_process_once()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unexpected error in LogBatchWriter loop; backing off briefly")
                    try:
                        await asyncio.wait_for(stopper.wait(), timeout=1.0)
                    except TimeoutError:
                        continue
        finally:
            if self._buffer:
                try:
                    await asyncio.shield(self.flush_buffer())
                except Exception:
                    logger.exception("Failed to flush residual log buffer during shutdown")


__all__ = [
    "LOG_GROUP_NAME",
    "LOG_STREAM_KEY",
    "MAX_LOG_MODEL_LEN",
    "MAX_LOG_REQUEST_ID_LEN",
    "MYSQL_INT_MAX",
    "BufferedLogEntry",
    "InvalidLogMessageError",
    "LogBatchWriter",
    "LogWriterBatchStats",
    "parse_request_log_message",
]
