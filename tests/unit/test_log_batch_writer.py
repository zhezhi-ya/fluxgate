"""M5-任务B 单元测试：请求日志异步攒批落库 Worker、17->15 字段映射与 Reconciler 指标桥接。

覆盖：
1. 17 字段 -> ``request_logs`` 15 个非自增列全边界转换（``internal_request_id``/``outcome`` 剔除、
   ``request_id`` 空串回退与 191 截断、``model`` 128 截断、``channel_id=""``/``api_key_id=""``/
   ``ttft_ms=""`` 转 ``None``、``is_stream="0"`` 严格转 ``False``、``usage_source="none"``、
   ``INT`` 溢出钳制、``created_at_ms`` UTC 微秒精确还原、敏感脏输入零泄露）；
2. 单条毒丸隔离：同批混入畸形毒丸单独 ``XACK`` 并告警 ``log_message_malformed``，不连累合法日志；
3. 双条件攒批触发：满 ``log_writer_batch_size`` 刷盘 vs 满 ``log_writer_flush_interval_ms`` 刷盘，
   动态计算 ``XREADGROUP`` 的 ``COUNT`` 与 ``BLOCK >= 1``；
4. ``XAUTOCLAIM`` 前段空页非零游标继续翻页、``deleted_ids`` 告警与 ``(None, None)`` 防御；
5. 瞬时 DB 错误保留 PEL 待重试、结合 ``XPENDING`` 与本地计数达上限后丢弃并 ``XACK``；
6. 优雅停机（``stop_event.is_set()``）将内存残余缓冲排空落库并 ``XACK``；
7. ``Reconciler.run_once()`` 写 ``metrics:reconciler`` Hash 与 Redis 异常 best-effort 容错。
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from redis.exceptions import RedisError
from sqlalchemy import insert
from sqlalchemy.dialects import mysql

from fluxgate.config import Settings
from fluxgate.storage.mysql.models import RequestLog
from fluxgate.storage.mysql.repositories.billing_sink import (
    MYSQL_BIGINT_MAX,
    TenantReconcileSnapshot,
)
from fluxgate.storage.mysql.repositories.request_logs import (
    REQUEST_LOG_INSERT_COLUMNS,
    RequestLogInsertRow,
    RequestLogRepository,
)
from fluxgate.workers import (
    LOG_GROUP_NAME,
    LOG_STREAM_KEY,
    RECONCILER_METRICS_KEY,
    InvalidLogMessageError,
    LogBatchWriter,
    _create_log_stream_reader_redis,
    parse_request_log_message,
)
from fluxgate.workers.log_batch_writer import MYSQL_INT_MAX
from fluxgate.workers.reconciler import Reconciler, TenantRedisFingerprint

pytestmark = pytest.mark.unit


def _make_17_field_payload(**overrides: Any) -> dict[str, Any]:
    """构造与 ``quota_settle.lua:221-254`` 完全一致的 17 字段日志流消息。"""
    base: dict[str, Any] = {
        "request_id": "req-trace-001",
        "internal_request_id": "550e8400-e29b-41d4-a716-446655440000",
        "tenant_id": "42",
        "api_key_id": "7",
        "model": "gpt-4o-mini",
        "channel_id": "3",
        "prompt_tokens": "120",
        "completion_tokens": "80",
        "usage_source": "upstream",
        "cost_micros": "3500",
        "ttft_ms": "45",
        "latency_ms": "310",
        "is_stream": "1",
        "fallback_count": "0",
        "status_code": "200",
        "outcome": "completed",
        "created_at_ms": "1700000000123",
    }
    base.update(overrides)
    return base


@asynccontextmanager
async def _dummy_session_cm() -> AsyncIterator[Any]:
    yield object()


# ==============================================================================
# 1. 17 字段 -> 15 列精确转换与边界测试
# ==============================================================================
def test_parse_request_log_message_exact_15_columns_and_boundary_conversions() -> None:
    # 1) 标准流式成功（17 字段含 internal_request_id 与 outcome + 额外未知扩展字段）
    raw = _make_17_field_payload(extra_future_field="ignored")
    assert len(_make_17_field_payload()) == 17

    row = parse_request_log_message("1700000000123-0", raw)
    assert set(row.keys()) == REQUEST_LOG_INSERT_COLUMNS
    assert len(row) == 15
    assert "internal_request_id" not in row
    assert "outcome" not in row
    assert "created_at_ms" not in row
    assert row["request_id"] == "req-trace-001"
    assert row["tenant_id"] == 42
    assert row["api_key_id"] == 7
    assert row["model"] == "gpt-4o-mini"
    assert row["channel_id"] == 3
    assert row["prompt_tokens"] == 120
    assert row["completion_tokens"] == 80
    assert row["usage_source"] == "upstream"
    assert row["cost_micros"] == 3500
    assert row["ttft_ms"] == 45
    assert row["latency_ms"] == 310
    assert row["is_stream"] is True
    assert row["fallback_count"] == 0
    assert row["status_code"] == 200
    assert row["created_at"] == datetime(2023, 11, 14, 22, 13, 20, 123000, tzinfo=UTC)
    assert row["created_at"].tzinfo == UTC

    # 2) 全渠道熔断 503 / 首包前失败：空串转 None、is_stream="0" 严格转 False、
    #    usage_source="none"、request_id 空串回退 internal_request_id、超长截断、INT 溢出钳制
    long_internal = "i" * 250
    long_model = "m" * 200
    overflow_str = str(MYSQL_INT_MAX + 9_876_543_210)
    row_edge = parse_request_log_message(
        "1700000000999-0",
        _make_17_field_payload(
            request_id="   ",
            internal_request_id=long_internal,
            api_key_id="",
            model=long_model,
            channel_id="",
            prompt_tokens=overflow_str,
            completion_tokens=overflow_str,
            usage_source="none",
            cost_micros="0",
            ttft_ms="",
            latency_ms=overflow_str,
            is_stream="0",
            fallback_count=overflow_str,
            status_code="503",
            outcome="upstream_error",
            created_at_ms="1700000000987",
        ),
    )
    assert row_edge["request_id"] == "i" * 191
    assert row_edge["model"] == "m" * 128
    assert row_edge["api_key_id"] is None
    assert row_edge["channel_id"] is None
    assert row_edge["ttft_ms"] is None
    assert row_edge["is_stream"] is False
    assert row_edge["usage_source"] == "none"
    assert row_edge["cost_micros"] == 0
    assert row_edge["prompt_tokens"] == MYSQL_INT_MAX
    assert row_edge["completion_tokens"] == MYSQL_INT_MAX
    assert row_edge["latency_ms"] == MYSQL_INT_MAX
    assert row_edge["fallback_count"] == MYSQL_INT_MAX
    assert row_edge["status_code"] == 503
    assert row_edge["created_at"] == datetime(2023, 11, 14, 22, 13, 20, 987000, tzinfo=UTC)

    # 3) bytes 键值 + ttft_ms 超 INT 上界钳制 + usage_source="estimated" + BIGINT 极值
    row_bytes = parse_request_log_message(
        "1700000001000-0",
        {
            k.encode("utf-8"): str(v).encode("utf-8")
            for k, v in _make_17_field_payload(
                tenant_id=str(MYSQL_BIGINT_MAX),
                cost_micros=str(MYSQL_BIGINT_MAX),
                usage_source="estimated",
                ttft_ms=overflow_str,
                status_code="499",
            ).items()
        },
    )
    assert row_bytes["tenant_id"] == MYSQL_BIGINT_MAX
    assert row_bytes["cost_micros"] == MYSQL_BIGINT_MAX
    assert row_bytes["usage_source"] == "estimated"
    assert row_bytes["ttft_ms"] == MYSQL_INT_MAX
    assert row_bytes["status_code"] == 499


@pytest.mark.parametrize(
    "bad_fields",
    [
        None,
        {},
        _make_17_field_payload(request_id="", internal_request_id=""),
        _make_17_field_payload(request_id="abc\x00def"),
        _make_17_field_payload(request_id=" " * 191 + "tail"),
        _make_17_field_payload(tenant_id="0"),
        _make_17_field_payload(tenant_id="-1"),
        _make_17_field_payload(tenant_id=str(MYSQL_BIGINT_MAX + 1)),
        _make_17_field_payload(tenant_id="١٢"),
        _make_17_field_payload(api_key_id="0"),
        _make_17_field_payload(api_key_id="-5"),
        _make_17_field_payload(api_key_id="bad"),
        _make_17_field_payload(channel_id="0"),
        _make_17_field_payload(channel_id="not-int"),
        _make_17_field_payload(model=""),
        _make_17_field_payload(model="   "),
        _make_17_field_payload(model="gpt\x00bad"),
        _make_17_field_payload(prompt_tokens="-1"),
        _make_17_field_payload(completion_tokens="12.3"),
        _make_17_field_payload(usage_source="unknown"),
        _make_17_field_payload(usage_source="UPSTREAM"),
        _make_17_field_payload(cost_micros="-1"),
        _make_17_field_payload(cost_micros=str(MYSQL_BIGINT_MAX + 1)),
        _make_17_field_payload(ttft_ms="-1"),
        _make_17_field_payload(latency_ms="abc"),
        _make_17_field_payload(fallback_count="-2"),
        _make_17_field_payload(is_stream="true"),
        _make_17_field_payload(is_stream="false"),
        _make_17_field_payload(is_stream="2"),
        _make_17_field_payload(is_stream=""),
        _make_17_field_payload(status_code="99"),
        _make_17_field_payload(status_code="600"),
        _make_17_field_payload(created_at_ms=""),
        _make_17_field_payload(created_at_ms="-100"),
        _make_17_field_payload(created_at_ms="999999999999999999999"),
    ],
)
def test_parse_request_log_message_rejects_poison_pills(
    bad_fields: Mapping[str, Any] | None,
) -> None:
    with pytest.raises(InvalidLogMessageError):
        parse_request_log_message("1700000000000-0", bad_fields)


def test_request_log_repository_compiles_single_multi_value_insert_and_guards_columns() -> None:
    r1 = parse_request_log_message("1-0", _make_17_field_payload(request_id="r1"))
    r2 = parse_request_log_message(
        "2-0",
        _make_17_field_payload(request_id="r2", channel_id="", ttft_ms="", is_stream="0"),
    )
    compiled = str(insert(RequestLog).values([r1, r2]).compile(dialect=mysql.dialect()))
    assert compiled.upper().startswith("INSERT INTO REQUEST_LOGS")
    assert compiled.upper().count("VALUES") == 1
    assert "),(%" in compiled.replace(" ", "")


async def test_request_log_repository_rejects_unexpected_columns() -> None:
    row = dict(parse_request_log_message("1-0", _make_17_field_payload()))
    row["outcome"] = "completed"
    repo = RequestLogRepository(object())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Unexpected columns"):
        await repo.bulk_insert([row])


# ==============================================================================
# 2. 毒丸单条隔离、双条件攒批触发、XAUTOCLAIM 翻页、超限丢弃与优雅停机排空
# ==============================================================================
class _FakeLogStreamRedis:
    def __init__(
        self,
        *,
        read_batches: list[list[tuple[str, dict[str, Any]]]] | None = None,
        autoclaim_pages: list[Any] | None = None,
        pending_deliveries: int = 1,
    ) -> None:
        self._read_batches = list(read_batches or [])
        self._autoclaim_pages = list(autoclaim_pages or [])
        self.pending_deliveries = pending_deliveries
        self.acked_batches: list[tuple[str, ...]] = []
        self.acked_ids: list[str] = []
        self.xreadgroup_calls: list[tuple[int, int | None]] = []
        self.autoclaim_cursors: list[str] = []
        self.group_created = False

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",
        mkstream: bool = False,
    ) -> bool:
        assert name == LOG_STREAM_KEY
        assert groupname == LOG_GROUP_NAME
        assert id == "0" and mkstream is True
        self.group_created = True
        return True

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        assert name == LOG_STREAM_KEY
        assert groupname == LOG_GROUP_NAME
        assert len(ids) >= 1
        self.acked_batches.append(tuple(ids))
        self.acked_ids.extend(ids)
        return len(ids)

    async def xpending_range(
        self,
        name: str,
        groupname: str,
        min: str,
        max: str,
        count: int,
    ) -> list[dict[str, Any]]:
        assert name == LOG_STREAM_KEY
        assert groupname == LOG_GROUP_NAME
        assert min == max and count == 1
        return [{"message_id": min, "consumer": "c1", "times_delivered": self.pending_deliveries}]

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> Any:
        assert groupname == LOG_GROUP_NAME
        assert consumername
        assert streams == {LOG_STREAM_KEY: ">"}
        assert count is not None and count >= 1
        self.xreadgroup_calls.append((count, block))
        if not self._read_batches:
            return []
        entries = self._read_batches.pop(0)
        return [(LOG_STREAM_KEY, entries)] if entries else []

    async def xautoclaim(
        self,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> Any:
        assert name == LOG_STREAM_KEY
        assert groupname == LOG_GROUP_NAME
        assert consumername and min_idle_time >= 100 and count is not None
        self.autoclaim_cursors.append(start_id)
        if not self._autoclaim_pages:
            return ("0-0", [], [])
        return self._autoclaim_pages.pop(0)


async def test_poison_pill_isolated_without_affecting_rest_of_batch_or_leaking_secret(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_marker = "fg-super-secret-poison-value-999"
    batch_entries = [
        ("100-0", _make_17_field_payload(request_id="valid-1")),
        ("101-0", _make_17_field_payload(tenant_id=secret_marker)),
        ("102-0", _make_17_field_payload(request_id="valid-2", is_stream="0", ttft_ms="")),
        ("103-0", _make_17_field_payload(is_stream=secret_marker)),
        ("104-0", _make_17_field_payload(request_id="valid-3", channel_id="")),
    ]
    fake_redis = _FakeLogStreamRedis(read_batches=[batch_entries])
    inserted_batches: list[list[RequestLogInsertRow]] = []

    async def _fake_bulk_insert(
        self: Any,
        rows: list[RequestLogInsertRow],
        *,
        commit: bool = True,
    ) -> int:
        assert commit is True
        inserted_batches.append(list(rows))
        return len(rows)

    monkeypatch.setattr(
        "fluxgate.workers.log_batch_writer.RequestLogRepository.bulk_insert",
        _fake_bulk_insert,
    )

    # batch_size=3：5 条中剔除 2 条毒丸，恰剩 3 条合法日志触发满批刷盘！
    settings = Settings(log_writer_batch_size=3, log_writer_flush_interval_ms=5000)
    writer = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )
    caplog.set_level(logging.WARNING)

    stats = await writer.read_and_process_once(block_ms=100)
    assert stats.fetched == 5
    assert stats.malformed_dropped == 2
    assert stats.persisted == 3
    assert stats.flushed_batches == 1
    assert writer.buffered_count == 0

    assert len(inserted_batches) == 1
    assert [r["request_id"] for r in inserted_batches[0]] == ["valid-1", "valid-2", "valid-3"]
    # 2 条毒丸立即单独 XACK，3 条合法日志在 commit 后一次性批量 XACK
    assert fake_redis.acked_batches == [("101-0",), ("103-0",), ("100-0", "102-0", "104-0")]

    malformed_records = [
        r for r in caplog.records if getattr(r, "event", None) == "log_message_malformed"
    ]
    assert len(malformed_records) == 2
    rendered_blob = " ".join(f"{r.getMessage()} {r.__dict__}" for r in malformed_records)
    assert secret_marker not in rendered_blob


async def test_batch_size_and_flush_interval_triggers_with_dynamic_count_and_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_mono = 10.0

    def _clock() -> float:
        return now_mono

    fake_redis = _FakeLogStreamRedis(
        read_batches=[
            # 第 1 轮：仅到达 2 条（未满 batch_size=4）
            [
                ("200-0", _make_17_field_payload(request_id="b1")),
                ("201-0", _make_17_field_payload(request_id="b2")),
            ],
            # 第 2 轮（+300ms）：无新消息，仍未达 1000ms，不刷盘
            [],
            # 第 3 轮（+1000ms）：XREADGROUP 超时返回空，已满 1000ms，立即刷盘！
            [],
        ]
    )
    inserted_batches: list[list[str]] = []

    async def _fake_bulk_insert(
        self: Any,
        rows: list[RequestLogInsertRow],
        *,
        commit: bool = True,
    ) -> int:
        _ = commit
        inserted_batches.append([r["request_id"] for r in rows])
        return len(rows)

    monkeypatch.setattr(
        "fluxgate.workers.log_batch_writer.RequestLogRepository.bulk_insert",
        _fake_bulk_insert,
    )

    settings = Settings(log_writer_batch_size=4, log_writer_flush_interval_ms=1000)
    writer = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
        timer=_clock,
    )

    # 第 1 轮：空缓冲请求 count=4, block=1000 -> 缓冲 2 条，不刷盘
    s1 = await writer.read_and_process_once()
    assert fake_redis.xreadgroup_calls[0] == (4, 1000)
    assert s1.buffered == 2 and s1.persisted == 0
    assert writer.buffered_count == 2
    assert inserted_batches == []

    # 第 2 轮：时钟推进 0.3s（剩余 700ms） -> 动态请求 count=4-2=2, block=700
    now_mono = 10.3
    s2 = await writer.read_and_process_once()
    assert fake_redis.xreadgroup_calls[1] == (2, 700)
    assert s2.persisted == 0
    assert writer.buffered_count == 2

    # 第 3 轮：阻塞期间时钟推进至 11.0s（距首条 1000ms） -> 空返回后立即触发定时刷盘！
    now_mono = 10.9995
    # 先验证接近阈值时 _next_block_ms 至少为 1ms（绝不传 0 导致无限阻塞）
    assert writer._next_block_ms() == 1
    now_mono = 11.05
    s3 = await writer.read_and_process_once()
    assert s3.persisted == 2
    assert writer.buffered_count == 0
    assert inserted_batches == [["b1", "b2"]]
    assert fake_redis.acked_batches == [("200-0", "201-0")]


async def test_xautoclaim_continues_past_empty_page_and_defends_ghost_tuples(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pages: list[Any] = [
        # 第 1 页：前部未超期 entries 为空，但 next_cursor != "0-0" 且携带 deleted_ids
        ("150-0", [], ["80-0", b"81-0"]),
        # 第 2 页：含 (None, None)、("None", None)、已删幽灵项 ("160-0", None) 与尾部孤儿消息
        (
            "220-0",
            [
                (None, None),
                ("None", None),
                ("160-0", None),
                ("170-0", _make_17_field_payload(request_id="orphan-tail-log")),
            ],
            [],
        ),
        # 第 3 页：游标归零结束
        ("0-0", [], []),
    ]
    fake_redis = _FakeLogStreamRedis(autoclaim_pages=pages)
    persisted_ids: list[str] = []

    async def _fake_bulk_insert(
        self: Any,
        rows: list[RequestLogInsertRow],
        *,
        commit: bool = True,
    ) -> int:
        _ = commit
        persisted_ids.extend(r["request_id"] for r in rows)
        return len(rows)

    monkeypatch.setattr(
        "fluxgate.workers.log_batch_writer.RequestLogRepository.bulk_insert",
        _fake_bulk_insert,
    )

    settings = Settings(log_writer_batch_size=2, log_writer_claim_idle_ms=100)
    writer = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )
    caplog.set_level(logging.WARNING)

    stats = await writer.reclaim_pending()
    assert fake_redis.autoclaim_cursors == ["0-0", "150-0", "220-0"]
    assert stats.persisted == 1
    assert persisted_ids == ["orphan-tail-log"]
    assert fake_redis.acked_ids == ["160-0", "170-0"]
    assert "None" not in fake_redis.acked_ids
    assert any(getattr(r, "event", None) == "log_pel_entries_deleted" for r in caplog.records)


async def test_transient_db_failure_retries_in_pel_and_drops_at_max_deliveries(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    payload = _make_17_field_payload(request_id="drop-after-3")
    fake_redis = _FakeLogStreamRedis(
        autoclaim_pages=[
            ("0-0", [("300-0", payload)], []),
            ("0-0", [("300-0", payload)], []),
            ("0-0", [("300-0", payload)], []),
        ],
        pending_deliveries=1,
    )

    async def _always_fail_db(
        self: Any,
        rows: list[RequestLogInsertRow],
        *,
        commit: bool = True,
    ) -> int:
        _ = (rows, commit)
        raise ConnectionError("mysql transient outage")

    monkeypatch.setattr(
        "fluxgate.workers.log_batch_writer.RequestLogRepository.bulk_insert",
        _always_fail_db,
    )

    settings = Settings(log_writer_max_deliveries=3, log_writer_claim_idle_ms=100)
    writer = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )
    caplog.set_level(logging.WARNING)

    # 第 1、2 次失败：保留在 PEL（不 XACK）
    s1 = await writer.reclaim_pending()
    assert s1.retried == 1 and s1.dropped == 0
    assert fake_redis.acked_ids == []

    s2 = await writer.reclaim_pending()
    assert s2.retried == 1 and s2.dropped == 0
    assert fake_redis.acked_ids == []

    # 第 3 次达到 log_writer_max_deliveries=3：告警 log_batch_dropped 并 XACK 释放 PEL
    s3 = await writer.reclaim_pending()
    assert s3.dropped == 1 and s3.retried == 0
    assert fake_redis.acked_ids == ["300-0"]
    assert any(getattr(r, "event", None) == "log_batch_dropped" for r in caplog.records)

    # 新 Worker 实例遇到 XPENDING times_delivered 已达上限 3 的消息失败时，首次即丢弃 XACK
    fake_redis_high = _FakeLogStreamRedis(
        autoclaim_pages=[("0-0", [("301-0", payload)], [])],
        pending_deliveries=3,
    )
    writer2 = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis_high,  # type: ignore[arg-type]
        settings,
    )
    s_high = await writer2.reclaim_pending()
    assert s_high.dropped == 1
    assert fake_redis_high.acked_ids == ["301-0"]


async def test_graceful_shutdown_drains_residual_memory_buffer_and_dedicated_pool_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop_event = asyncio.Event()
    fake_redis = _FakeLogStreamRedis(
        read_batches=[
            [
                ("400-0", _make_17_field_payload(request_id="drain-1")),
                ("401-0", _make_17_field_payload(request_id="drain-2")),
            ]
        ]
    )
    orig_xreadgroup = fake_redis.xreadgroup

    async def _xread_then_stop(**kwargs: Any) -> Any:
        res = await orig_xreadgroup(**kwargs)
        stop_event.set()
        return res

    monkeypatch.setattr(fake_redis, "xreadgroup", _xread_then_stop)
    flushed_ids: list[str] = []

    async def _fake_bulk_insert(
        self: Any,
        rows: list[RequestLogInsertRow],
        *,
        commit: bool = True,
    ) -> int:
        _ = commit
        flushed_ids.extend(r["request_id"] for r in rows)
        return len(rows)

    monkeypatch.setattr(
        "fluxgate.workers.log_batch_writer.RequestLogRepository.bulk_insert",
        _fake_bulk_insert,
    )

    # batch_size=200 且 flush_interval_ms=60000（常规条件下绝不会触发刷盘），仅靠停机排空！
    settings = Settings(log_writer_batch_size=200, log_writer_flush_interval_ms=60_000)
    writer = LogBatchWriter(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )
    await writer.run(stop_event)

    assert fake_redis.group_created is True
    assert flushed_ids == ["drain-1", "drain-2"]
    assert fake_redis.acked_batches == [("400-0", "401-0")]
    assert writer.buffered_count == 0

    # 验证独立阻塞读连接池 socket_timeout >= flush_interval_s + 5.0
    log_redis = _create_log_stream_reader_redis(
        Settings(redis_socket_timeout=5.0, log_writer_flush_interval_ms=12_000)
    )
    try:
        sock_timeout = log_redis.connection_pool.connection_kwargs["socket_timeout"]
        assert sock_timeout == pytest.approx(17.0)
    finally:
        await log_redis.aclose()


# ==============================================================================
# 3. Reconciler 跨进程对账指标桥接 metrics:reconciler 单元测试
# ==============================================================================
class _FakeMetricsRedis:
    def __init__(self, *, fail_metrics: bool = False) -> None:
        self.fail_metrics = fail_metrics
        self.hashes: dict[str, dict[str, str]] = {}

    async def time(self) -> tuple[int, int]:
        return (1_700_000_100, 250_000)

    async def hincrby(self, name: str, key: str, amount: int = 1) -> int:
        if self.fail_metrics:
            raise RedisError("redis metrics write failed")
        bucket = self.hashes.setdefault(name, {})
        new_val = int(bucket.get(key, "0")) + int(amount)
        bucket[key] = str(new_val)
        return new_val

    async def hset(self, name: str, mapping: Mapping[str, str]) -> int:
        if self.fail_metrics:
            raise RedisError("redis metrics hset failed")
        bucket = self.hashes.setdefault(name, {})
        for k, v in mapping.items():
            bucket[str(k)] = str(v)
        return len(mapping)


class _FakeLuaRegistry:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)

    async def run(self, _name: str, keys: Any = (), args: Any = ()) -> Any:
        _ = (keys, args)
        return self._responses.pop(0) if self._responses else 1


async def test_reconciler_bridges_metrics_hash_and_survives_redis_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    metrics_redis = _FakeMetricsRedis()
    reconciler = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        metrics_redis,  # type: ignore[arg-type]
        Settings(),
        registry=_FakeLuaRegistry([1, 0, 0, 0]),  # type: ignore[arg-type]
    )

    async def _fake_acquire(_r: Any, _k: str, _o: str, _ttl: int) -> bool:
        return True

    async def _fake_release(_reg: Any, _k: str, _o: str) -> bool:
        return True

    async def _fake_renew(_owner: str) -> bool:
        return True

    async def _fake_reclaim(*, abort_check: Any = None) -> tuple[int, int, int]:
        _ = abort_check
        return (3, 2, 40_000)

    async def _fake_balances() -> dict[int, int | None]:
        # tid=1 健康(50_000)；tid=2 漂移(当前 85_000 vs 期望 60_000 -> |drift|=25_000)；
        # tid=3 缺失键且 CAS 全部冲突未修复(期望 90_000 -> |drift|=90_000)
        return {1: 50_000, 2: 85_000}

    async def _empty_map() -> dict[int, Any]:
        return {}

    async def _fake_batch_snapshots(self: Any, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        return {
            1: TenantReconcileSnapshot(1, 50_000, 1, frozenset()),
            2: TenantReconcileSnapshot(2, 60_000, 2, frozenset()),
            3: TenantReconcileSnapshot(3, 90_000, 3, frozenset()),
        }

    async def _fake_single_snapshot(self: Any, tid: int, _reqs: Any = ()) -> Any:
        return {
            2: TenantReconcileSnapshot(2, 60_000, 2, frozenset()),
            3: TenantReconcileSnapshot(3, 90_000, 3, frozenset()),
        }[tid]

    async def _fake_fp(tid: int) -> TenantRedisFingerprint:
        if tid == 2:
            return TenantRedisFingerprint(2, True, "85000", 85_000, 0, 0, (), 0, "0-0", ())
        return TenantRedisFingerprint(3, False, "", None, 0, 0, (), 0, "0-0", ())

    monkeypatch.setattr("fluxgate.workers.reconciler.acquire_lock", _fake_acquire)
    monkeypatch.setattr("fluxgate.workers.reconciler.release_lock", _fake_release)
    monkeypatch.setattr(reconciler, "_renew_lock_once", _fake_renew)
    monkeypatch.setattr(reconciler, "reclaim_expired_reservations", _fake_reclaim)
    monkeypatch.setattr(reconciler, "_scan_redis_balances", _fake_balances)
    monkeypatch.setattr(reconciler, "_scan_global_inflight_by_tenant", _empty_map)
    monkeypatch.setattr(reconciler, "_scan_stream_consumes_by_tenant", _empty_map)
    monkeypatch.setattr(reconciler, "collect_tenant_fingerprint", _fake_fp)
    monkeypatch.setattr(
        "fluxgate.workers.reconciler.BillingSinkRepository.fetch_tenants_reconcile_snapshots",
        _fake_batch_snapshots,
    )
    monkeypatch.setattr(
        "fluxgate.workers.reconciler.BillingSinkRepository.fetch_tenant_reconcile_snapshot",
        _fake_single_snapshot,
    )

    stats = await reconciler.run_once()
    assert stats.lock_acquired is True
    assert stats.reclaimed_count == 2
    assert stats.drift_detected_count == 2  # tid=2 与 tid=3 均检测到漂移
    assert stats.drift_repaired_count == 1  # 仅 tid=2 修复成功，tid=3 CAS 放弃
    assert stats.max_abs_drift_micros == 90_000

    bridged = metrics_redis.hashes[RECONCILER_METRICS_KEY]
    assert bridged == {
        "reclaimed_total": "2",
        "drift_detected_total": "2",
        "drift_repaired_total": "1",
        "last_max_abs_drift_micros": "90000",
        "last_run_timestamp_ms": "1700000100250",
    }

    # 未抢到锁的非主实例绝不改写 metrics:reconciler
    async def _deny_acquire(_r: Any, _k: str, _o: str, _ttl: int) -> bool:
        return False

    monkeypatch.setattr("fluxgate.workers.reconciler.acquire_lock", _deny_acquire)
    stats_follower = await reconciler.run_once()
    assert stats_follower.lock_acquired is False
    assert metrics_redis.hashes[RECONCILER_METRICS_KEY]["reclaimed_total"] == "2"

    # 指标写入遇到 RedisError 时仅告警，绝不影响对账主流程返回值
    monkeypatch.setattr("fluxgate.workers.reconciler.acquire_lock", _fake_acquire)
    metrics_redis.fail_metrics = True
    reconciler_err = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        metrics_redis,  # type: ignore[arg-type]
        Settings(),
        registry=_FakeLuaRegistry([1, 1]),  # type: ignore[arg-type]
    )
    monkeypatch.setattr(reconciler_err, "_renew_lock_once", _fake_renew)
    monkeypatch.setattr(reconciler_err, "reclaim_expired_reservations", _fake_reclaim)
    monkeypatch.setattr(reconciler_err, "_scan_redis_balances", _fake_balances)
    monkeypatch.setattr(reconciler_err, "_scan_global_inflight_by_tenant", _empty_map)
    monkeypatch.setattr(reconciler_err, "_scan_stream_consumes_by_tenant", _empty_map)
    monkeypatch.setattr(reconciler_err, "collect_tenant_fingerprint", _fake_fp)
    caplog.set_level(logging.WARNING)

    stats_ok = await reconciler_err.run_once()
    assert stats_ok.lock_acquired is True
    assert stats_ok.drift_repaired_count == 2
    assert any(
        getattr(r, "event", None) == "reconciler_metrics_bridge_failed" for r in caplog.records
    )
