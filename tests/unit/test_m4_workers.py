"""M4 异步账务消费与对账回收 Worker 纯逻辑单元测试（不依赖外部真实 MySQL / Redis）。

覆盖：
1. M4 Settings 默认值、边界范围、布尔冒充拦截与敏感输入脱敏；
2. ``stream:billing_ledger`` 消息解析与非法字段毒丸拦截；
3. ``XTRIM MINID`` 安全边界纯函数计算（含 Pending 存在、Pending 清零、未启动、序号溢出）；
4. ``BillingConsumer`` 毒丸直达 DLQ、不可恢复异常直达 DLQ、瞬时异常重试计数与 DLQ 路由；
5. ``Reconciler`` 阶段 2 无锁乐观 CAS 指纹比对、并发穿插放弃覆盖与最多 3 次重试；
6. 跨平台停机信号注册与恢复。
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from fluxgate.config import (
    MAX_BILLING_BLOCK_MS,
    MAX_BILLING_CLAIM_IDLE_MS,
    MAX_BILLING_DELIVERIES,
    MAX_BILLING_STREAM_BATCH_SIZE,
    MAX_TTL_SECONDS,
    MIN_BILLING_BLOCK_MS,
    MIN_BILLING_CLAIM_IDLE_MS,
    Settings,
)
from fluxgate.storage.mysql.repositories.billing_sink import (
    MYSQL_BIGINT_MAX,
    ConsumeSinkResult,
    TenantNotFoundForBillingError,
    TenantReconcileSnapshot,
)
from fluxgate.workers import install_signal_handlers
from fluxgate.workers.billing_consumer import (
    BILLING_DLQ_STREAM_KEY,
    BILLING_GROUP_NAME,
    BILLING_STREAM_KEY,
    BillingConsumer,
    InvalidBillingMessageError,
    compute_safe_trim_minid,
    next_stream_id,
    parse_billing_message,
    parse_stream_id,
)
from fluxgate.workers.reconciler import (
    QUOTA_REPAIR_BALANCE_SCRIPT,
    Reconciler,
    TenantRedisFingerprint,
)

pytestmark = pytest.mark.unit


# ==============================================================================
# 1. M4 Settings 校验
# ==============================================================================
def _clean_m4_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "APP_ENV",
        "BILLING_STREAM_BATCH_SIZE",
        "BILLING_BLOCK_MS",
        "BILLING_CLAIM_IDLE_MS",
        "BILLING_AUTOCLAIM_INTERVAL_SECONDS",
        "BILLING_MAX_DELIVERIES",
        "RECONCILER_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)


def test_m4_settings_defaults_and_boundary_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clean_m4_env(monkeypatch, tmp_path)
    defaults = Settings()
    assert defaults.billing_stream_batch_size == 50
    assert defaults.billing_block_ms == 2000
    assert defaults.billing_claim_idle_ms == 60000
    assert defaults.billing_autoclaim_interval_seconds == 30
    assert defaults.billing_max_deliveries == 5
    assert defaults.reconciler_interval_seconds == 60

    low = Settings(
        billing_stream_batch_size=1,
        billing_block_ms=MIN_BILLING_BLOCK_MS,
        billing_claim_idle_ms=MIN_BILLING_CLAIM_IDLE_MS,
        billing_autoclaim_interval_seconds=1,
        billing_max_deliveries=1,
        reconciler_interval_seconds=1,
    )
    assert low.billing_stream_batch_size == 1
    assert low.billing_block_ms == 50

    high = Settings(
        billing_stream_batch_size=MAX_BILLING_STREAM_BATCH_SIZE,
        billing_block_ms=MAX_BILLING_BLOCK_MS,
        billing_claim_idle_ms=MAX_BILLING_CLAIM_IDLE_MS,
        billing_autoclaim_interval_seconds=MAX_TTL_SECONDS,
        billing_max_deliveries=MAX_BILLING_DELIVERIES,
        reconciler_interval_seconds=MAX_TTL_SECONDS,
    )
    assert high.billing_stream_batch_size == 1000
    assert high.billing_max_deliveries == 100


@pytest.mark.parametrize(
    "invalid_kwargs",
    [
        {"billing_stream_batch_size": 0},
        {"billing_stream_batch_size": -1},
        {"billing_stream_batch_size": 1001},
        {"billing_stream_batch_size": True},
        {"billing_stream_batch_size": False},
        {"billing_block_ms": 49},
        {"billing_block_ms": 60001},
        {"billing_block_ms": True},
        {"billing_claim_idle_ms": 99},
        {"billing_claim_idle_ms": 3600001},
        {"billing_claim_idle_ms": False},
        {"billing_autoclaim_interval_seconds": 0},
        {"billing_autoclaim_interval_seconds": MAX_TTL_SECONDS + 1},
        {"billing_autoclaim_interval_seconds": True},
        {"billing_max_deliveries": 0},
        {"billing_max_deliveries": 101},
        {"billing_max_deliveries": True},
        {"reconciler_interval_seconds": 0},
        {"reconciler_interval_seconds": -5},
        {"reconciler_interval_seconds": MAX_TTL_SECONDS + 1},
        {"reconciler_interval_seconds": False},
    ],
)
def test_m4_settings_reject_out_of_range_and_boolean_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    invalid_kwargs: dict[str, object],
) -> None:
    _clean_m4_env(monkeypatch, tmp_path)
    with pytest.raises(ValidationError):
        Settings(**invalid_kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "env_name",
    [
        "BILLING_STREAM_BATCH_SIZE",
        "BILLING_BLOCK_MS",
        "BILLING_CLAIM_IDLE_MS",
        "BILLING_AUTOCLAIM_INTERVAL_SECONDS",
        "BILLING_MAX_DELIVERIES",
        "RECONCILER_INTERVAL_SECONDS",
    ],
)
def test_m4_invalid_env_never_leaks_secret_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_name: str,
) -> None:
    _clean_m4_env(monkeypatch, tmp_path)
    secret_input = "fg-accidental-secret-in-m4-worker-env-98765"
    fernet_secret = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("FERNET_KEY", fernet_secret)
    monkeypatch.setenv(env_name, secret_input)

    with pytest.raises(ValidationError) as exc_info:
        Settings()

    rendered = f"{exc_info.value}\n{exc_info.value!r}"
    assert secret_input not in rendered
    assert fernet_secret not in rendered


# ==============================================================================
# 2. 消息解析与非法字段拦截
# ==============================================================================
def test_parse_billing_message_accepts_full_6_10_3_and_bytes_fields() -> None:
    msg = parse_billing_message(
        "1700000000123-0",
        {
            "request_id": "consume:550e8400-e29b-41d4-a716-446655440000",
            "tenant_id": "42",
            "api_key_id": "7",
            "model": "gpt-4o-mini",
            "amount_micros": "12500",
            "prompt_tokens": "120",
            "completion_tokens": "80",
            "usage_source": "upstream",
            "created_at_ms": "1700000000123",
        },
    )
    assert msg.stream_id == "1700000000123-0"
    assert msg.request_id == "consume:550e8400-e29b-41d4-a716-446655440000"
    assert msg.tenant_id == 42
    assert msg.amount_micros == 12500
    assert msg.raw_fields["model"] == "gpt-4o-mini"

    msg_bytes = parse_billing_message(
        "1700000000124-0",
        {
            b"request_id": b"consume:req-bytes",
            b"tenant_id": b"1",
            b"amount_micros": str(MYSQL_BIGINT_MAX).encode("ascii"),
        },
    )
    assert msg_bytes.amount_micros == MYSQL_BIGINT_MAX


@pytest.mark.parametrize(
    "bad_fields",
    [
        None,
        {},
        {"tenant_id": "1", "amount_micros": "100"},  # 缺 request_id
        {"request_id": "", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "consume:", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "consume:   ", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "consume: bad-space ", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "recharge:1:idem", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "consume:a\x00b", "tenant_id": "1", "amount_micros": "100"},
        {"request_id": "consume:" + "x" * 185, "tenant_id": "1", "amount_micros": "100"},  # > 191
        {"request_id": "consume:ok", "tenant_id": "0", "amount_micros": "100"},
        {"request_id": "consume:ok", "tenant_id": "-1", "amount_micros": "100"},
        {"request_id": "consume:ok", "tenant_id": "١٢", "amount_micros": "100"},  # 非 ASCII 数字
        {"request_id": "consume:ok", "tenant_id": str(MYSQL_BIGINT_MAX + 1), "amount_micros": "1"},
        {"request_id": "consume:ok", "tenant_id": "1", "amount_micros": "0"},
        {"request_id": "consume:ok", "tenant_id": "1", "amount_micros": "-500"},
        {"request_id": "consume:ok", "tenant_id": "1", "amount_micros": "12.34"},
        {"request_id": "consume:ok", "tenant_id": "1", "amount_micros": str(MYSQL_BIGINT_MAX + 1)},
    ],
)
def test_parse_billing_message_rejects_malformed_or_poison_fields(
    bad_fields: Mapping[str, Any] | None,
) -> None:
    with pytest.raises(InvalidBillingMessageError):
        parse_billing_message("1700000000000-0", bad_fields)


# ==============================================================================
# 3. XTRIM MINID 安全裁剪边界纯函数
# ==============================================================================
def test_stream_id_parsing_and_safe_trim_minid_boundaries() -> None:
    assert parse_stream_id("1700000000000-0") == (1700000000000, 0)
    assert parse_stream_id(None) is None
    assert parse_stream_id("") is None
    assert parse_stream_id("invalid") is None
    assert parse_stream_id("-1-0") is None
    assert parse_stream_id("١٢-0") is None

    assert next_stream_id("1000-0") == "1000-1"
    assert next_stream_id(f"1000-{(1 << 64) - 1}") == "1001-0"

    # 尚未投递任何消息 -> 不裁剪
    assert (
        compute_safe_trim_minid(
            last_delivered_id="0-0",
            pending_count=0,
            min_pending_id=None,
        )
        is None
    )

    # 存在未 ACK Pending 消息 -> 必须以 min_pending_id 为界，保留 >= min_pending_id
    assert (
        compute_safe_trim_minid(
            last_delivered_id="1700000000500-9",
            pending_count=3,
            min_pending_id="1700000000200-2",
        )
        == "1700000000200-2"
    )

    # Pending 清零且已投递过消息 -> 推进至紧邻下一 ID，裁剪全部 <= last_delivered_id 的已确认消息
    assert (
        compute_safe_trim_minid(
            last_delivered_id="1700000000500-9",
            pending_count=0,
            min_pending_id=None,
        )
        == "1700000000500-10"
    )


# ==============================================================================
# 4. BillingConsumer 重试计数与 DLQ 判定单测
# ==============================================================================
class _FakeConsumerRedis:
    def __init__(self, *, pending_deliveries: int = 1) -> None:
        self.pending_deliveries = pending_deliveries
        self.dlq_entries: list[dict[str, str]] = []
        self.acked_ids: list[str] = []

    async def time(self) -> tuple[int, int]:
        return (1_700_000_000, 500_000)

    async def xpending_range(
        self,
        name: str,
        groupname: str,
        min: str,
        max: str,
        count: int,
    ) -> list[dict[str, Any]]:
        assert name == BILLING_STREAM_KEY
        assert groupname == BILLING_GROUP_NAME
        assert min == max and count == 1
        return [{"message_id": min, "consumer": "c1", "times_delivered": self.pending_deliveries}]

    async def xadd(self, name: str, fields: dict[str, str]) -> str:
        assert name == BILLING_DLQ_STREAM_KEY
        self.dlq_entries.append(dict(fields))
        return "1700000000500-0"

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        assert name == BILLING_STREAM_KEY
        assert groupname == BILLING_GROUP_NAME
        self.acked_ids.extend(ids)
        return len(ids)


@asynccontextmanager
async def _dummy_session_cm() -> AsyncIterator[Any]:
    yield object()


async def test_billing_consumer_routes_poison_pill_and_missing_tenant_immediately(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_redis = _FakeConsumerRedis(pending_deliveries=1)
    settings = Settings(billing_max_deliveries=5)
    consumer = BillingConsumer(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )

    caplog.set_level(logging.ERROR)
    # 1) 字段畸形消息：第 1 次即转入 DLQ 并 XACK，绝不调数据库
    outcome1 = await consumer.process_entry("100-0", {"request_id": "bad", "tenant_id": "1"})
    assert outcome1 == "dlq"
    assert fake_redis.acked_ids == ["100-0"]
    assert len(fake_redis.dlq_entries) == 1
    assert fake_redis.dlq_entries[0]["original_stream_id"] == "100-0"
    assert fake_redis.dlq_entries[0]["deliveries"] == "1"
    assert "invalid_request_id" in fake_redis.dlq_entries[0]["error_reason"]

    # 2) 租户不存在（不可恢复异常）：第 1 次即转入 DLQ 并 XACK
    async def _raise_missing_tenant(self: Any, **kwargs: Any) -> ConsumeSinkResult:
        raise TenantNotFoundForBillingError(
            tenant_id=kwargs["tenant_id"],
            request_id=kwargs["request_id"],
        )

    monkeypatch.setattr(
        "fluxgate.workers.billing_consumer.BillingSinkRepository.apply_consume",
        _raise_missing_tenant,
    )
    outcome2 = await consumer.process_entry(
        "101-0",
        {"request_id": "consume:req-missing-t", "tenant_id": "999", "amount_micros": "50"},
    )
    assert outcome2 == "dlq"
    assert fake_redis.acked_ids == ["100-0", "101-0"]
    assert fake_redis.dlq_entries[1]["tenant_id"] == "999"
    assert "tenant_not_found" in fake_redis.dlq_entries[1]["error_reason"]
    assert any(
        getattr(rec, "event", None) == "billing_dlq_routed" and rec.levelname == "ERROR"
        for rec in caplog.records
    )


async def test_billing_consumer_transient_error_combines_xpending_and_local_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_redis = _FakeConsumerRedis(pending_deliveries=1)
    settings = Settings(billing_max_deliveries=3)
    consumer = BillingConsumer(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
    )

    async def _raise_transient(self: Any, **_kwargs: Any) -> ConsumeSinkResult:
        raise ConnectionError("transient db blip")

    monkeypatch.setattr(
        "fluxgate.workers.billing_consumer.BillingSinkRepository.apply_consume",
        _raise_transient,
    )

    payload = {"request_id": "consume:req-transient", "tenant_id": "1", "amount_micros": "200"}

    # 第 1、2 次失败保留在 PEL（不 ACK、不进 DLQ）
    assert await consumer.process_entry("200-0", payload) == "retried"
    assert await consumer.process_entry("200-0", payload) == "retried"
    assert fake_redis.acked_ids == []
    assert fake_redis.dlq_entries == []

    # 第 3 次达到 billing_max_deliveries=3 -> 转入 DLQ 并 XACK
    assert await consumer.process_entry("200-0", payload) == "dlq"
    assert fake_redis.acked_ids == ["200-0"]
    assert len(fake_redis.dlq_entries) == 1
    assert fake_redis.dlq_entries[0]["deliveries"] == "3"
    assert fake_redis.dlq_entries[0]["error_reason"] == "max_deliveries_exceeded:ConnectionError"

    # 新启动的消费者实例遇到 XPENDING times_delivered 已达上限的消息失败时，首次本地尝试即进 DLQ
    fake_redis_claimed = _FakeConsumerRedis(pending_deliveries=3)
    consumer2 = BillingConsumer(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis_claimed,  # type: ignore[arg-type]
        settings,
    )
    assert await consumer2.process_entry("201-0", payload) == "dlq"
    assert fake_redis_claimed.dlq_entries[0]["deliveries"] == "3"


# ==============================================================================
# 5. Reconciler 乐观 CAS 指纹比对与重试逻辑单测
# ==============================================================================
class _FakeRegistry:
    def __init__(self, responses: list[int]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, list[str], list[Any]]] = []

    async def run(self, name: str, keys: Any = (), args: Any = ()) -> Any:
        self.calls.append((name, list(keys), list(args)))
        return self._responses.pop(0)


async def test_reconciler_optimistic_cas_skips_clean_and_retries_on_fingerprint_conflict(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # 场景 A：期望余额 == 当前 Redis 余额 -> 不触发 Lua 覆盖
    reg_clean = _FakeRegistry([])
    reconciler_clean = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=reg_clean,  # type: ignore[arg-type]
    )

    async def _fp_clean(_tid: int) -> TenantRedisFingerprint:
        return TenantRedisFingerprint(
            tenant_id=7,
            has_balance_key=True,
            raw_balance="60000",
            current_balance=60_000,
            inflight_sum=25_000,
            inflight_count=1,
            reservation_keys=("quota:reservation:r1",),
            stream_count_for_tid=2,
            last_stream_id="1700-1",
            stream_consumes=(("consume:persisted", 10_000), ("consume:unpersisted", 15_000)),
        )

    async def _snap_clean(
        self: Any,
        tenant_id: int,
        stream_request_ids: Any = (),
    ) -> TenantReconcileSnapshot:
        assert tenant_id == 7
        assert list(stream_request_ids) == ["consume:persisted", "consume:unpersisted"]
        return TenantReconcileSnapshot(
            tenant_id=7,
            mysql_balance_micros=100_000,
            max_recharge_id=12,
            persisted_request_ids=frozenset({"consume:persisted"}),
        )

    monkeypatch.setattr(reconciler_clean, "collect_tenant_fingerprint", _fp_clean)
    monkeypatch.setattr(
        "fluxgate.workers.reconciler.BillingSinkRepository.fetch_tenant_reconcile_snapshot",
        _snap_clean,
    )

    repaired, aborts = await reconciler_clean.reconcile_tenant(7)
    assert (repaired, aborts) == (False, 0)
    assert reg_clean.calls == []

    # 场景 B：余额漂移，前 2 次 CAS 返回 0（指纹并发变更），第 3 次返回 1 修复成功
    reg_retry = _FakeRegistry([0, 0, 1])
    reconciler_retry = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=reg_retry,  # type: ignore[arg-type]
    )

    async def _fp_drifted(_tid: int) -> TenantRedisFingerprint:
        return TenantRedisFingerprint(
            tenant_id=7,
            has_balance_key=False,
            raw_balance="",
            current_balance=None,
            inflight_sum=25_000,
            inflight_count=1,
            reservation_keys=("quota:reservation:r1",),
            stream_count_for_tid=2,
            last_stream_id="1700-1",
            stream_consumes=(("consume:persisted", 10_000), ("consume:unpersisted", 15_000)),
        )

    monkeypatch.setattr(reconciler_retry, "collect_tenant_fingerprint", _fp_drifted)
    caplog.set_level(logging.WARNING)

    repaired2, aborts2 = await reconciler_retry.reconcile_tenant(7)
    assert (repaired2, aborts2) == (True, 2)
    assert len(reg_retry.calls) == 3
    script_name, call_keys, call_args = reg_retry.calls[-1]
    assert script_name == QUOTA_REPAIR_BALANCE_SCRIPT
    assert call_keys == [
        "quota:balance:7",
        "quota:recharge_watermark:7",
        "quota:inflight_zset",
        "stream:billing_ledger",
        "quota:reservation:r1",
    ]
    # expected = 100000 - 15000 - 25000 = 60000, watermark = 12
    assert call_args == ["7", "0", "", "25000", "1", "1700-1", "60000", "12"]
    assert any(getattr(rec, "event", None) == "reconciler_drift_repaired" for rec in caplog.records)

    # 场景 C：连续 3 次均被并发请求打断 -> 安全放弃覆盖返回 (False, 3)
    reg_all_fail = _FakeRegistry([0, 0, 0])
    reconciler_abort = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=reg_all_fail,  # type: ignore[arg-type]
    )
    monkeypatch.setattr(reconciler_abort, "collect_tenant_fingerprint", _fp_drifted)
    assert await reconciler_abort.reconcile_tenant(7) == (False, 3)


# ==============================================================================
# 6. 停机信号处理器安装与卸载
# ==============================================================================
async def test_install_signal_handlers_registers_and_restores_cleanly() -> None:
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    restore = install_signal_handlers(loop, stop_event)
    try:
        assert not stop_event.is_set()
    finally:
        restore()


# ==============================================================================
# 7. XAUTOCLAIM 跨空页继续扫描、三元组 deleted_ids 告警与 (None, None) 防御
# ==============================================================================
class _MultiPageAutoclaimRedis(_FakeConsumerRedis):
    def __init__(self, pages: list[Any]) -> None:
        super().__init__(pending_deliveries=1)
        self._pages = list(pages)
        self.autoclaim_cursors: list[str] = []

    async def xautoclaim(
        self,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> Any:
        assert name == BILLING_STREAM_KEY
        assert groupname == BILLING_GROUP_NAME
        assert consumername
        assert min_idle_time >= 100
        assert count == 2
        self.autoclaim_cursors.append(start_id)
        return self._pages.pop(0)


async def test_reclaim_pending_continues_past_empty_page_logs_deleted_ids_and_defends_none_tuple(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pages: list[Any] = [
        # 第 1 页：前部未超期使 entries 为空，但游标非 "0-0" 且携带 deleted_ids 三元组第 3 项
        ("150-0", [], ["90-0", b"91-0"]),
        # 第 2 页：混入 redis-py 8.x 的 (None, None)、合法幽灵项 ("160-0", None) 与尾部真实孤儿消息
        (
            "200-0",
            [
                (None, None),
                ("None", None),
                ("160-0", None),
                (
                    "170-0",
                    {
                        "request_id": "consume:tail-orphan-1",
                        "tenant_id": "7",
                        "amount_micros": "450",
                    },
                ),
            ],
            [],
        ),
        # 第 3 页：模拟 next_cursor == cursor 异常卡住游标，验证防死循环退出
        ("200-0", [], []),
    ]
    fake_redis = _MultiPageAutoclaimRedis(pages)
    settings = Settings(billing_stream_batch_size=2, billing_claim_idle_ms=100)
    consumer = BillingConsumer(
        _dummy_session_cm,  # type: ignore[arg-type]
        fake_redis,  # type: ignore[arg-type]
        settings,
        consumer_name="c-paging",
    )

    persisted_calls: list[tuple[str, int, int]] = []

    async def _fake_apply(self: Any, **kwargs: Any) -> ConsumeSinkResult:
        persisted_calls.append((kwargs["request_id"], kwargs["tenant_id"], kwargs["amount_micros"]))
        return ConsumeSinkResult(
            request_id=kwargs["request_id"],
            tenant_id=kwargs["tenant_id"],
            amount_micros=kwargs["amount_micros"],
            already_processed=False,
            ledger_id=1,
            balance_after_micros=9_550,
        )

    monkeypatch.setattr(
        "fluxgate.workers.billing_consumer.BillingSinkRepository.apply_consume",
        _fake_apply,
    )
    caplog.set_level(logging.ERROR)

    stats = await consumer.reclaim_pending()
    assert fake_redis.autoclaim_cursors == ["0-0", "150-0", "200-0"]
    assert stats.fetched == 1
    assert stats.persisted == 1
    assert persisted_calls == [("consume:tail-orphan-1", 7, 450)]
    # 仅合法幽灵项 160-0 与成功落库项 170-0 被 XACK，绝未传入 "None"
    assert fake_redis.acked_ids == ["160-0", "170-0"]
    assert "None" not in fake_redis.acked_ids

    deleted_logs = [
        rec
        for rec in caplog.records
        if getattr(rec, "event", None) == "billing_pel_entries_deleted"
    ]
    assert len(deleted_logs) == 1
    assert getattr(deleted_logs[0], "deleted_ids", None) == ["90-0", "91-0"]


# ==============================================================================
# 8. Reconciler 批量初筛跳过健康租户、锁续租单调时钟截止线与中途锁丢失退出
# ==============================================================================
async def test_reconciler_run_once_skips_healthy_tenants_without_per_tenant_reconcile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reconciler = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=_FakeRegistry([]),  # type: ignore[arg-type]
    )

    async def _fake_acquire(_r: Any, _k: str, _o: str, _ttl: int) -> bool:
        return True

    async def _fake_release(_reg: Any, _k: str, _o: str) -> bool:
        return True

    async def _fake_renew(_owner: str) -> bool:
        return True

    async def _fake_reclaim(*, abort_check: Any = None) -> tuple[int, int, int]:
        _ = abort_check
        return (0, 0, 0)

    async def _fake_balances() -> dict[int, int | None]:
        # tid=1 健康（75_000 == 100_000 - 15_000 - 10_000），tid=2 漂移，tid=3 缺失余额键
        return {1: 75_000, 2: 999}

    async def _fake_inflight() -> dict[int, int]:
        return {1: 10_000}

    async def _fake_stream() -> dict[int, dict[str, int]]:
        return {1: {"consume:p1": 5_000, "consume:u1": 15_000}}

    batch_calls: list[tuple[bool, bool]] = []

    async def _fake_batch_snapshots(
        self: Any,
        tenant_ids: Any,
        stream_request_ids: Any = (),
        *,
        include_recharge_watermarks: bool = True,
        discover_funded_active_tenants: bool = False,
    ) -> dict[int, TenantReconcileSnapshot]:
        _ = (tenant_ids, stream_request_ids)
        batch_calls.append((include_recharge_watermarks, discover_funded_active_tenants))
        return {
            1: TenantReconcileSnapshot(1, 100_000, 0, frozenset({"consume:p1"})),
            2: TenantReconcileSnapshot(2, 50_000, 0, frozenset()),
            3: TenantReconcileSnapshot(3, 80_000, 0, frozenset()),
        }

    reconciled_tids: list[int] = []

    async def _spy_reconcile_tenant(
        tid: int,
        *,
        max_attempts: int = 3,
        abort_check: Any = None,
    ) -> tuple[bool, int]:
        _ = (max_attempts, abort_check)
        reconciled_tids.append(tid)
        return True, 0

    monkeypatch.setattr("fluxgate.workers.reconciler.acquire_lock", _fake_acquire)
    monkeypatch.setattr("fluxgate.workers.reconciler.release_lock", _fake_release)
    monkeypatch.setattr(reconciler, "_renew_lock_once", _fake_renew)
    monkeypatch.setattr(reconciler, "reclaim_expired_reservations", _fake_reclaim)
    monkeypatch.setattr(reconciler, "_scan_redis_balances", _fake_balances)
    monkeypatch.setattr(reconciler, "_scan_global_inflight_by_tenant", _fake_inflight)
    monkeypatch.setattr(reconciler, "_scan_stream_consumes_by_tenant", _fake_stream)
    monkeypatch.setattr(
        "fluxgate.workers.reconciler.BillingSinkRepository.fetch_tenants_reconcile_snapshots",
        _fake_batch_snapshots,
    )
    monkeypatch.setattr(reconciler, "reconcile_tenant", _spy_reconcile_tenant)

    stats = await reconciler.run_once()
    assert batch_calls == [(False, True)]
    assert stats.tenants_checked == 3
    assert stats.tenants_repaired == 2
    # 健康租户 tid=1 未进入单租户精确指纹采集与慢水位 SQL，仅 tid=2 与缺失键的 tid=3 进入
    assert reconciled_tids == [2, 3]


async def test_reconciler_lock_renewal_monotonic_deadline_and_abort_before_repair_lua(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    now_mono = 100.0

    def _clock() -> float:
        return now_mono

    reg = _FakeRegistry([1])
    reconciler = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=reg,  # type: ignore[arg-type]
        lock_ttl_ms=300,  # 0.30s TTL
        timer=_clock,
    )

    # 1) 验证 _lock_renewal_loop：未超期异常不退出 -> 成功续期刷新截止线 -> 超新截止线立即置位退出
    call_idx = 0

    async def _scripted_renew(_owner: str) -> bool:
        nonlocal call_idx, now_mono
        call_idx += 1
        if call_idx == 1:
            now_mono = 100.20  # < 初始截止线 100.30，不退出
            raise TimeoutError("transient redis jitter")
        if call_idx == 2:
            now_mono = 100.25  # 续租成功，截止线刷新至 100.55
            return True
        if call_idx == 3:
            now_mono = 100.40  # 虽超过旧截止线 100.30，但小于刷新后的 100.55，仍不退出！
            raise TimeoutError("second jitter before refreshed deadline")
        now_mono = 100.56  # >= 100.55，锁在本地单调时钟上已过期，必须立即置位退出！
        raise TimeoutError("prolonged blackout past ttl")

    async def _fast_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(reconciler, "_renew_lock_once", _scripted_renew)
    monkeypatch.setattr("fluxgate.workers.reconciler.asyncio.sleep", _fast_sleep)
    caplog.set_level(logging.WARNING)

    lost_event = asyncio.Event()
    await reconciler._lock_renewal_loop("owner-1", lost_event, initial_expires_at=100.30)
    assert lost_event.is_set()
    assert call_idx == 4
    assert any(getattr(rec, "event", None) == "reconciler_lock_lost" for rec in caplog.records)

    # 2) 验证 reconcile_tenant 在调用修复 Lua 前二次检查 abort_check，锁丢失时绝不执行修复脚本
    lock_lost_mid_tenant = False

    async def _lose_lock_before_cas(_attempt: int, _fp: TenantRedisFingerprint) -> None:
        nonlocal lock_lost_mid_tenant
        lock_lost_mid_tenant = True

    reconciler_abort = Reconciler(
        _dummy_session_cm,  # type: ignore[arg-type]
        object(),  # type: ignore[arg-type]
        Settings(),
        registry=reg,  # type: ignore[arg-type]
        on_before_cas_hook=_lose_lock_before_cas,
    )

    async def _fp_missing(_tid: int) -> TenantRedisFingerprint:
        return TenantRedisFingerprint(
            tenant_id=9,
            has_balance_key=False,
            raw_balance="",
            current_balance=None,
            inflight_sum=0,
            inflight_count=0,
            reservation_keys=(),
            stream_count_for_tid=0,
            last_stream_id="0-0",
            stream_consumes=(),
        )

    async def _snap_9(
        self: Any,
        tenant_id: int,
        stream_request_ids: Any = (),
    ) -> TenantReconcileSnapshot:
        _ = stream_request_ids
        return TenantReconcileSnapshot(tenant_id, 50_000, 3, frozenset())

    monkeypatch.setattr(reconciler_abort, "collect_tenant_fingerprint", _fp_missing)
    monkeypatch.setattr(
        "fluxgate.workers.reconciler.BillingSinkRepository.fetch_tenant_reconcile_snapshot",
        _snap_9,
    )

    repaired, aborts = await reconciler_abort.reconcile_tenant(
        9,
        abort_check=lambda: lock_lost_mid_tenant,
    )
    assert (repaired, aborts) == (False, 0)
    assert reg.calls == []
