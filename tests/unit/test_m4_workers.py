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
