"""M5-任务B 集成测试：真实 Redis ``stream:request_logs`` -> ``LogBatchWriter`` 批量落库 MySQL 8.0。

覆盖验收门禁：
1. 按 ``quota_settle.lua`` 17 字段格式向真实 Redis 灌入流式成功、非流式成功、
   全熔断首包前 503（空 ``channel_id`` / 空 ``ttft_ms`` / ``usage_source="none"``）、
   跨渠道故障转移（``fallback_count="2"`` / ``usage_source="estimated"``）与畸形毒丸消息；
2. ``LogBatchWriter`` 单条多值批量落库真实 MySQL 8.0 ``request_logs`` 表，逐列断言值与类型，
   并验证毒丸隔离 ``XACK`` 不阻塞同批合法消息；
3. 模拟崩溃消费者遗留未 ACK PEL 消息（含前段未超期消息遮挡尾部超期孤儿消息），验证 ``XAUTOCLAIM``
   完整游标循环接管落库，以及 ``stop_event`` 优雅停机排空残余内存缓冲；
4. 验证 ``Reconciler.run_once()`` 在真实 Redis 中准确桥接写入 ``metrics:reconciler`` Hash。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from fluxgate.config import Settings
from fluxgate.storage.mysql.models import RequestLog
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.tenants import TenantRepository
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker
from fluxgate.storage.redis.client import close_redis, create_redis_client
from fluxgate.storage.redis.lua_registry import get_lua_registry
from fluxgate.workers.log_batch_writer import LOG_GROUP_NAME, LOG_STREAM_KEY, LogBatchWriter
from fluxgate.workers.reconciler import (
    BALANCE_KEY_PREFIX,
    INFLIGHT_ZSET_KEY,
    RECONCILER_METRICS_KEY,
    RESERVATION_KEY_PREFIX,
    Reconciler,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def m5_log_env() -> AsyncIterator[
    tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis]
]:
    settings = Settings()
    engine = create_mysql_engine(settings)
    session_factory = create_sessionmaker(engine)
    redis_client = create_redis_client(settings)
    await get_lua_registry(redis_client).preload()
    try:
        yield settings, engine, session_factory, redis_client
    finally:
        await close_redis(redis_client)
        await close_mysql(engine)


def _stream_log_17(**overrides: str) -> dict[str, str]:
    payload = {
        "request_id": f"req-{uuid.uuid4().hex[:10]}",
        "internal_request_id": str(uuid.uuid4()),
        "tenant_id": "1",
        "api_key_id": "10",
        "model": "gpt-4o-mini",
        "channel_id": "2",
        "prompt_tokens": "150",
        "completion_tokens": "60",
        "usage_source": "upstream",
        "cost_micros": "4200",
        "ttft_ms": "38",
        "latency_ms": "240",
        "is_stream": "1",
        "fallback_count": "0",
        "status_code": "200",
        "outcome": "completed",
        "created_at_ms": "1732953600123",
    }
    payload.update(overrides)
    return payload


async def test_log_batch_writer_persists_all_17_field_variants_and_isolates_poison_pills(
    m5_log_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    base_settings, _engine, session_factory, redis_client = m5_log_env
    settings = Settings(
        mysql_dsn=base_settings.mysql_dsn,
        redis_url=base_settings.redis_url,
        log_writer_batch_size=4,
        log_writer_flush_interval_ms=200,
    )
    writer = LogBatchWriter(session_factory, redis_client, settings, consumer_name="m5-itest-w1")
    await writer.ensure_group()

    # 1. 流式成功
    await redis_client.xadd(
        LOG_STREAM_KEY,
        _stream_log_17(
            request_id="req-stream-ok",
            tenant_id="101",
            api_key_id="201",
            model="gpt-4o",
            channel_id="301",
            prompt_tokens="120",
            completion_tokens="85",
            usage_source="upstream",
            cost_micros="5100",
            ttft_ms="42",
            latency_ms="310",
            is_stream="1",
            fallback_count="0",
            status_code="200",
            outcome="completed",
            created_at_ms="1732953600125",
        ),  # type: ignore[arg-type]
    )
    # 2. 混入单条毒丸（is_stream 非法）
    await redis_client.xadd(
        LOG_STREAM_KEY,
        _stream_log_17(request_id="req-poison-1", is_stream="invalid_bool"),  # type: ignore[arg-type]
    )
    # 3. 非流式成功（ttft_ms=""）
    await redis_client.xadd(
        LOG_STREAM_KEY,
        _stream_log_17(
            request_id="req-sync-ok",
            tenant_id="101",
            api_key_id="201",
            model="gpt-4o-mini",
            channel_id="302",
            ttft_ms="",
            latency_ms="180",
            is_stream="0",
            status_code="200",
            created_at_ms="1732953601500",
        ),  # type: ignore[arg-type]
    )
    # 4. 全渠道熔断 503（空 channel_id/ttft_ms、usage_source="none"、request_id 回退 internal）
    await redis_client.xadd(
        LOG_STREAM_KEY,
        _stream_log_17(
            request_id="",
            internal_request_id="internal-fallback-503",
            tenant_id="102",
            api_key_id="",
            model="deepseek-chat",
            channel_id="",
            prompt_tokens="0",
            completion_tokens="0",
            usage_source="none",
            cost_micros="0",
            ttft_ms="",
            latency_ms="5",
            is_stream="1",
            fallback_count="0",
            status_code="503",
            outcome="upstream_error",
            created_at_ms="1732953602000",
        ),  # type: ignore[arg-type]
    )
    # 5. 首包前故障转移 2 次后流式中途断连估算计费（fallback_count="2"、usage_source="estimated"）
    await redis_client.xadd(
        LOG_STREAM_KEY,
        _stream_log_17(
            request_id="req-failover-2",
            tenant_id="102",
            api_key_id="205",
            model="deepseek-chat",
            channel_id="303",
            prompt_tokens="200",
            completion_tokens="35",
            usage_source="estimated",
            cost_micros="1900",
            ttft_ms="95",
            latency_ms="640",
            is_stream="1",
            fallback_count="2",
            status_code="499",
            outcome="client_disconnected",
            created_at_ms="1732953603750",
        ),  # type: ignore[arg-type]
    )

    # 第 1 轮读前 4 条（1 条毒丸立即 XACK，3 条入缓冲），第 2 轮读第 5 条凑满 4 条立即批量落库！
    s1 = await writer.read_and_process_once(block_ms=50)
    assert s1.malformed_dropped == 1
    assert writer.buffered_count == 3

    s2 = await writer.read_and_process_once(block_ms=50)
    assert s2.persisted == 4
    assert writer.buffered_count == 0

    pending = await redis_client.xpending(LOG_STREAM_KEY, LOG_GROUP_NAME)
    assert int(pending["pending"]) == 0

    async with session_factory() as session:
        rows = (await session.scalars(select(RequestLog).order_by(RequestLog.id.asc()))).all()

    assert len(rows) == 4
    by_req = {r.request_id: r for r in rows}

    r_stream = by_req["req-stream-ok"]
    assert r_stream.tenant_id == 101
    assert r_stream.api_key_id == 201
    assert r_stream.channel_id == 301
    assert r_stream.ttft_ms == 42
    assert r_stream.is_stream is True
    assert r_stream.created_at == datetime(2024, 11, 30, 8, 0, 0, 125000, tzinfo=UTC)

    r_sync = by_req["req-sync-ok"]
    assert r_sync.is_stream is False
    assert r_sync.ttft_ms is None
    assert r_sync.channel_id == 302

    r_503 = by_req["internal-fallback-503"]
    assert r_503.api_key_id is None
    assert r_503.channel_id is None
    assert r_503.ttft_ms is None
    assert r_503.usage_source == "none"
    assert r_503.cost_micros == 0
    assert r_503.status_code == 503

    r_fb = by_req["req-failover-2"]
    assert r_fb.fallback_count == 2
    assert r_fb.usage_source == "estimated"
    assert r_fb.status_code == 499
    assert r_fb.created_at == datetime(2024, 11, 30, 8, 0, 3, 750000, tzinfo=UTC)


async def test_xautoclaim_orphan_recovery_graceful_stop_drain_and_reconciler_metrics_bridge(
    m5_log_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    base_settings, _engine, session_factory, redis_client = m5_log_env
    settings = Settings(
        mysql_dsn=base_settings.mysql_dsn,
        redis_url=base_settings.redis_url,
        log_writer_batch_size=10,
        log_writer_flush_interval_ms=3000,
        log_writer_claim_idle_ms=100,
    )
    writer_init = LogBatchWriter(session_factory, redis_client, settings, consumer_name="init-c")
    await writer_init.ensure_group()

    # 1) 构造前段未超期 PEL 消息 + 尾部超期孤儿 PEL 消息，验证 XAUTOCLAIM 跨前段空页接管尾部孤儿
    for idx in range(2):
        await redis_client.xadd(
            LOG_STREAM_KEY,
            _stream_log_17(request_id=f"leading-fresh-{idx}"),  # type: ignore[arg-type]
        )
    for idx in range(2):
        await redis_client.xadd(
            LOG_STREAM_KEY,
            _stream_log_17(request_id=f"orphan-{idx}"),  # type: ignore[arg-type]
        )
    pulled_fresh: Any = await redis_client.xreadgroup(
        LOG_GROUP_NAME,
        "live-c",
        {LOG_STREAM_KEY: ">"},
        count=2,
    )
    pulled_dead: Any = await redis_client.xreadgroup(
        LOG_GROUP_NAME,
        "dead-c",
        {LOG_STREAM_KEY: ">"},
        count=2,
    )
    assert len(pulled_fresh[0][1]) == 2 and len(pulled_dead[0][1]) == 2
    await asyncio.sleep(0.15)
    # 刷新前段 live-c 消息的空闲时间，使其 idle < 100ms（当页为空），尾部孤儿 idle >= 150ms
    for sid, _fields in pulled_fresh[0][1]:
        await redis_client.xclaim(LOG_STREAM_KEY, LOG_GROUP_NAME, "live-c", 0, [sid])

    # 再写入 3 条未投递新消息（小于 batch_size=10 且远未到 3000ms，验证停机排空残余缓冲！）
    for idx in range(3):
        await redis_client.xadd(
            LOG_STREAM_KEY,
            _stream_log_17(request_id=f"residual-{idx}"),  # type: ignore[arg-type]
        )

    from fluxgate.workers import _create_log_stream_reader_redis

    log_stream_redis = _create_log_stream_reader_redis(settings)
    try:
        stop_event = asyncio.Event()
        # batch_size=2 检验 XAUTOCLAIM 翻过前段未超期空页，随后验证残余缓冲停机排空
        paging_settings = Settings(
            mysql_dsn=base_settings.mysql_dsn,
            redis_url=base_settings.redis_url,
            log_writer_batch_size=2,
            log_writer_flush_interval_ms=3000,
            log_writer_claim_idle_ms=100,
        )
        pager = LogBatchWriter(session_factory, redis_client, paging_settings, consumer_name="pg-c")
        reclaim_stats = await pager.reclaim_pending()
        assert reclaim_stats.persisted == 2

        survivor = LogBatchWriter(
            session_factory,
            redis_client,
            settings,
            stream_redis=log_stream_redis,
            consumer_name="survivor-c",
        )
        run_task = asyncio.create_task(survivor.run(stop_event))

        for _ in range(50):
            if survivor.buffered_count == 3:
                break
            await asyncio.sleep(0.02)
        assert survivor.buffered_count == 3

        # 置位 stop_event 并推入 1 条唤醒消息（4 条 < 10 且未满 3000ms，纯靠 finally 排空！）
        stop_event.set()
        await redis_client.xadd(
            LOG_STREAM_KEY,
            _stream_log_17(request_id="residual-wakeup"),  # type: ignore[arg-type]
        )
        await asyncio.wait_for(run_task, timeout=5.0)
    finally:
        await close_redis(log_stream_redis)

    # 清理模拟在线的 live-c 2 条消息后断言 PEL 清零
    await redis_client.xack(
        LOG_STREAM_KEY,
        LOG_GROUP_NAME,
        *(sid for sid, _ in pulled_fresh[0][1]),
    )
    pending_after = await redis_client.xpending(LOG_STREAM_KEY, LOG_GROUP_NAME)
    assert int(pending_after["pending"]) == 0

    async with session_factory() as session:
        persisted_reqs = set(await session.scalars(select(RequestLog.request_id)))
    assert persisted_reqs == {
        "orphan-0",
        "orphan-1",
        "residual-0",
        "residual-1",
        "residual-2",
        "residual-wakeup",
    }

    # 2) 验证 Reconciler.run_once() 在真实 Redis 上写入 metrics:reconciler Hash
    sec, usec = await redis_client.time()
    now_ms = int(sec) * 1000 + int(usec) // 1000

    async with session_factory() as session:
        t = await TenantRepository(session).create(name="m5-metrics-bridge-tenant")
        await session.commit()
        tid = t.id
    async with session_factory() as session:
        await LedgerRepository(session).recharge(
            tenant_id=tid,
            amount_micros=100_000,
            idempotency_key="m5-rch-1",
        )

    # 构造 1 条超期预占（回收 20_000）+ 余额漂移（55_000 -> 回收后 75_000，与 MySQL 差 25_000）
    exp_req = f"m5-exp-{uuid.uuid4().hex[:8]}"
    await redis_client.set(f"{BALANCE_KEY_PREFIX}{tid}", "55000")
    await redis_client.hset(
        f"{RESERVATION_KEY_PREFIX}{exp_req}",
        mapping={
            "tenant_id": str(tid),
            "api_key_id": "1",
            "model": "gpt-4o",
            "max_freeze": "20000",
            "est_tokens": "50",
            "tpm_limit": "10000",
            "created_at_ms": str(now_ms - 60_000),
        },
    )
    await redis_client.zadd(INFLIGHT_ZSET_KEY, {exp_req: now_ms - 5_000})

    reconciler = Reconciler(session_factory, redis_client, base_settings)
    r_stats = await reconciler.run_once()
    assert r_stats.lock_acquired is True
    assert r_stats.reclaimed_count == 1
    assert r_stats.drift_detected_count == 1
    assert r_stats.drift_repaired_count == 1
    assert r_stats.max_abs_drift_micros == 25_000

    metrics_hash = await redis_client.hgetall(RECONCILER_METRICS_KEY)
    assert metrics_hash["reclaimed_total"] == "1"
    assert metrics_hash["drift_detected_total"] == "1"
    assert metrics_hash["drift_repaired_total"] == "1"
    assert metrics_hash["last_max_abs_drift_micros"] == "25000"
    assert int(metrics_hash["last_run_timestamp_ms"]) >= now_ms
