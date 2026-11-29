"""M4 异步账务消费集成测试（依赖真实 MySQL 8.0 + Redis 7）。

覆盖验收门禁：
1. 50 条不同消费消息准确扣减 ``tenants.balance_micros`` 并生成 50 条严格递减的 ``CONSUME`` 流水；
2. 同一 ``request_id`` 重复投递与双消费者并发撞 ``uk_request_id`` 回滚 ``UPDATE``、只扣一次；
3. 同租户并发充值与并发消费零死锁、精确一致，且 BIGINT 下溢越界返回不可恢复异常直达 DLQ；
4. 真实子进程 Worker 读取消息后强杀（``taskkill /F``）滞留 PEL，由第二实例 ``XAUTOCLAIM`` 完整接管；
5. 毒丸消息与瞬时故障超 ``billing_max_deliveries`` 转入 ``stream:billing_dlq`` 且不阻塞正常消息；
6. 真实 Redis ``XTRIM MINID`` 精确安全裁剪：仅清理已确认旧消息，未 ACK 与未读消息 100% 完好。
"""

import asyncio
import logging
import os
import subprocess
import sys
import textwrap
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from fluxgate.config import Settings
from fluxgate.storage.mysql.models import LedgerChangeType, QuotaLedger, Tenant
from fluxgate.storage.mysql.repositories.billing_sink import (
    BillingSinkRepository,
    ConsumeSinkResult,
)
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.tenants import TenantRepository
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker
from fluxgate.storage.redis.client import close_redis, create_redis_client
from fluxgate.workers.billing_consumer import (
    BILLING_DLQ_STREAM_KEY,
    BILLING_GROUP_NAME,
    BILLING_STREAM_KEY,
    BillingConsumer,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
async def m4_storage() -> AsyncIterator[
    tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis]
]:
    settings = Settings()
    engine = create_mysql_engine(settings)
    session_factory = create_sessionmaker(engine)
    redis_client = create_redis_client(settings)
    try:
        yield settings, engine, session_factory, redis_client
    finally:
        await close_redis(redis_client)
        await close_mysql(engine)


async def _create_funded_tenant(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    name: str,
    initial_balance_micros: int,
) -> int:
    async with session_factory() as session:
        tenants = TenantRepository(session)
        tenant = await tenants.create(name=name)
        tenant_id = tenant.id
        await session.commit()

    if initial_balance_micros > 0:
        async with session_factory() as session:
            ledgers = LedgerRepository(session)
            await ledgers.recharge(
                tenant_id=tenant_id,
                amount_micros=initial_balance_micros,
                idempotency_key=f"init-{uuid.uuid4().hex}",
            )
    return tenant_id


def _build_stream_payload(
    *,
    request_id: str,
    tenant_id: int,
    amount_micros: int,
    api_key_id: int = 1,
    model: str = "gpt-4o-mini",
) -> dict[str, str]:
    return {
        "request_id": request_id,
        "tenant_id": str(tenant_id),
        "api_key_id": str(api_key_id),
        "model": model,
        "amount_micros": str(amount_micros),
        "prompt_tokens": "100",
        "completion_tokens": "50",
        "usage_source": "upstream",
        "created_at_ms": "1700000000000",
    }


async def test_50_distinct_consumes_strictly_decreasing_balance_and_concurrent_idempotency(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    settings, _engine, session_factory, redis_client = m4_storage
    initial_balance = 5_000_000
    tenant_id = await _create_funded_tenant(
        session_factory,
        name="m4-50-consumes",
        initial_balance_micros=initial_balance,
    )

    amounts = [1_000 + idx * 37 for idx in range(50)]
    for idx, amount in enumerate(amounts):
        await redis_client.xadd(
            BILLING_STREAM_KEY,
            _build_stream_payload(
                request_id=f"consume:batch50-{idx:03d}-{uuid.uuid4().hex[:8]}",
                tenant_id=tenant_id,
                amount_micros=amount,
            ),  # type: ignore[arg-type]
        )

    consumer = BillingConsumer(session_factory, redis_client, settings)
    await consumer.ensure_group()
    stats = await consumer.read_and_process_once(block_ms=None)
    assert stats.fetched == 50
    assert stats.persisted == 50
    assert stats.deduplicated == 0
    assert stats.routed_to_dlq == 0

    async with session_factory() as session:
        bal = await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tenant_id))
        assert bal == initial_balance - sum(amounts)

        consume_rows = (
            await session.scalars(
                select(QuotaLedger)
                .where(
                    QuotaLedger.tenant_id == tenant_id,
                    QuotaLedger.change_type == LedgerChangeType.CONSUME.value,
                )
                .order_by(QuotaLedger.id.asc())
            )
        ).all()

    assert len(consume_rows) == 50
    running = initial_balance
    for row in consume_rows:
        running -= row.amount_micros
        assert row.balance_after_micros == running
    assert [r.balance_after_micros for r in consume_rows] == sorted(
        [r.balance_after_micros for r in consume_rows],
        reverse=True,
    )

    # 并发幂等竞态测试：10 个独立会话同时消费同一 request_id，撞 uk_request_id 必须回滚 UPDATE
    dup_req_id = f"consume:race-{uuid.uuid4().hex}"
    dup_amount = 77_777

    async def _concurrent_sink_call() -> ConsumeSinkResult:
        async with session_factory() as s:
            return await BillingSinkRepository(s).apply_consume(
                request_id=dup_req_id,
                tenant_id=tenant_id,
                amount_micros=dup_amount,
            )

    race_results = await asyncio.gather(*(_concurrent_sink_call() for _ in range(10)))
    assert sum(1 for r in race_results if not r.already_processed) == 1
    assert sum(1 for r in race_results if r.already_processed) == 9

    # 再通过 Stream 重复投递同一 request_id + 双消费者 XAUTOCLAIM 竞态消费
    stream_race_req_id = f"consume:stream-race-{uuid.uuid4().hex}"
    stream_race_amount = 33_333
    msg_id = str(
        await redis_client.xadd(
            BILLING_STREAM_KEY,
            _build_stream_payload(
                request_id=stream_race_req_id,
                tenant_id=tenant_id,
                amount_micros=stream_race_amount,
            ),  # type: ignore[arg-type]
        )
    )
    # 模拟消费者 A 拉取但未 ACK，随后与消费者 B 的 XAUTOCLAIM 同时落库
    raw_pull: Any = await redis_client.xreadgroup(
        BILLING_GROUP_NAME,
        "stalled-c1",
        {BILLING_STREAM_KEY: ">"},
        count=1,
    )
    assert raw_pull and str(raw_pull[0][1][0][0]) == msg_id
    pulled_fields: dict[str, str] = raw_pull[0][1][0][1]

    fast_settings = Settings(billing_claim_idle_ms=100)
    consumer_a = BillingConsumer(session_factory, redis_client, fast_settings, consumer_name="ca")
    consumer_b = BillingConsumer(session_factory, redis_client, fast_settings, consumer_name="cb")
    await asyncio.sleep(0.15)

    out_a, stats_b = await asyncio.gather(
        consumer_a.process_entry(msg_id, pulled_fields),
        consumer_b.reclaim_pending(),
    )
    assert {out_a} <= {"persisted", "deduplicated"}
    assert stats_b.persisted + stats_b.deduplicated == 1

    async with session_factory() as session:
        final_bal = await session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
        assert final_bal == initial_balance - sum(amounts) - dup_amount - stream_race_amount


async def test_concurrent_recharges_and_consumes_same_tenant_zero_deadlocks(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    _settings, _engine, session_factory, _redis = m4_storage
    initial_balance = 1_000_000
    tenant_id = await _create_funded_tenant(
        session_factory,
        name="m4-no-deadlock",
        initial_balance_micros=initial_balance,
    )

    recharge_amounts = [10_000 + i * 100 for i in range(25)]
    consume_amounts = [4_000 + i * 50 for i in range(25)]

    async def _do_recharge(idx: int, amt: int) -> None:
        async with session_factory() as s:
            await LedgerRepository(s).recharge(
                tenant_id=tenant_id,
                amount_micros=amt,
                idempotency_key=f"conc-rch-{idx}-{uuid.uuid4().hex}",
            )

    async def _do_consume(idx: int, amt: int) -> None:
        async with session_factory() as s:
            await BillingSinkRepository(s).apply_consume(
                request_id=f"consume:conc-csm-{idx}-{uuid.uuid4().hex}",
                tenant_id=tenant_id,
                amount_micros=amt,
            )

    tasks = [
        *(_do_recharge(i, a) for i, a in enumerate(recharge_amounts)),
        *(_do_consume(i, a) for i, a in enumerate(consume_amounts)),
    ]
    await asyncio.gather(*tasks)

    expected = initial_balance + sum(recharge_amounts) - sum(consume_amounts)
    async with session_factory() as session:
        actual = await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tenant_id))
        total_ledgers = (
            await session.scalars(select(QuotaLedger.id).where(QuotaLedger.tenant_id == tenant_id))
        ).all()
    assert actual == expected
    # 1 笔初始充值 + 25 笔并发充值 + 25 笔并发消费 = 51 笔流水
    assert len(total_ledgers) == 51


def _hard_kill_process(pid: int) -> None:
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(pid)],
            capture_output=True,
            check=False,
        )
    else:
        import signal

        os.kill(pid, signal.SIGKILL)


async def test_real_subprocess_hard_kill_and_xautoclaim_zero_loss_zero_double_charge(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    tmp_path: Path,
) -> None:
    settings, _engine, session_factory, redis_client = m4_storage
    initial_balance = 2_000_000
    tenant_id = await _create_funded_tenant(
        session_factory,
        name="m4-kill-worker",
        initial_balance_micros=initial_balance,
    )

    # 写入 20 条消息：子进程读前 12 条（前 5 条落库未 XACK、后 7 条未落库即被强杀），后 8 条未读
    message_amounts = [2_500 + i * 100 for i in range(20)]
    for i, amt in enumerate(message_amounts):
        await redis_client.xadd(
            BILLING_STREAM_KEY,
            _build_stream_payload(
                request_id=f"consume:killtest-{i:02d}-{uuid.uuid4().hex[:8]}",
                tenant_id=tenant_id,
                amount_micros=amt,
            ),  # type: ignore[arg-type]
        )

    ready_key = "test:m4_child_worker_paused"
    child_script = tmp_path / "crash_worker_child.py"
    child_script.write_text(
        textwrap.dedent(
            """
            import asyncio
            from fluxgate.config import Settings
            from fluxgate.storage.mysql.repositories.billing_sink import BillingSinkRepository
            from fluxgate.storage.mysql.session import create_mysql_engine, create_sessionmaker
            from fluxgate.storage.redis.client import create_redis_client
            from fluxgate.workers.billing_consumer import (
                BILLING_GROUP_NAME,
                BILLING_STREAM_KEY,
                BillingConsumer,
                parse_billing_message,
            )

            async def main() -> None:
                cfg = Settings()
                engine = create_mysql_engine(cfg)
                sf = create_sessionmaker(engine)
                r = create_redis_client(cfg)
                consumer = BillingConsumer(sf, r, cfg, consumer_name="doomed-worker")
                await consumer.ensure_group()
                resp = await r.xreadgroup(
                    BILLING_GROUP_NAME,
                    "doomed-worker",
                    {BILLING_STREAM_KEY: ">"},
                    count=12,
                )
                entries = resp[0][1]
                # 前 5 条已提交 MySQL 但尚未发送 XACK，模拟落库与 XACK 之间进程崩溃！
                for sid, fields in entries[:5]:
                    msg = parse_billing_message(sid, fields)
                    async with sf() as s:
                        await BillingSinkRepository(s).apply_consume(
                            request_id=msg.request_id,
                            tenant_id=msg.tenant_id,
                            amount_micros=msg.amount_micros,
                        )
                await r.set("test:m4_child_worker_paused", "1", ex=60)
                await asyncio.sleep(120)

            asyncio.run(main())
            """
        ),
        encoding="utf-8",
    )

    env = os.environ.copy()
    py_path = f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}"
    env["PYTHONPATH"] = (
        f"{py_path}{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else py_path
    )
    env["MYSQL_DSN"] = settings.mysql_dsn
    env["REDIS_URL"] = settings.redis_url

    proc = subprocess.Popen(
        [sys.executable, str(child_script)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        for _ in range(100):
            if await redis_client.get(ready_key) == "1":
                break
            await asyncio.sleep(0.05)
        else:
            stdout, stderr = proc.communicate(timeout=5)
            pytest.fail(f"Child worker failed to reach pause point:\n{stdout}\n{stderr}")

        pending_before = await redis_client.xpending(BILLING_STREAM_KEY, BILLING_GROUP_NAME)
        assert int(pending_before["pending"]) == 12

        # 使用 taskkill /F 强杀子进程
        _hard_kill_process(proc.pid)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            _hard_kill_process(proc.pid)
            proc.wait(timeout=5)

    # 启动第二个 Worker（调小 billing_claim_idle_ms=100），验证 XAUTOCLAIM 接管 + 新消息消费
    await asyncio.sleep(0.15)
    recovery_settings = Settings(
        mysql_dsn=settings.mysql_dsn,
        redis_url=settings.redis_url,
        billing_claim_idle_ms=100,
        billing_stream_batch_size=50,
    )
    survivor = BillingConsumer(
        session_factory,
        redis_client,
        recovery_settings,
        consumer_name="survivor-worker",
    )
    claimed_stats = await survivor.reclaim_pending()
    assert claimed_stats.fetched == 12
    assert claimed_stats.deduplicated == 5
    assert claimed_stats.persisted == 7
    assert claimed_stats.routed_to_dlq == 0

    fresh_stats = await survivor.read_and_process_once(block_ms=None)
    assert fresh_stats.fetched == 8
    assert fresh_stats.persisted == 8

    pending_after = await redis_client.xpending(BILLING_STREAM_KEY, BILLING_GROUP_NAME)
    assert int(pending_after["pending"]) == 0

    async with session_factory() as session:
        final_balance = await session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
        consume_ledgers = (
            await session.scalars(
                select(QuotaLedger).where(
                    QuotaLedger.tenant_id == tenant_id,
                    QuotaLedger.change_type == LedgerChangeType.CONSUME.value,
                )
            )
        ).all()

    assert final_balance == initial_balance - sum(message_amounts)
    assert len(consume_ledgers) == 20


async def test_poison_pill_dlq_routing_and_xtrim_minid_never_deletes_unprocessed_messages(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings, _engine, session_factory, redis_client = m4_storage
    tenant_id = await _create_funded_tenant(
        session_factory,
        name="m4-dlq-and-trim",
        initial_balance_micros=500_000,
    )

    flaky_req_id = f"consume:flaky-{uuid.uuid4().hex[:8]}"
    good1_id = f"consume:good1-{uuid.uuid4().hex[:8]}"
    good2_id = f"consume:good2-{uuid.uuid4().hex[:8]}"

    # 混入：正常消息1 -> 畸形消息 -> 不存在租户消息 -> 瞬时故障消息 -> 正常消息2
    await redis_client.xadd(
        BILLING_STREAM_KEY,
        _build_stream_payload(request_id=good1_id, tenant_id=tenant_id, amount_micros=10_000),  # type: ignore[arg-type]
    )
    bad_sid = await redis_client.xadd(
        BILLING_STREAM_KEY,
        {"request_id": "invalid-prefix", "tenant_id": str(tenant_id), "amount_micros": "-5"},
    )
    missing_tid_sid = await redis_client.xadd(
        BILLING_STREAM_KEY,
        _build_stream_payload(
            request_id=f"consume:ghost-{uuid.uuid4().hex[:8]}",
            tenant_id=999_999_999,
            amount_micros=5_000,
        ),  # type: ignore[arg-type]
    )
    flaky_sid = await redis_client.xadd(
        BILLING_STREAM_KEY,
        _build_stream_payload(request_id=flaky_req_id, tenant_id=tenant_id, amount_micros=20_000),  # type: ignore[arg-type]
    )
    await redis_client.xadd(
        BILLING_STREAM_KEY,
        _build_stream_payload(request_id=good2_id, tenant_id=tenant_id, amount_micros=15_000),  # type: ignore[arg-type]
    )

    orig_apply = BillingSinkRepository.apply_consume

    async def _patched_apply(self: BillingSinkRepository, **kwargs: object) -> ConsumeSinkResult:
        if kwargs.get("request_id") == flaky_req_id:
            raise OperationalError("SELECT 1", {}, Exception("simulated transient lock timeout"))
        return await orig_apply(self, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(BillingSinkRepository, "apply_consume", _patched_apply)
    caplog.set_level(logging.ERROR)

    consumer_cfg = Settings(
        mysql_dsn=settings.mysql_dsn,
        redis_url=settings.redis_url,
        billing_max_deliveries=3,
        billing_claim_idle_ms=100,
    )
    consumer = BillingConsumer(session_factory, redis_client, consumer_cfg)
    await consumer.ensure_group()

    # 首轮读取：2 条正常成功、2 条毒丸直达 DLQ、1 条瞬时故障留在 PEL（第 1 次失败）
    round1 = await consumer.read_and_process_once(block_ms=None)
    assert round1.persisted == 2
    assert round1.routed_to_dlq == 2
    assert round1.retried == 1

    # 第 2 次投递（XAUTOCLAIM）-> 仍失败留在 PEL
    await asyncio.sleep(0.12)
    round2 = await consumer.reclaim_pending()
    assert round2.retried == 1
    assert round2.routed_to_dlq == 0

    # 第 3 次投递（达 billing_max_deliveries=3）-> 路由至 DLQ 并 XACK
    await asyncio.sleep(0.12)
    round3 = await consumer.reclaim_pending()
    assert round3.routed_to_dlq == 1

    monkeypatch.setattr(BillingSinkRepository, "apply_consume", orig_apply)

    dlq_messages: Any = await redis_client.xrange(BILLING_DLQ_STREAM_KEY)
    assert len(dlq_messages) == 3
    dlq_by_orig: dict[str, dict[str, str]] = {
        str(fields["original_stream_id"]): dict(fields) for _id, fields in dlq_messages
    }
    assert set(dlq_by_orig) == {str(bad_sid), str(missing_tid_sid), str(flaky_sid)}
    flaky_dlq = dlq_by_orig[str(flaky_sid)]
    assert flaky_dlq["deliveries"] == "3"
    assert "max_deliveries_exceeded" in flaky_dlq["error_reason"]
    assert flaky_dlq["failed_at_ms"].isdigit()
    assert sum(1 for r in caplog.records if getattr(r, "event", None) == "billing_dlq_routed") >= 3

    async with session_factory() as session:
        bal_after_dlq = await session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
    assert bal_after_dlq == 500_000 - 10_000 - 15_000

    # --- 严格验证 XTRIM MINID 安全裁剪 ---
    # 先把此前 5 条全部已 ACK 的消息裁剪干净
    trimmed_initial = await consumer.trim_stream()
    assert trimmed_initial == 5
    assert await redis_client.xlen(BILLING_STREAM_KEY) == 0

    # 写入 10 条新消息 m0..m9（每条 1000 微元）
    m_ids: list[str] = []
    for idx in range(10):
        sid = str(
            await redis_client.xadd(
                BILLING_STREAM_KEY,
                _build_stream_payload(
                    request_id=f"consume:trim-{idx:02d}-{uuid.uuid4().hex[:8]}",
                    tenant_id=tenant_id,
                    amount_micros=1_000,
                ),  # type: ignore[arg-type]
            )
        )
        m_ids.append(sid)

    # 消费并 ACK m0..m3（4 条）
    batch_1_cfg = Settings(
        mysql_dsn=settings.mysql_dsn,
        redis_url=settings.redis_url,
        billing_stream_batch_size=4,
        billing_claim_idle_ms=100,
    )
    c_batch4 = BillingConsumer(session_factory, redis_client, batch_1_cfg, consumer_name="c-trim")
    s_ack4 = await c_batch4.read_and_process_once(block_ms=None)
    assert s_ack4.persisted == 4

    # 手工用消费者组拉取 m4, m5, m6：仅落库并 ACK m5，让 m4 与 m6 留在 PEL 未确认；m7..m9 完全未读！
    pulled_mid: Any = await redis_client.xreadgroup(
        BILLING_GROUP_NAME,
        "c-trim",
        {BILLING_STREAM_KEY: ">"},
        count=3,
    )
    mid_entries: list[tuple[str, dict[str, str]]] = pulled_mid[0][1]
    assert [str(sid) for sid, _ in mid_entries] == m_ids[4:7]
    assert await c_batch4.process_entry(str(mid_entries[1][0]), mid_entries[1][1]) == "persisted"

    # 此时状态：m0..m3 已 ACK，m4 Pending(min_pending_id)，m5 已 ACK，m6 Pending，m7..m9 未读！
    trimmed_with_pending = await c_batch4.trim_stream()
    assert trimmed_with_pending == 4
    rem_raw_1: Any = await redis_client.xrange(BILLING_STREAM_KEY)
    remaining_ids = [str(sid) for sid, _ in rem_raw_1]
    assert remaining_ids == m_ids[4:]

    # 接着处理并 ACK m4 与 m6（PEL 归零，但 m7..m9 仍未读！）
    assert await c_batch4.process_entry(str(mid_entries[0][0]), mid_entries[0][1]) == "persisted"
    assert await c_batch4.process_entry(str(mid_entries[2][0]), mid_entries[2][1]) == "persisted"

    trimmed_zero_pending = await c_batch4.trim_stream()
    assert trimmed_zero_pending == 3  # m4, m5, m6 被安全清理
    rem_raw_2: Any = await redis_client.xrange(BILLING_STREAM_KEY)
    remaining_unread = [str(sid) for sid, _ in rem_raw_2]
    assert remaining_unread == m_ids[7:]  # 未读 m7, m8, m9 100% 完好！

    # 最后拉取并消费剩余未读的 m7..m9，断言总额一分不差
    s_rest = await c_batch4.read_and_process_once(block_ms=None)
    assert s_rest.persisted == 3
    assert await c_batch4.trim_stream() == 3
    assert await redis_client.xlen(BILLING_STREAM_KEY) == 0

    async with session_factory() as session:
        final_bal = await session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
    assert final_bal == 500_000 - 10_000 - 15_000 - 10 * 1_000


async def test_billing_sink_bigint_underflow_protection_and_batch_reconcile_snapshots(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    """验证极端 BIGINT 下溢越界被转化为不可恢复 BillingOutOfRangeError 且批量快照事务结束即释放。"""
    from sqlalchemy import update

    from fluxgate.storage.mysql.repositories.billing_sink import (
        MYSQL_BIGINT_MAX,
        MYSQL_BIGINT_MIN,
        BillingOutOfRangeError,
    )

    _settings, _engine, session_factory, _redis = m4_storage
    t1 = await _create_funded_tenant(session_factory, name="m4-underflow", initial_balance_micros=0)
    t2 = await _create_funded_tenant(
        session_factory, name="m4-batch-snap", initial_balance_micros=88_000
    )

    # 将 t1 余额置为接近 BIGINT 下界，扣减大额触发 MySQL 1690 BIGINT out of range
    async with session_factory() as session:
        await session.execute(
            update(Tenant).where(Tenant.id == t1).values(balance_micros=MYSQL_BIGINT_MIN + 10)
        )
        await session.commit()

    async with session_factory() as session:
        sink = BillingSinkRepository(session)
        with pytest.raises(BillingOutOfRangeError):
            await sink.apply_consume(
                request_id=f"consume:underflow-{uuid.uuid4().hex[:8]}",
                tenant_id=t1,
                amount_micros=MYSQL_BIGINT_MAX,
            )
        assert not session.in_transaction()

        snapshots = await sink.fetch_tenants_reconcile_snapshots([t1, t2, 999_999_999])
        assert not session.in_transaction()
        assert set(snapshots) == {t1, t2}
        assert snapshots[t1].mysql_balance_micros == MYSQL_BIGINT_MIN + 10
        assert snapshots[t2].mysql_balance_micros == 88_000
        assert snapshots[t2].max_recharge_id > 0


async def test_reclaim_pending_scans_across_leading_fresh_pel_entries_to_claim_trailing_orphans(
    m4_storage: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """回归【严重-1】：PEL 前导存在大批量未超期活跃消息（使首轮 XAUTOCLAIM 返回 entries==[] 但
    next_cursor != '0-0'）以及底层被 XDEL 的 PEL 条目时，单轮 reclaim_pending() 必须跨页扫到底并
    完整落库尾部超期孤儿消息，同时对 deleted_ids 记录 billing_pel_entries_deleted 错误日志。
    """
    settings, _engine, session_factory, redis_client = m4_storage
    initial_balance = 1_000_000
    tenant_id = await _create_funded_tenant(
        session_factory,
        name="m4-xautoclaim-multipage",
        initial_balance_micros=initial_balance,
    )

    # batch_size=2 -> 单次 XAUTOCLAIM COUNT 2 在 Redis 7 内部最多扫描 2 * 10 = 20 条 PEL 记录
    leading_count = 25
    trailing_amounts = [3_100, 3_200, 3_300, 3_400, 3_500]
    leading_ids: list[str] = []

    for idx in range(leading_count):
        sid = str(
            await redis_client.xadd(
                BILLING_STREAM_KEY,
                _build_stream_payload(
                    request_id=f"consume:lead-{idx:02d}-{uuid.uuid4().hex[:8]}",
                    tenant_id=tenant_id,
                    amount_micros=1_000,
                ),  # type: ignore[arg-type]
            )
        )
        leading_ids.append(sid)

    deleted_sid = str(
        await redis_client.xadd(
            BILLING_STREAM_KEY,
            _build_stream_payload(
                request_id=f"consume:xdel-{uuid.uuid4().hex[:8]}",
                tenant_id=tenant_id,
                amount_micros=9_999,
            ),  # type: ignore[arg-type]
        )
    )

    trailing_ids: list[str] = []
    for idx, amt in enumerate(trailing_amounts):
        sid = str(
            await redis_client.xadd(
                BILLING_STREAM_KEY,
                _build_stream_payload(
                    request_id=f"consume:tail-{idx:02d}-{uuid.uuid4().hex[:8]}",
                    tenant_id=tenant_id,
                    amount_micros=amt,
                ),  # type: ignore[arg-type]
            )
        )
        trailing_ids.append(sid)

    claim_cfg = Settings(
        mysql_dsn=settings.mysql_dsn,
        redis_url=settings.redis_url,
        billing_stream_batch_size=2,
        billing_claim_idle_ms=150,
    )
    survivor = BillingConsumer(
        session_factory,
        redis_client,
        claim_cfg,
        consumer_name="survivor-pager",
    )
    await survivor.ensure_group()

    # active-worker 拉取前 25 条，crashed-worker 拉取后续 1 + 5 = 6 条（均进入 PEL）
    pulled_lead: Any = await redis_client.xreadgroup(
        BILLING_GROUP_NAME,
        "active-worker",
        {BILLING_STREAM_KEY: ">"},
        count=leading_count,
    )
    assert len(pulled_lead[0][1]) == leading_count

    pulled_tail: Any = await redis_client.xreadgroup(
        BILLING_GROUP_NAME,
        "crashed-worker",
        {BILLING_STREAM_KEY: ">"},
        count=1 + len(trailing_amounts),
    )
    assert len(pulled_tail[0][1]) == 1 + len(trailing_amounts)

    # 人为 XDEL 位于 PEL 尾段前的 1 条消息，触发 Redis 7 XAUTOCLAIM 三元组 deleted_ids 返回
    await redis_client.xdel(BILLING_STREAM_KEY, deleted_sid)

    # 等待尾部孤儿消息超过 min_idle=150ms，随后仅刷新前导 25 条活跃消息的空闲时间至 ~0ms
    await asyncio.sleep(0.22)
    await redis_client.xclaim(
        BILLING_STREAM_KEY,
        BILLING_GROUP_NAME,
        "active-worker",
        min_idle_time=0,
        message_ids=leading_ids,  # type: ignore[arg-type]
    )

    # 验证首轮 XAUTOCLAIM 确实返回 (non_zero_cursor, [], [])，复现旧代码提前 break 的触发条件
    probe_raw: Any = await redis_client.xautoclaim(
        BILLING_STREAM_KEY,
        BILLING_GROUP_NAME,
        "probe-Check",
        min_idle_time=150,
        start_id="0-0",
        count=2,
    )
    assert str(probe_raw[0]) not in ("0-0", "0", "")
    assert list(probe_raw[1]) == []

    caplog.set_level(logging.ERROR)
    stats = await survivor.reclaim_pending()
    assert stats.fetched == len(trailing_amounts)
    assert stats.persisted == len(trailing_amounts)
    assert stats.routed_to_dlq == 0

    # 验证被 XDEL 的 PEL 幽灵消息被 Redis 7 三元组第 3 项捕获并记录告警日志
    assert any(
        getattr(rec, "event", None) == "billing_pel_entries_deleted"
        and deleted_sid in getattr(rec, "deleted_ids", [])
        for rec in caplog.records
    )

    # 验证尾部 5 条孤儿消息全部落库并清出 PEL，前导 25 条未超期消息仍留在 active-worker 名下
    pending_summary = await redis_client.xpending(BILLING_STREAM_KEY, BILLING_GROUP_NAME)
    assert int(pending_summary["pending"]) == leading_count
    tail_pending = await redis_client.xpending_range(
        BILLING_STREAM_KEY,
        BILLING_GROUP_NAME,
        min=trailing_ids[0],
        max=trailing_ids[-1],
        count=10,
    )
    assert tail_pending == []

    async with session_factory() as session:
        cur_balance = await session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
    assert cur_balance == initial_balance - sum(trailing_amounts)
