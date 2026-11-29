"""M4 对账与僵尸预占回收 Worker + 统一 Worker 进程入口集成测试（依赖真实 MySQL 8.0 + Redis 7）。

覆盖验收门禁：
1. ``quota_reclaim.lua`` 与阶段 1 回收：
   - 超期预占全额退回 ``max_freeze``（D5）、清理索引与并发槽、按桶 ``cap`` 封顶回补 TPM；
   - 未超期或刚被网关续租的预占绝不误回收；
   - 已结算被删的预占幂等清理残留索引并返回 ``{0, 0}``；
2. ``quota_repair_balance.lua`` 与阶段 2（1.3 资金不变式核验与无锁乐观 CAS 修复）：
   - 构造含“在途预占 + 已落库未裁剪 Stream + 未落库 Stream + 篡改余额 / 漏同步充值 / 驱逐”的现场，
     断言 ``MySQL.balance - Σ(未落库 Stream) == Redis.balance + Σ(在途预占)`` 精确到 1 微元成立，
     且 ``quota:recharge_watermark`` 同步推进；
   - 验证 ``[T_a, T_c]`` 期间发生并发预冻结变更时 CAS 自动放弃当次覆盖并重试成功；
3. 分布式锁 ``quota:lock:reconciler`` 保证双实例并发单实例执行，且长批次自动续租；
4. ``python -m fluxgate.workers`` 真实子进程启动、消费与回收闭环、收到信号优雅退出（退出码 0）。
"""

import asyncio
import logging
import os
import signal
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from fluxgate.config import Settings
from fluxgate.storage.mysql.models import Tenant
from fluxgate.storage.mysql.repositories.billing_sink import BillingSinkRepository
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.tenants import TenantRepository
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker
from fluxgate.storage.redis.client import close_redis, create_redis_client
from fluxgate.storage.redis.lua_registry import get_lua_registry
from fluxgate.workers import get_worker_ready_path
from fluxgate.workers.billing_consumer import BILLING_STREAM_KEY, BillingConsumer
from fluxgate.workers.reconciler import (
    BALANCE_KEY_PREFIX,
    INFLIGHT_ZSET_KEY,
    QUOTA_RECLAIM_SCRIPT,
    RESERVATION_KEY_PREFIX,
    WATERMARK_KEY_PREFIX,
    Reconciler,
    TenantRedisFingerprint,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
async def m4_reconcile_env() -> AsyncIterator[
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


async def _redis_now_ms(redis_client: Redis) -> int:
    sec, usec = await redis_client.time()
    return int(sec) * 1000 + int(usec) // 1000


async def _write_reservation(
    redis_client: Redis,
    *,
    req_id: str,
    tenant_id: int,
    api_key_id: int,
    max_freeze: int,
    est_tokens: int,
    tpm_limit: int,
    expire_at_ms: int,
    add_concurrency: bool = True,
) -> None:
    res_key = f"{RESERVATION_KEY_PREFIX}{req_id}"
    await redis_client.hset(
        res_key,
        mapping={
            "tenant_id": str(tenant_id),
            "api_key_id": str(api_key_id),
            "model": "gpt-4o-mini",
            "max_freeze": str(max_freeze),
            "est_tokens": str(est_tokens),
            "tpm_limit": str(tpm_limit),
            "created_at_ms": str(expire_at_ms - 60_000),
        },
    )
    await redis_client.pexpire(res_key, 86_400_000)
    await redis_client.zadd(INFLIGHT_ZSET_KEY, {req_id: expire_at_ms})
    if add_concurrency:
        await redis_client.zadd(f"conc:tenant:{tenant_id}", {req_id: expire_at_ms})


async def test_stage1_quota_reclaim_expired_active_and_settled_reservations(
    m4_reconcile_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings, _engine, session_factory, redis_client = m4_reconcile_env
    now_ms = await _redis_now_ms(redis_client)
    tid = 101
    key_id = 501

    await redis_client.set(f"{BALANCE_KEY_PREFIX}{tid}", "70000")
    # 模拟动态降额后的 TPM 桶：当前 cap=800 小于旧预占记录的 tpm_limit=1000，回补必须按 800 封顶！
    await redis_client.hset(
        f"rl:tpm:{key_id}",
        mapping={"tokens": "500.000000", "ts": str(now_ms), "cap": "800"},
    )

    expired_req = f"exp-{uuid.uuid4().hex}"
    active_req = f"act-{uuid.uuid4().hex}"
    settled_req = f"stl-{uuid.uuid4().hex}"

    # 1) 超期僵尸预占
    await _write_reservation(
        redis_client,
        req_id=expired_req,
        tenant_id=tid,
        api_key_id=key_id,
        max_freeze=30_000,
        est_tokens=600,
        tpm_limit=1000,
        expire_at_ms=now_ms - 5_000,
    )
    # 2) 未超期（或刚被续租）预占
    await _write_reservation(
        redis_client,
        req_id=active_req,
        tenant_id=tid,
        api_key_id=key_id,
        max_freeze=15_000,
        est_tokens=200,
        tpm_limit=1000,
        expire_at_ms=now_ms + 120_000,
    )
    # 3) 已结算被删但 inflight_zset 残留超期项
    await redis_client.zadd(INFLIGHT_ZSET_KEY, {settled_req: now_ms - 1_000})

    caplog.set_level(logging.WARNING)
    reconciler = Reconciler(session_factory, redis_client, settings)
    scanned, reclaimed, refunded = await reconciler.reclaim_expired_reservations()

    assert scanned == 2  # expired_req 与 settled_req
    assert reclaimed == 1
    assert refunded == 30_000

    # 验证超期项被完整清理并全额退款 + TPM 按 cap=800 封顶
    assert await redis_client.exists(f"{RESERVATION_KEY_PREFIX}{expired_req}") == 0
    assert await redis_client.zscore(INFLIGHT_ZSET_KEY, expired_req) is None
    assert await redis_client.zscore(f"conc:tenant:{tid}", expired_req) is None
    assert await redis_client.get(f"{BALANCE_KEY_PREFIX}{tid}") == "100000"
    assert float(await redis_client.hget(f"rl:tpm:{key_id}", "tokens") or "0") == pytest.approx(
        800.0
    )
    assert any(getattr(r, "event", None) == "reconciler_reclaim" for r in caplog.records)

    # 验证已结算残留项仅清理 inflight_zset，且再次直接调 Lua 幂等返回 [0, 0]
    assert await redis_client.zscore(INFLIGHT_ZSET_KEY, settled_req) is None
    dup_res = await get_lua_registry(redis_client).run(
        QUOTA_RECLAIM_SCRIPT,
        keys=[
            f"{RESERVATION_KEY_PREFIX}{expired_req}",
            f"{BALANCE_KEY_PREFIX}{tid}",
            INFLIGHT_ZSET_KEY,
            f"conc:tenant:{tid}",
            f"rl:tpm:{key_id}",
        ],
        args=[expired_req],
    )
    assert dup_res == [0, 0]

    # 验证未超期项完好无损，即使直接对其调用 quota_reclaim.lua 也返回 [0, 0]
    active_res = await get_lua_registry(redis_client).run(
        QUOTA_RECLAIM_SCRIPT,
        keys=[
            f"{RESERVATION_KEY_PREFIX}{active_req}",
            f"{BALANCE_KEY_PREFIX}{tid}",
            INFLIGHT_ZSET_KEY,
            f"conc:tenant:{tid}",
            f"rl:tpm:{key_id}",
        ],
        args=[active_req],
    )
    assert active_res == [0, 0]
    assert await redis_client.exists(f"{RESERVATION_KEY_PREFIX}{active_req}") == 1
    assert await redis_client.zscore(f"conc:tenant:{tid}", active_req) is not None


async def test_stage2_complex_invariant_1_3_drift_repair_and_cas_concurrent_race(
    m4_reconcile_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings, _engine, session_factory, redis_client = m4_reconcile_env
    now_ms = await _redis_now_ms(redis_client)

    # 创建租户 T1（篡改余额 + 漏同步充值 + 在途预占 + 已落库未裁剪 Stream + 未落库 Stream）
    # 与租户 T2（quota:balance Key 被驱逐丢失 + 在途预占 + 未落库 Stream）
    async with session_factory() as session:
        t1 = await TenantRepository(session).create(name="m4-reconcile-t1")
        t2 = await TenantRepository(session).create(name="m4-reconcile-t2")
        await session.commit()
        tid1, tid2 = t1.id, t2.id

    async with session_factory() as session:
        ledgers = LedgerRepository(session)
        rch1 = await ledgers.recharge(
            tenant_id=tid1, amount_micros=100_000, idempotency_key="t1-r1"
        )
        # 漏同步到 Redis 的第二笔充值（水位应推进至 rch2.ledger_id）
        rch2 = await ledgers.recharge(tenant_id=tid1, amount_micros=35_000, idempotency_key="t1-r2")
        rch_t2 = await ledgers.recharge(
            tenant_id=tid2, amount_micros=80_000, idempotency_key="t2-r1"
        )
    assert rch2.ledger_id > rch1.ledger_id

    # T1 已落库但未裁剪的消费流水：12_000 微元 -> MySQL 余额变为 135_000 - 12_000 = 123_000
    persisted_req_id = f"consume:persisted-{uuid.uuid4().hex[:8]}"
    async with session_factory() as session:
        await BillingSinkRepository(session).apply_consume(
            request_id=persisted_req_id,
            tenant_id=tid1,
            amount_micros=12_000,
        )

    # 写入 stream:billing_ledger：含已落库项与未落库的 pend1(18_500)、pend2(4_321)、pend_t2(9_111)
    pend1_req = f"consume:pend1-{uuid.uuid4().hex[:8]}"
    pend2_req = f"consume:pend2-{uuid.uuid4().hex[:8]}"
    pend_t2_req = f"consume:pendt2-{uuid.uuid4().hex[:8]}"
    for req_id, t_id, amt in [
        (persisted_req_id, tid1, 12_000),
        (pend1_req, tid1, 18_500),
        (pend2_req, tid1, 4_321),
        (pend_t2_req, tid2, 9_111),
    ]:
        await redis_client.xadd(
            BILLING_STREAM_KEY,
            {
                "request_id": req_id,
                "tenant_id": str(t_id),
                "api_key_id": "1",
                "model": "gpt-4o-mini",
                "amount_micros": str(amt),
                "prompt_tokens": "10",
                "completion_tokens": "10",
                "usage_source": "upstream",
                "created_at_ms": str(now_ms),
            },
        )

    # 在途未超期 reservation：T1 共 15_000 + 6_179 = 21_179 微元；T2 共 10_889 微元
    await _write_reservation(
        redis_client,
        req_id=f"act1-{uuid.uuid4().hex[:8]}",
        tenant_id=tid1,
        api_key_id=1,
        max_freeze=15_000,
        est_tokens=100,
        tpm_limit=10000,
        expire_at_ms=now_ms + 300_000,
    )
    await _write_reservation(
        redis_client,
        req_id=f"act2-{uuid.uuid4().hex[:8]}",
        tenant_id=tid1,
        api_key_id=1,
        max_freeze=6_179,
        est_tokens=50,
        tpm_limit=10000,
        expire_at_ms=now_ms + 300_000,
    )
    await _write_reservation(
        redis_client,
        req_id=f"actt2-{uuid.uuid4().hex[:8]}",
        tenant_id=tid2,
        api_key_id=2,
        max_freeze=10_889,
        est_tokens=50,
        tpm_limit=10000,
        expire_at_ms=now_ms + 300_000,
    )

    # 人为篡改 T1 的 Redis 余额与旧水位；T2 的 quota:balance Key 完全缺失
    await redis_client.set(f"{BALANCE_KEY_PREFIX}{tid1}", "9999999")
    await redis_client.set(f"{WATERMARK_KEY_PREFIX}{tid1}", str(rch1.ledger_id))
    await redis_client.delete(f"{BALANCE_KEY_PREFIX}{tid2}")

    # 同时为 T1 注入一次 [T_a, T_c] 并发预冻结穿插（第 1 次 CAS 前新增 5_000 微元在途预占）
    race_injected = False
    race_freeze = 5_000

    async def _inject_concurrent_prefreeze(attempt: int, fp: TenantRedisFingerprint) -> None:
        nonlocal race_injected
        if fp.tenant_id == tid1 and attempt == 1 and not race_injected:
            race_injected = True
            await _write_reservation(
                redis_client,
                req_id=f"race-{uuid.uuid4().hex[:8]}",
                tenant_id=tid1,
                api_key_id=1,
                max_freeze=race_freeze,
                est_tokens=20,
                tpm_limit=10000,
                expire_at_ms=now_ms + 300_000,
            )

    caplog.set_level(logging.WARNING)
    reconciler = Reconciler(
        session_factory,
        redis_client,
        settings,
        on_before_cas_hook=_inject_concurrent_prefreeze,
    )
    stats = await reconciler.run_once()
    assert stats.lock_acquired is True
    assert stats.tenants_repaired == 2
    assert stats.cas_aborts == 1  # T1 第 1 次被并发预冻结打断，第 2 次重采指纹成功修复！
    assert any(getattr(r, "event", None) == "reconciler_drift_repaired" for r in caplog.records)

    # 精确到 1 微元验证 1.3 核心不变式：
    # MySQL.balance - Σ(未落库 Stream) == Redis.balance + Σ(在途 reservation)
    async with session_factory() as session:
        mysql_bal_t1 = int(
            await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tid1)) or 0
        )
        mysql_bal_t2 = int(
            await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tid2)) or 0
        )

    redis_bal_t1 = int(await redis_client.get(f"{BALANCE_KEY_PREFIX}{tid1}") or "0")
    redis_bal_t2 = int(await redis_client.get(f"{BALANCE_KEY_PREFIX}{tid2}") or "0")

    unpersisted_t1 = 18_500 + 4_321
    inflight_t1 = 15_000 + 6_179 + race_freeze
    assert mysql_bal_t1 == 123_000
    assert mysql_bal_t1 - unpersisted_t1 == redis_bal_t1 + inflight_t1
    assert redis_bal_t1 == 123_000 - 22_821 - 26_179  # 74_000
    assert await redis_client.get(f"{WATERMARK_KEY_PREFIX}{tid1}") == str(rch2.ledger_id)

    unpersisted_t2 = 9_111
    inflight_t2 = 10_889
    assert mysql_bal_t2 - unpersisted_t2 == redis_bal_t2 + inflight_t2
    assert redis_bal_t2 == 60_000
    assert await redis_client.get(f"{WATERMARK_KEY_PREFIX}{tid2}") == str(rch_t2.ledger_id)

    # 再由 BillingConsumer 把未落库消息全部消费落库，验证不变式仍然严丝合缝
    consumer = BillingConsumer(session_factory, redis_client, settings)
    await consumer.ensure_group()
    await consumer.read_and_process_once(block_ms=None)

    async with session_factory() as session:
        mysql_bal_t1_after = int(
            await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tid1)) or 0
        )
        mysql_bal_t2_after = int(
            await session.scalar(select(Tenant.balance_micros).where(Tenant.id == tid2)) or 0
        )
    assert mysql_bal_t1_after == redis_bal_t1 + inflight_t1
    assert mysql_bal_t2_after == redis_bal_t2 + inflight_t2


async def test_reconciler_distributed_lock_single_instance_and_auto_renewal(
    m4_reconcile_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    settings, _engine, session_factory, redis_client = m4_reconcile_env
    entered_lock = asyncio.Event()
    allow_finish = asyncio.Event()

    async def _hold_lock_past_initial_ttl() -> None:
        entered_lock.set()
        # 锁初始 TTL 为 180ms，持锁等待 350ms 验证后台自动续租生效，期间第二实例无法抢占
        await asyncio.sleep(0.35)
        await allow_finish.wait()

    r1 = Reconciler(
        session_factory,
        redis_client,
        settings,
        lock_ttl_ms=180,
        on_inside_lock_hook=_hold_lock_past_initial_ttl,
    )
    r2 = Reconciler(
        session_factory,
        redis_client,
        settings,
        lock_ttl_ms=180,
    )

    task1 = asyncio.create_task(r1.run_once())
    await entered_lock.wait()
    # 等过初始 180ms TTL 后再让 r2 尝试抢锁 -> 因 r1 自动续租，r2 必须返回 lock_acquired=False
    await asyncio.sleep(0.22)
    stats2 = await r2.run_once()
    assert stats2.lock_acquired is False

    allow_finish.set()
    stats1 = await task1
    assert stats1.lock_acquired is True

    # r1 释放锁后，r2 立即可正常获取锁
    stats2_after = await r2.run_once()
    assert stats2_after.lock_acquired is True


async def test_workers_module_subprocess_startup_and_graceful_shutdown(
    m4_reconcile_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
) -> None:
    settings, _engine, session_factory, redis_client = m4_reconcile_env
    now_ms = await _redis_now_ms(redis_client)

    async with session_factory() as session:
        tenant = await TenantRepository(session).create(name="m4-worker-cli")
        await session.commit()
        tid = tenant.id

    async with session_factory() as session:
        await LedgerRepository(session).recharge(
            tenant_id=tid, amount_micros=200_000, idempotency_key="cli-init"
        )

    await redis_client.set(f"{BALANCE_KEY_PREFIX}{tid}", "150000")
    expired_req = f"cli-exp-{uuid.uuid4().hex[:8]}"
    await _write_reservation(
        redis_client,
        req_id=expired_req,
        tenant_id=tid,
        api_key_id=1,
        max_freeze=50_000,
        est_tokens=100,
        tpm_limit=10000,
        expire_at_ms=now_ms - 5_000,
    )
    await redis_client.xadd(
        BILLING_STREAM_KEY,
        {
            "request_id": f"consume:cli-{uuid.uuid4().hex[:8]}",
            "tenant_id": str(tid),
            "api_key_id": "1",
            "model": "gpt-4o-mini",
            "amount_micros": "12345",
            "prompt_tokens": "10",
            "completion_tokens": "10",
            "usage_source": "upstream",
            "created_at_ms": str(now_ms),
        },
    )

    ready_path = get_worker_ready_path()
    ready_path.unlink(missing_ok=True)

    env = os.environ.copy()
    py_path = f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}"
    env["PYTHONPATH"] = (
        f"{py_path}{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else py_path
    )
    env["MYSQL_DSN"] = settings.mysql_dsn
    env["REDIS_URL"] = settings.redis_url
    env["BILLING_BLOCK_MS"] = "200"
    env["RECONCILER_INTERVAL_SECONDS"] = "2"

    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = subprocess.Popen(
        [sys.executable, "-m", "fluxgate.workers"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        creationflags=creationflags,
    )
    try:
        # 等待子进程就绪且完成账务落库与超期预占回收
        for _ in range(100):
            if ready_path.is_file():
                async with session_factory() as s:
                    cur_bal = await s.scalar(select(Tenant.balance_micros).where(Tenant.id == tid))
                res_exists = await redis_client.exists(f"{RESERVATION_KEY_PREFIX}{expired_req}")
                if cur_bal == 200_000 - 12_345 and res_exists == 0:
                    break
            await asyncio.sleep(0.1)
        else:
            pytest.fail("python -m fluxgate.workers did not complete startup/processing in time")

        # 发送优雅停机信号
        if sys.platform == "win32":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.send_signal(signal.SIGTERM)

        stdout, stderr = proc.communicate(timeout=15)
        assert proc.returncode == 0, f"Worker exited with {proc.returncode}:\n{stdout}\n{stderr}"
        assert "RuntimeWarning" not in stderr
        assert "workers_stopped" in stdout
        assert not ready_path.is_file()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


async def test_reconciler_discovers_evicted_mysql_funded_tenant_when_redis_is_completely_empty(
    m4_reconcile_env: tuple[Settings, AsyncEngine, async_sessionmaker[AsyncSession], Redis],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """回归【一般-2】：已充值活跃租户的余额键被删除且无在途请求与未裁剪 Stream 时，
    Reconciler.run_once() 能从 MySQL 主动发现并恢复余额键与充值水位，
    同时不会把从未充值的零余额空租户刷入 Redis。
    """
    settings, _engine, session_factory, redis_client = m4_reconcile_env

    async with session_factory() as session:
        funded_tenant = await TenantRepository(session).create(name="m4-evicted-funded")
        healthy_tenant = await TenantRepository(session).create(name="m4-healthy-untouched")
        empty_tenant = await TenantRepository(session).create(name="m4-never-funded")
        await session.commit()
        funded_tid, healthy_tid, empty_tid = funded_tenant.id, healthy_tenant.id, empty_tenant.id

    async with session_factory() as session:
        ledgers = LedgerRepository(session)
        r1 = await ledgers.recharge(
            tenant_id=funded_tid,
            amount_micros=60_000,
            idempotency_key="evict-r1",
        )
        r2 = await ledgers.recharge(
            tenant_id=funded_tid,
            amount_micros=35_000,
            idempotency_key="evict-r2",
        )
        r_healthy = await ledgers.recharge(
            tenant_id=healthy_tid,
            amount_micros=42_000,
            idempotency_key="healthy-r1",
        )
    assert r2.ledger_id > r1.ledger_id

    # healthy_tid 在 Redis 余额准确，funded_tid 键被清空，且无在途预占、无 Stream 消息
    await redis_client.set(f"{BALANCE_KEY_PREFIX}{healthy_tid}", "42000")
    await redis_client.set(f"{WATERMARK_KEY_PREFIX}{healthy_tid}", str(r_healthy.ledger_id))
    await redis_client.delete(
        f"{BALANCE_KEY_PREFIX}{funded_tid}",
        f"{WATERMARK_KEY_PREFIX}{funded_tid}",
        INFLIGHT_ZSET_KEY,
        BILLING_STREAM_KEY,
    )

    reconciled_calls: list[int] = []
    reconciler = Reconciler(session_factory, redis_client, settings)
    orig_reconcile_tenant = reconciler.reconcile_tenant

    async def _spy_reconcile(
        tenant_id: int,
        *,
        max_attempts: int = 3,
        abort_check: object = None,
    ) -> tuple[bool, int]:
        reconciled_calls.append(tenant_id)
        return await orig_reconcile_tenant(
            tenant_id,
            max_attempts=max_attempts,
            abort_check=abort_check,  # type: ignore[arg-type]
        )

    monkeypatch.setattr(reconciler, "reconcile_tenant", _spy_reconcile)

    stats = await reconciler.run_once()
    assert stats.lock_acquired is True
    assert stats.tenants_checked == 2  # funded_tid + healthy_tid（empty_tid 未充值零余额不纳入）
    assert stats.tenants_repaired == 1
    assert reconciled_calls == [funded_tid]

    assert await redis_client.get(f"{BALANCE_KEY_PREFIX}{funded_tid}") == "95000"
    assert await redis_client.get(f"{WATERMARK_KEY_PREFIX}{funded_tid}") == str(r2.ledger_id)
    assert await redis_client.exists(f"{BALANCE_KEY_PREFIX}{empty_tid}") == 0
