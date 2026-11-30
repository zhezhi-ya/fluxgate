"""真实 Redis 7 集成测试：分布式熔断器 ``cb_acquire.lua`` 与 ``cb_record.lua``（DEV_SPEC 6.11.2）。

覆盖全路径：
1. 缺省状态 ``CLOSED`` 放行且零多余写放大；
2. 滑动窗口过期清零（``ZREMRANGEBYSCORE``）不误触发熔断；
3. 窗口内累计达 ``failure_threshold`` 原子切 ``OPEN``、递增 ``epoch`` 并设置兜底 ``PEXPIRE``；
4. 冷却期内拒绝请求并返回合理 ``retry_after_ms``；
5. 冷却到期瞬间 **50 并发协程抢占 ``HALF_OPEN``**：严格仅 **1** 个返回 ``{2, "half_open"}``，
   其余 **49** 个返回 ``{0, "half_open"}``；
6. ``HALF_OPEN`` 探测成功恢复 ``CLOSED``（清空 ``cb:failures:{cid}``、递增 ``epoch``）；
7. ``HALF_OPEN`` 探测失败重回 ``OPEN``（递增 ``epoch``、重置冷却期）；
8. ``probe_expires_at_ms`` 探测进程强杀崩溃超时自愈，且过期旧探测晚到结果被幂等忽略；
9. ``abort_probe`` 立即释放探测槽供后续请求接力探测；
10. 跨 ``epoch`` 滞后慢请求失败被精准忽略，不污染已恢复的 ``CLOSED`` 窗口；
11. 非法 ``KEYS`` / ``ARGV`` 防御性参数校验。
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from fluxgate.config import Settings
from fluxgate.core.router.circuit_breaker import (
    CircuitBreaker,
    cb_channel_key,
    cb_failures_key,
    compute_probe_lease_ms,
)
from fluxgate.storage.redis import close_redis, create_redis_client, get_lua_registry

pytestmark = pytest.mark.integration


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client = create_redis_client()
    try:
        yield client
    finally:
        await close_redis(client)


def _keys(cid: int = 1) -> list[str]:
    return [cb_channel_key(cid), cb_failures_key(cid)]


async def cb_acquire(
    redis: Redis,
    *,
    cid: int = 1,
    attempt_id: str | None = None,
    open_cooldown_ms: int = 500,
    probe_lease_ms: int = 2000,
    state_ttl_ms: int = 300_000,
) -> tuple[int, str, int, int]:
    aid = attempt_id or uuid.uuid4().hex
    raw: Any = await get_lua_registry(redis).run(
        "cb_acquire.lua",
        keys=_keys(cid),
        args=[aid, open_cooldown_ms, probe_lease_ms, state_ttl_ms],
    )
    code, mode_or_state, epoch, retry_after_ms = raw
    return int(code), str(mode_or_state), int(epoch), int(retry_after_ms)


async def cb_record(
    redis: Redis,
    *,
    cid: int = 1,
    attempt_id: str,
    mode: str,
    acquire_epoch: int,
    event: str,
    window_ms: int = 5000,
    failure_threshold: int = 3,
    open_cooldown_ms: int = 500,
    state_ttl_ms: int = 300_000,
) -> tuple[str, int]:
    raw: Any = await get_lua_registry(redis).run(
        "cb_record.lua",
        keys=_keys(cid),
        args=[
            attempt_id,
            mode,
            acquire_epoch,
            event,
            window_ms,
            failure_threshold,
            open_cooldown_ms,
            state_ttl_ms,
        ],
    )
    new_state, transitioned = raw
    return str(new_state), int(transitioned)


async def test_sliding_window_expiry_prevents_false_open(redis_client: Redis) -> None:
    # 初始无 Key 时视为 closed，epoch=0，且不创建任何 Key
    code, state, epoch, retry = await cb_acquire(redis_client, cid=10)
    assert (code, state, epoch, retry) == (1, "closed", 0, 0)
    assert await redis_client.exists(*_keys(10)) == 0

    # 阈值=3，窗口=250ms：先记 2 次失败，等待窗口滑过后再记 1 次 -> ZCARD==1，保持 closed
    for i in range(2):
        st, tr = await cb_record(
            redis_client,
            cid=10,
            attempt_id=f"f-{i}",
            mode="closed",
            acquire_epoch=0,
            event="failure",
            window_ms=250,
            failure_threshold=3,
        )
        assert (st, tr) == ("closed", 0)
    assert await redis_client.zcard(cb_failures_key(10)) == 2

    await asyncio.sleep(0.32)
    st3, tr3 = await cb_record(
        redis_client,
        cid=10,
        attempt_id="f-after-slide",
        mode="closed",
        acquire_epoch=0,
        event="failure",
        window_ms=250,
        failure_threshold=3,
    )
    assert (st3, tr3) == ("closed", 0)
    assert await redis_client.zcard(cb_failures_key(10)) == 1


async def test_full_lifecycle_50_concurrent_half_open_single_probe_and_recovery(
    redis_client: Redis,
) -> None:
    cid = 20
    cooldown_ms = 350

    # 1. 连续 3 次失败触发 CLOSED -> OPEN（epoch: 0 -> 1）
    for idx in range(2):
        st, tr = await cb_record(
            redis_client,
            cid=cid,
            attempt_id=f"trip-{idx}",
            mode="closed",
            acquire_epoch=0,
            event="failure",
            failure_threshold=3,
            open_cooldown_ms=cooldown_ms,
        )
        assert (st, tr) == ("closed", 0)

    st_open, tr_open = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="trip-2",
        mode="closed",
        acquire_epoch=0,
        event="failure",
        failure_threshold=3,
        open_cooldown_ms=cooldown_ms,
    )
    assert (st_open, tr_open) == ("open", 1)
    assert await redis_client.pttl(cb_channel_key(cid)) > 200_000
    assert await redis_client.pttl(cb_failures_key(cid)) > 50_000

    # 2. 冷却期内拒绝请求，返回 {0, "open", 1, retry_after_ms}
    c_rej, s_rej, ep_rej, ra_rej = await cb_acquire(
        redis_client, cid=cid, open_cooldown_ms=cooldown_ms
    )
    assert (c_rej, s_rej, ep_rej) == (0, "open", 1)
    assert 1 <= ra_rej <= cooldown_ms

    # 3. 等待冷却到期，50 个并发协程同时抢占 HALF_OPEN 探测槽 -> 严格 1 个获准、49 个拒绝！
    await asyncio.sleep(cooldown_ms / 1000 + 0.08)
    barrier = asyncio.Barrier(50)

    async def contender(idx: int) -> tuple[str, tuple[int, str, int, int]]:
        aid = f"probe-race-{idx}"
        await barrier.wait()
        res = await cb_acquire(
            redis_client,
            cid=cid,
            attempt_id=aid,
            open_cooldown_ms=cooldown_ms,
            probe_lease_ms=5000,
        )
        return aid, res

    outcomes = await asyncio.gather(*(contender(i) for i in range(50)))
    winners = [(aid, r) for aid, r in outcomes if r[0] == 2]
    losers = [(aid, r) for aid, r in outcomes if r[0] == 0]
    assert len(winners) == 1
    assert len(losers) == 49

    winner_aid, winner_res = winners[0]
    assert winner_res == (2, "half_open", 1, 0)
    assert all(r[1] == "half_open" and r[2] == 1 and r[3] >= 1 for _, r in losers)

    # 4. 探测失败 -> 重回 OPEN（epoch: 1 -> 2）
    st_reopen, tr_reopen = await cb_record(
        redis_client,
        cid=cid,
        attempt_id=winner_aid,
        mode="half_open",
        acquire_epoch=1,
        event="failure",
        open_cooldown_ms=cooldown_ms,
    )
    assert (st_reopen, tr_reopen) == ("open", 1)
    assert (await cb_acquire(redis_client, cid=cid, open_cooldown_ms=cooldown_ms))[:3] == (
        0,
        "open",
        2,
    )

    # 5. 再次冷却到期后单探测成功 -> 恢复 CLOSED（epoch: 2 -> 3），并清空 cb:failures:{cid}
    await asyncio.sleep(cooldown_ms / 1000 + 0.08)
    c_p2, s_p2, ep_p2, _ = await cb_acquire(
        redis_client,
        cid=cid,
        attempt_id="probe-ok",
        open_cooldown_ms=cooldown_ms,
        probe_lease_ms=5000,
    )
    assert (c_p2, s_p2, ep_p2) == (2, "half_open", 2)

    st_closed, tr_closed = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="probe-ok",
        mode="half_open",
        acquire_epoch=2,
        event="success",
        open_cooldown_ms=cooldown_ms,
    )
    assert (st_closed, tr_closed) == ("closed", 1)
    assert await redis_client.exists(cb_failures_key(cid)) == 0
    assert await cb_acquire(redis_client, cid=cid) == (1, "closed", 3, 0)


async def test_probe_lease_crash_self_heal_abort_probe_and_stale_epoch_ignore(
    redis_client: Redis,
) -> None:
    cid = 30
    # 触发 OPEN（epoch=1）
    st, tr = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="trip",
        mode="closed",
        acquire_epoch=0,
        event="failure",
        failure_threshold=1,
        open_cooldown_ms=150,
    )
    assert (st, tr) == ("open", 1)
    await asyncio.sleep(0.2)

    # 1) 探测进程获取短租约 probe_lease_ms=220 后“崩溃”不回报
    c1, s1, ep1, _ = await cb_acquire(
        redis_client, cid=cid, attempt_id="crashed-probe", open_cooldown_ms=150, probe_lease_ms=220
    )
    assert (c1, s1, ep1) == (2, "half_open", 1)
    # 租约未到期前并发请求被拒
    assert (await cb_acquire(redis_client, cid=cid, attempt_id="early"))[0] == 0

    # 租约到期后自动自愈接管！
    await asyncio.sleep(0.26)
    c2, s2, ep2, _ = await cb_acquire(
        redis_client, cid=cid, attempt_id="healed-probe", open_cooldown_ms=150, probe_lease_ms=2000
    )
    assert (c2, s2, ep2) == (2, "half_open", 1)

    # 旧僵尸探测此刻迟到汇报 failure -> 因 probe_id 不匹配被安全忽略！
    zombie_st, zombie_tr = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="crashed-probe",
        mode="half_open",
        acquire_epoch=1,
        event="failure",
    )
    assert (zombie_st, zombie_tr) == ("half_open", 0)

    # 2) healed-probe 遇到客户端 400 调用 abort_probe -> 立即腾出探测名额，无需等 2000ms 租约！
    ab_st, ab_tr = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="healed-probe",
        mode="half_open",
        acquire_epoch=1,
        event="abort_probe",
    )
    assert (ab_st, ab_tr) == ("half_open", 0)

    c3, s3, ep3, _ = await cb_acquire(
        redis_client, cid=cid, attempt_id="relay-probe", open_cooldown_ms=150, probe_lease_ms=2000
    )
    assert (c3, s3, ep3) == (2, "half_open", 1)
    assert await cb_record(
        redis_client,
        cid=cid,
        attempt_id="relay-probe",
        mode="half_open",
        acquire_epoch=1,
        event="success",
    ) == ("closed", 1)

    # 3) 跨周期滞后慢请求：准入时 acquire_epoch=0，而当前已恢复至 epoch=2 -> 失败被直接忽略！
    stale_st, stale_tr = await cb_record(
        redis_client,
        cid=cid,
        attempt_id="very-slow-old-req",
        mode="closed",
        acquire_epoch=0,
        event="failure",
        failure_threshold=1,
    )
    assert (stale_st, stale_tr) == ("closed", 0)
    assert await redis_client.zcard(cb_failures_key(cid)) == 0
    assert await cb_acquire(redis_client, cid=cid) == (1, "closed", 2, 0)


async def test_cb_lua_rejects_invalid_keys_and_argv(redis_client: Redis) -> None:
    reg = get_lua_registry(redis_client)
    keys = _keys(99)

    bad_acq_cases: list[list[str | int]] = [
        ["", 500, 1000, 300_000],
        ["a", 0, 1000, 300_000],
        ["a", 500, -1, 300_000],
        ["a", 500, 1000, "bad"],
    ]
    for bad_acq in bad_acq_cases:
        with pytest.raises(ResponseError, match="invalid "):
            await reg.run("cb_acquire.lua", keys=keys, args=bad_acq)

    bad_rec_cases: list[list[str | int]] = [
        ["", "closed", 0, "failure", 5000, 3, 500, 300_000],
        ["a", "open", 0, "failure", 5000, 3, 500, 300_000],
        ["a", "closed", -1, "failure", 5000, 3, 500, 300_000],
        ["a", "closed", 0, "unknown", 5000, 3, 500, 300_000],
        ["a", "closed", 0, "failure", 0, 3, 500, 300_000],
        ["a", "closed", 0, "failure", 5000, 0, 500, 300_000],
        ["a", "closed", 0, "failure", 5000, 3, 0, 300_000],
        ["a", "closed", 0, "failure", 5000, 3, 500, 0],
    ]
    for bad_rec in bad_rec_cases:
        with pytest.raises(ResponseError, match="invalid "):
            await reg.run("cb_record.lua", keys=keys, args=bad_rec)

    assert await redis_client.exists(*keys) == 0


async def test_long_timeout_channel_half_open_state_ttl_exceeds_probe_lease(
    redis_client: Redis,
) -> None:
    # 1. 直接验证 cb_acquire.lua 双重兜底：即使调用方传默认 state_ttl_ms=300_000，
    #    当 timeout_ms=600_000（probe_lease_ms=605_000）时 PTTL 仍严格大于 probe_lease_ms
    cid_lua = 140
    probe_lease_ms = compute_probe_lease_ms(600_000, 30_000)
    assert probe_lease_ms == 605_000

    st, tr = await cb_record(
        redis_client,
        cid=cid_lua,
        attempt_id="trip-long",
        mode="closed",
        acquire_epoch=0,
        event="failure",
        failure_threshold=1,
        open_cooldown_ms=120,
        state_ttl_ms=300_000,
    )
    assert (st, tr) == ("open", 1)
    await asyncio.sleep(0.16)

    code, mode, ep, _ = await cb_acquire(
        redis_client,
        cid=cid_lua,
        attempt_id="slow-probe-1",
        open_cooldown_ms=120,
        probe_lease_ms=probe_lease_ms,
        state_ttl_ms=300_000,
    )
    assert (code, mode, ep) == (2, "half_open", 1)
    pttl_open_to_half = await redis_client.pttl(cb_channel_key(cid_lua))
    assert pttl_open_to_half > probe_lease_ms

    # 验证 half_open 分支重获探测槽时同样将过短的 PTTL 抬升至 > probe_lease_ms
    await cb_record(
        redis_client,
        cid=cid_lua,
        attempt_id="slow-probe-1",
        mode="half_open",
        acquire_epoch=1,
        event="abort_probe",
        state_ttl_ms=300_000,
    )
    await redis_client.pexpire(cb_channel_key(cid_lua), 50_000)
    code2, mode2, ep2, _ = await cb_acquire(
        redis_client,
        cid=cid_lua,
        attempt_id="slow-probe-2",
        open_cooldown_ms=120,
        probe_lease_ms=probe_lease_ms,
        state_ttl_ms=300_000,
    )
    assert (code2, mode2, ep2) == (2, "half_open", 1)
    pttl_half_reacquire = await redis_client.pttl(cb_channel_key(cid_lua))
    assert pttl_half_reacquire > probe_lease_ms

    # 2. 验证 Python CircuitBreaker.acquire(channel_timeout_ms=600_000) 传入 probe_lease_ms * 2
    cid_py = 141
    cfg = Settings(
        _env_file=None,
        cb_failure_threshold=1,
        cb_open_cooldown_seconds=1,
        cb_window_seconds=60,
    )
    cb = CircuitBreaker(redis_client, cfg)
    t_init = await cb.acquire(cid_py, channel_timeout_ms=600_000)
    assert t_init.allowed is True and t_init.mode == "closed"
    assert await cb.record_failure(t_init) == ("open", True)
    await asyncio.sleep(1.08)

    t_probe = await cb.acquire(cid_py, channel_timeout_ms=600_000)
    assert t_probe.allowed is True and t_probe.mode == "half_open"
    pttl_py = await redis_client.pttl(cb_channel_key(cid_py))
    assert pttl_py > probe_lease_ms * 2 - 5_000
    assert pttl_py > probe_lease_ms
    await cb.aclose()
