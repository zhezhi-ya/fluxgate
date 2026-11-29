"""真实 Redis 7 集成测试：rate_limit / release / renew 三个 Lua（DEV_SPEC 6.9.2）。

覆盖：
- RPM 滑动窗口精度、窗口恢复、Key 过期时间（含不缩短已有更长 TTL）；
- TPM 令牌桶初始满、扣减、补充、空闲封顶、限额下调截断、小数精度、超桶容量（code=4）；
- 并发租约精确卡限、释放腾位、score=TIME+TTL、过期自愈、续租保活、绝不复活已清理成员；
- 全有或全无原子性（任一维度拒绝则零扣减、零残留、首次拒绝零新建 Key）；
- 200 并发 acquire 正确性（RPM=50 精确 50 通过、并发=10 精确 10 通过且 RPM 仅记 10、TPM 不超扣、
  BlockingConnectionPool 排队不误抛 MaxConnectionsError）；
- 多 Key / 多租户隔离；
- 客户端时钟篡改不影响 Redis ``TIME`` 时间戳。
"""

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from fluxgate.config import Settings
from fluxgate.storage.redis import close_redis, create_redis_client, get_lua_registry

pytestmark = pytest.mark.integration

PASS, RPM, TPM, CONC, TOO_LARGE = 0, 1, 2, 3, 4


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client = create_redis_client()
    try:
        yield client
    finally:
        await close_redis(client)


def _keys(key_id: int, tenant_id: int) -> tuple[str, str, str]:
    return f"rl:rpm:{key_id}", f"rl:tpm:{key_id}", f"conc:tenant:{tenant_id}"


async def acquire(
    redis: Redis,
    *,
    key_id: int = 1,
    tenant_id: int = 1,
    request_id: str | None = None,
    rpm: int = 1000,
    tpm: int = 1_000_000,
    est: int = 1,
    conc: int = 1000,
    ttl_ms: int = 60_000,
    window_ms: int = 60_000,
) -> tuple[int, int]:
    rid = request_id or uuid.uuid4().hex
    result = await get_lua_registry(redis).run(
        "rate_limit",
        keys=list(_keys(key_id, tenant_id)),
        args=[rid, rpm, tpm, est, conc, ttl_ms, window_ms],
    )
    code, retry_after_ms = result
    return int(code), int(retry_after_ms)


async def release(
    redis: Redis, request_id: str, *, refund: int = 0, capacity: int = 1_000_000, key_id: int = 1
) -> int:
    _, tpm_key, conc_key = _keys(key_id, 1)
    removed = await get_lua_registry(redis).run(
        "rate_limit_release", keys=[conc_key, tpm_key], args=[request_id, refund, capacity]
    )
    return int(removed)


async def renew(redis: Redis, request_id: str, *, ttl_ms: int = 60_000, tenant_id: int = 1) -> int:
    renewed = await get_lua_registry(redis).run(
        "rate_limit_renew", keys=[f"conc:tenant:{tenant_id}"], args=[request_id, ttl_ms]
    )
    return int(renewed)


async def redis_now_ms(redis: Redis) -> int:
    seconds, micros = await redis.time()
    return int(seconds) * 1000 + int(micros) // 1000


async def tokens_of(redis: Redis, key_id: int = 1) -> float | None:
    value = await redis.hget(f"rl:tpm:{key_id}", "tokens")
    return None if value is None else float(value)


# --------------------------------------------------------------------------- RPM


async def test_rpm_exactly_n_pass_then_reject_with_sane_retry_after(redis_client: Redis) -> None:
    results = [await acquire(redis_client, rpm=5, window_ms=60_000) for _ in range(8)]
    assert [code for code, _ in results] == [PASS] * 5 + [RPM] * 3
    retry_after = results[5][1]
    assert 55_000 <= retry_after <= 60_000
    assert await redis_client.zcard("rl:rpm:1") == 5


async def test_rpm_window_slides_and_recovers(redis_client: Redis) -> None:
    assert [(await acquire(redis_client, rpm=2, window_ms=400))[0] for _ in range(2)] == [PASS] * 2
    code, retry_after = await acquire(redis_client, rpm=2, window_ms=400)
    assert code == RPM and 1 <= retry_after <= 400
    await asyncio.sleep(retry_after / 1000 + 0.15)
    assert (await acquire(redis_client, rpm=2, window_ms=400))[0] == PASS


async def test_rpm_key_has_expiry_and_never_shortens_longer_ttl(redis_client: Redis) -> None:
    await acquire(redis_client, window_ms=20_000)
    ttl_long = await redis_client.pttl("rl:rpm:1")
    assert 15_000 < ttl_long <= 25_000
    # 传入更短 window_ms 不得把已有更长的 Key TTL 截短
    await acquire(redis_client, window_ms=2_000)
    assert await redis_client.pttl("rl:rpm:1") > 10_000


# --------------------------------------------------------------------------- TPM


async def test_tpm_bucket_starts_full_and_deducts(redis_client: Redis) -> None:
    assert (await acquire(redis_client, tpm=6000, est=1000))[0] == PASS
    tokens = await tokens_of(redis_client)
    assert tokens is not None and 4990 <= tokens <= 5010
    ttl = await redis_client.pttl("rl:tpm:1")
    assert 0 < ttl <= 3_600_000


async def test_tpm_reject_reports_time_until_enough_tokens(redis_client: Redis) -> None:
    assert (await acquire(redis_client, tpm=6000, est=6000))[0] == PASS
    code, retry_after = await acquire(redis_client, tpm=6000, est=3000)
    assert code == TPM
    assert 29_000 <= retry_after <= 30_100
    tokens = await tokens_of(redis_client)
    assert tokens is not None and tokens < 100


async def test_tpm_refills_over_time_and_preserves_small_limit_precision(
    redis_client: Redis,
) -> None:
    assert (await acquire(redis_client, tpm=6000, est=6000))[0] == PASS
    await asyncio.sleep(0.6)  # ~+60 tokens
    assert (await acquire(redis_client, tpm=6000, est=40))[0] == PASS
    code, _ = await acquire(redis_client, tpm=6000, est=200)
    assert code == TPM

    # 小限额（tpm=10，每毫秒 0.000167 token）在 %.6f 精度下补充不会因四舍五入归零
    assert (await acquire(redis_client, key_id=2, tpm=10, est=5))[0] == PASS
    now = await redis_now_ms(redis_client)
    await redis_client.hset("rl:tpm:2", "ts", now - 3)  # 3ms -> +0.0005 token
    assert (await acquire(redis_client, key_id=2, tpm=10, est=1))[0] == PASS
    tokens_small = await tokens_of(redis_client, key_id=2)
    assert tokens_small is not None and tokens_small > 4.0001


async def test_tpm_long_idle_never_exceeds_capacity(redis_client: Redis) -> None:
    assert (await acquire(redis_client, tpm=6000, est=6000))[0] == PASS
    now = await redis_now_ms(redis_client)
    await redis_client.hset("rl:tpm:1", "ts", now - 600_000)
    assert (await acquire(redis_client, tpm=6000, est=1))[0] == PASS
    tokens = await tokens_of(redis_client)
    assert tokens is not None and 5990 <= tokens <= 6000


async def test_tpm_single_request_above_capacity_is_code_4_and_has_no_side_effects(
    redis_client: Redis,
) -> None:
    code, _ = await acquire(redis_client, tpm=1000, est=1001)
    assert code == TOO_LARGE
    assert await redis_client.exists("rl:rpm:1", "rl:tpm:1", "conc:tenant:1") == 0
    # tpm_limit <= 0 防除零保护同样返回 TOO_LARGE
    code_zero, _ = await acquire(redis_client, tpm=0, est=0)
    assert code_zero == TOO_LARGE
    assert await redis_client.exists("rl:rpm:1", "rl:tpm:1", "conc:tenant:1") == 0
    assert (await acquire(redis_client, tpm=1000, est=1000))[0] == PASS


async def test_tpm_capacity_shrink_clamps_tokens(redis_client: Redis) -> None:
    assert (await acquire(redis_client, tpm=100_000, est=1))[0] == PASS
    assert (await acquire(redis_client, tpm=600, est=1))[0] == PASS
    tokens = await tokens_of(redis_client)
    assert tokens is not None and tokens <= 600


# --------------------------------------------------------------------------- 并发租约


async def test_concurrency_exactly_n_pass_and_release_frees_slot(redis_client: Redis) -> None:
    ids = [f"req-{i}" for i in range(4)]
    codes = [(await acquire(redis_client, request_id=i, conc=3))[0] for i in ids]
    assert codes == [PASS, PASS, PASS, CONC]
    assert await redis_client.zcard("conc:tenant:1") == 3
    assert await release(redis_client, "req-0") == 1
    assert (await acquire(redis_client, request_id="req-new", conc=3))[0] == PASS


async def test_concurrency_lease_score_is_redis_time_plus_ttl(redis_client: Redis) -> None:
    before = await redis_now_ms(redis_client)
    await acquire(redis_client, request_id="r1", ttl_ms=30_000)
    after = await redis_now_ms(redis_client)
    score = await redis_client.zscore("conc:tenant:1", "r1")
    assert score is not None and before + 30_000 <= score <= after + 30_000
    ttl = await redis_client.pttl("conc:tenant:1")
    assert 0 < ttl <= 30_000 + 5_000
    # 短 TTL 续租另一个成员不会把整集合 Key 的更长 TTL 截短
    await acquire(redis_client, request_id="r2", ttl_ms=5_000)
    await renew(redis_client, "r2", ttl_ms=5_000)
    assert await redis_client.pttl("conc:tenant:1") > 20_000


async def test_expired_leases_self_heal(redis_client: Redis) -> None:
    for i in range(3):
        assert (await acquire(redis_client, request_id=f"dead-{i}", conc=3, ttl_ms=300))[0] == PASS
    assert (await acquire(redis_client, request_id="blocked", conc=3, ttl_ms=300))[0] == CONC
    await asyncio.sleep(0.45)
    assert (await acquire(redis_client, request_id="alive", conc=3, ttl_ms=300))[0] == PASS
    assert await redis_client.zcard("conc:tenant:1") == 1


async def test_renew_extends_lease_and_prevents_expiry(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="long", conc=1, ttl_ms=400))[0] == PASS
    for _ in range(4):
        await asyncio.sleep(0.2)
        assert await renew(redis_client, "long", ttl_ms=400) == 1
        assert (await acquire(redis_client, request_id="other", conc=1, ttl_ms=400))[0] == CONC
    await asyncio.sleep(0.55)
    assert (await acquire(redis_client, request_id="other", conc=1, ttl_ms=400))[0] == PASS


async def test_renew_never_resurrects_purged_or_released_members(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="gone", conc=5, ttl_ms=200))[0] == PASS
    await asyncio.sleep(0.3)
    assert (await acquire(redis_client, request_id="next", conc=5, ttl_ms=60_000))[0] == PASS
    assert await redis_client.zscore("conc:tenant:1", "gone") is None
    assert await renew(redis_client, "gone", ttl_ms=60_000) == 0
    assert await redis_client.zscore("conc:tenant:1", "gone") is None

    assert await release(redis_client, "next") == 1
    assert await renew(redis_client, "next") == 0
    assert await redis_client.exists("conc:tenant:1") == 0


async def test_release_is_idempotent_and_refund_applies_correctly(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="a", tpm=1000, est=800))[0] == PASS
    assert await release(redis_client, "a", refund=0, capacity=1000) == 1
    assert await release(redis_client, "a", refund=0, capacity=1000) == 0
    assert await redis_client.zcard("conc:tenant:1") == 0


# --------------------------------------------------------------------------- 释放 / 回补


async def test_release_refund_clamped_at_capacity(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="a", tpm=1000, est=800))[0] == PASS
    await release(redis_client, "a", refund=500, capacity=1000)
    tokens = await tokens_of(redis_client)
    assert tokens is not None and 690 <= tokens <= 710
    await release(redis_client, "ghost", refund=10_000, capacity=1000)
    assert await tokens_of(redis_client) == 1000.0


async def test_release_refund_is_noop_when_bucket_missing(redis_client: Redis) -> None:
    await release(redis_client, "nobody", refund=500, capacity=1000, key_id=77)
    assert await redis_client.exists("rl:tpm:77") == 0


async def test_release_without_refund_leaves_bucket_untouched(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="a", tpm=6000, est=3000))[0] == PASS
    before = await tokens_of(redis_client)
    await release(redis_client, "a", refund=0, capacity=6000)
    after = await tokens_of(redis_client)
    assert before == after


# --------------------------------------------------------------------------- 全有或全无


async def _snapshot(redis: Redis) -> dict[str, object]:
    return {
        "rpm": await redis.zrange("rl:rpm:1", 0, -1, withscores=True),
        "tpm": await redis.hgetall("rl:tpm:1"),
        "conc": await redis.zrange("conc:tenant:1", 0, -1, withscores=True),
    }


async def test_all_or_nothing_when_concurrency_rejects(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="held", conc=1, tpm=6000, est=100))[0] == PASS
    before = await _snapshot(redis_client)
    code, _ = await acquire(redis_client, request_id="denied", conc=1, tpm=6000, est=100)
    assert code == CONC
    after = await _snapshot(redis_client)
    assert after == before
    assert len(after["rpm"]) == 1  # type: ignore[arg-type]


async def test_all_or_nothing_when_tpm_rejects(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="a", tpm=6000, est=6000))[0] == PASS
    await release(redis_client, "a", capacity=6000)
    before = await _snapshot(redis_client)
    code, _ = await acquire(redis_client, request_id="denied", tpm=6000, est=3000)
    assert code == TPM
    after = await _snapshot(redis_client)
    assert after["rpm"] == before["rpm"]
    assert after["conc"] == before["conc"] == []
    assert after["tpm"] == before["tpm"]


async def test_all_or_nothing_when_rpm_rejects(redis_client: Redis) -> None:
    assert (await acquire(redis_client, request_id="a", rpm=1, tpm=6000, est=100))[0] == PASS
    await release(redis_client, "a", capacity=6000)
    before = await _snapshot(redis_client)
    code, _ = await acquire(redis_client, request_id="denied", rpm=1, tpm=6000, est=100)
    assert code == RPM
    after = await _snapshot(redis_client)
    assert after == before


async def test_all_or_nothing_does_not_create_keys_on_first_rejection(redis_client: Redis) -> None:
    code, _ = await acquire(redis_client, conc=0)
    assert code == CONC
    assert await redis_client.exists("rl:rpm:1", "rl:tpm:1", "conc:tenant:1") == 0


# --------------------------------------------------------------------------- 并发正确性与连接池


async def test_200_concurrent_acquires_rpm_limit_50_exactly_50_pass(redis_client: Redis) -> None:
    results = await asyncio.gather(*(acquire(redis_client, rpm=50) for _ in range(200)))
    codes = [c for c, _ in results]
    assert codes.count(PASS) == 50 and codes.count(RPM) == 150
    assert await redis_client.zcard("rl:rpm:1") == 50


async def test_200_concurrent_acquires_concurrency_limit_10_exactly_10_pass(
    redis_client: Redis,
) -> None:
    # 小连接池（max_connections=8）验证 BlockingConnectionPool 排队而非抛 MaxConnectionsError
    small_pool_client = create_redis_client(Settings(redis_max_connections=8))
    try:
        results = await asyncio.gather(*(acquire(small_pool_client, conc=10) for _ in range(200)))
        codes = [c for c, _ in results]
        assert codes.count(PASS) == 10 and codes.count(CONC) == 190
        assert await redis_client.zcard("conc:tenant:1") == 10
        assert await redis_client.zcard("rl:rpm:1") == 10
    finally:
        await close_redis(small_pool_client)


async def test_concurrent_tpm_deduction_never_exceeds_capacity(redis_client: Redis) -> None:
    start = time.monotonic()
    results = await asyncio.gather(*(acquire(redis_client, tpm=6000, est=100) for _ in range(200)))
    elapsed = time.monotonic() - start
    passed = [c for c, _ in results].count(PASS)
    refill_allowance = elapsed * 100 + 100
    assert passed * 100 <= 6000 + refill_allowance
    assert passed >= 55
    assert [c for c, _ in results].count(TPM) == 200 - passed


async def test_keys_and_tenants_are_isolated(redis_client: Redis) -> None:
    for _ in range(3):
        assert (await acquire(redis_client, key_id=1, tenant_id=1, rpm=3, conc=3))[0] == PASS
    assert (await acquire(redis_client, key_id=1, tenant_id=1, rpm=3, conc=3))[0] == RPM
    assert (await acquire(redis_client, key_id=2, tenant_id=1, rpm=3, conc=3))[0] == CONC
    for _ in range(3):
        assert (await acquire(redis_client, key_id=3, tenant_id=2, rpm=3, conc=3))[0] == PASS
    assert (await acquire(redis_client, key_id=3, tenant_id=2, rpm=3, conc=3))[0] == RPM


# --------------------------------------------------------------------------- 时间源


async def test_wrong_client_clock_does_not_affect_results(
    redis_client: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(time, "time", lambda: 4_000_000_000.0)
    monkeypatch.setattr(time, "time_ns", lambda: 4_000_000_000_000_000_000)
    real_now = await redis_now_ms(redis_client)
    results = [await acquire(redis_client, rpm=3, ttl_ms=30_000) for _ in range(5)]
    assert [c for c, _ in results] == [PASS] * 3 + [RPM] * 2
    rpm_entries: list[Any] = await redis_client.zrange("rl:rpm:1", 0, -1, withscores=True)
    scores = [float(s) for _, s in rpm_entries]
    assert all(abs(s - real_now) < 5_000 for s in scores)
    conc_entries: list[Any] = await redis_client.zrange("conc:tenant:1", 0, -1, withscores=True)
    lease_scores = [float(s) for _, s in conc_entries]
    assert all(real_now < s < real_now + 35_000 for s in lease_scores)


# ----------------------------------------------------------------- 容量变更封顶与 ARGV 防御校验


async def test_rate_limit_release_prefers_bucket_cap_and_falls_back_when_cap_absent(
    redis_client: Redis,
) -> None:
    # 1. 旧容量 600 预扣 100，桶记录 cap=600 与整数 ts
    assert (await acquire(redis_client, request_id="old", tpm=600, est=100))[0] == PASS
    ts_str = await redis_client.hget("rl:tpm:1", "ts")
    cap_str = await redis_client.hget("rl:tpm:1", "cap")
    assert ts_str is not None and ts_str.isdigit()
    assert cap_str == "600"

    # 2. 动态降额至 100 后新请求进入并全额回补，桶容量更新为 cap=100、tokens=100
    assert (await acquire(redis_client, request_id="new", tpm=100, est=10))[0] == PASS
    assert await redis_client.hget("rl:tpm:1", "cap") == "100"
    assert await release(redis_client, "new", refund=10, capacity=100) == 1
    assert await tokens_of(redis_client) == 100.0

    # 3. 旧请求释放时即使传入旧快照 capacity=600，仍以桶内 cap=100 封顶
    assert await release(redis_client, "old", refund=100, capacity=600) == 1
    assert await tokens_of(redis_client) == 100.0

    # 4. 兼容无 cap 字段的历史桶：回退使用 ARGV[3] capacity
    await redis_client.hdel("rl:tpm:1", "cap")
    await redis_client.hset("rl:tpm:1", "tokens", "50.000000")
    await release(redis_client, "legacy", refund=80, capacity=120)
    assert await tokens_of(redis_client) == 120.0


async def test_rate_limit_and_renew_lua_reject_invalid_argv(redis_client: Redis) -> None:
    reg = get_lua_registry(redis_client)
    keys = list(_keys(99, 99))
    bad_rate_limit_args: list[list[Any]] = [
        ["", 10, 100, 1, 5, 60_000, 60_000],  # 空 request_id
        ["r", "nan", 100, 1, 5, 60_000, 60_000],  # 非数值 rpm_limit
        ["r", -1, 100, 1, 5, 60_000, 60_000],  # 负 rpm_limit
        ["r", 10, -1, 1, 5, 60_000, 60_000],  # 负 tpm_limit
        ["r", 10, 100, 0, 5, 60_000, 60_000],  # 非正 est_tokens（tpm_limit > 0）
        ["r", 10, 100, -5, 5, 60_000, 60_000],  # 负 est_tokens
        ["r", 10, 100, 1, -1, 60_000, 60_000],  # 负 concurrency_limit
        ["r", 10, 100, 1, 5, 0, 60_000],  # 非正 lease_ttl_ms
        ["r", 10, 100, 1, 5, 60_000, 0],  # 非正 window_ms
        ["r", 10, 100, 1, 5, 60_000],  # 缺失 window_ms
    ]
    for args in bad_rate_limit_args:
        with pytest.raises(ResponseError, match="invalid "):
            await reg.run("rate_limit", keys=keys, args=args)
    assert await redis_client.exists(*keys) == 0

    bad_renew_args: list[list[Any]] = [
        ["", 60_000],
        ["r", 0],
        ["r", -100],
        ["r", "nan"],
        ["r", "bad"],
        ["r"],
    ]
    for args in bad_renew_args:
        with pytest.raises(ResponseError, match="invalid "):
            await reg.run("rate_limit_renew", keys=["conc:tenant:99"], args=args)
