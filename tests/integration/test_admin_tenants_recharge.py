"""租户 / 充值幂等 / Redis 同步 / 管理员鉴权 真实 MySQL 8.0 + Redis 7 集成测试（M1 任务 2）。

并发正确性（幂等、不重复入账）为合并门禁：下列并发用例通过真实 HTTP 客户端（ASGI）发起，
命中真实 MySQL 行锁与 ``uk_request_id`` 唯一键。
"""

import asyncio
import logging
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy import text

from fluxgate.config import get_settings
from fluxgate.main import create_app
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.redis.balance_sync import (
    incr_balance_if_exists,
    quota_balance_key,
    sync_recharge_to_redis,
)

pytestmark = pytest.mark.integration

ADMIN_TOKEN = "it-admin-token-0123456789"
AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}


# --------------------------------------------------------------------------- fixtures
def _alembic(*args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(f"alembic {args} failed:\n{result.stdout}\n{result.stderr}")


@pytest.fixture(scope="module")
def _schema() -> Iterator[None]:
    _alembic("downgrade", "base")
    _alembic("upgrade", "head")
    try:
        yield
    finally:
        _alembic("downgrade", "base")


@pytest.fixture
async def app(monkeypatch: pytest.MonkeyPatch, _schema: None) -> AsyncIterator[FastAPI]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", ADMIN_TOKEN)
    get_settings.cache_clear()
    application = create_app()
    async with application.router.lifespan_context(application):
        await _reset_state(application)
        yield application
        await _reset_state(application)


async def _reset_state(application: FastAPI) -> None:
    async with application.state.mysql_engine.begin() as conn:
        await conn.execute(text("DELETE FROM quota_ledgers"))
        await conn.execute(text("DELETE FROM tenants"))
    redis: Redis = application.state.redis
    keys = [k async for k in redis.scan_iter(match="quota:balance:*")]
    if keys:
        await redis.delete(*keys)


@pytest.fixture
async def admin_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
        headers=AUTH,
    ) as ac:
        yield ac


# --------------------------------------------------------------------------- helpers
async def _create_tenant(ac: httpx.AsyncClient, name: str = "acme", **extra: Any) -> dict[str, Any]:
    resp = await ac.post("/admin/tenants", json={"name": name, **extra})
    assert resp.status_code == 201, resp.text
    body: dict[str, Any] = resp.json()
    return body


async def _recharge(
    ac: httpx.AsyncClient,
    tenant_id: int,
    amount: Any,
    key: str | None,
    **kwargs: Any,
) -> httpx.Response:
    headers = {} if key is None else {"Idempotency-Key": key}
    return await ac.post(
        f"/admin/tenants/{tenant_id}/recharges",
        json={"amount_micros": amount},
        headers=headers,
        **kwargs,
    )


async def _scalar(app: FastAPI, sql: str, **params: Any) -> Any:
    async with app.state.mysql_engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar()


async def _balance(app: FastAPI, tenant_id: int) -> tuple[int, int]:
    async with app.state.mysql_engine.connect() as conn:
        row = (
            await conn.execute(
                text("SELECT balance_micros, total_recharged_micros FROM tenants WHERE id=:i"),
                {"i": tenant_id},
            )
        ).one()
    return int(row[0]), int(row[1])


async def _ledger_count(app: FastAPI, tenant_id: int | None = None) -> int:
    if tenant_id is None:
        return int(await _scalar(app, "SELECT COUNT(*) FROM quota_ledgers"))
    return int(
        await _scalar(app, "SELECT COUNT(*) FROM quota_ledgers WHERE tenant_id=:t", t=tenant_id)
    )


async def _snapshot(app: FastAPI) -> tuple[Any, ...]:
    async with app.state.mysql_engine.connect() as conn:
        tenants = (
            await conn.execute(
                text("SELECT id, name, balance_micros, status, version FROM tenants ORDER BY id")
            )
        ).all()
        ledgers = (await conn.execute(text("SELECT id FROM quota_ledgers ORDER BY id"))).all()
    return tuple(tuple(r) for r in tenants), tuple(tuple(r) for r in ledgers)


# --------------------------------------------------------------------------- 开户 / 充值 基本流程
async def test_open_account_recharge_balance_and_ledger(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tenant = await _create_tenant(admin_client, "  Acme Corp  ")
    tid = tenant["id"]
    assert tenant["name"] == "Acme Corp"
    assert tenant["balance_micros"] == 0
    assert tenant["total_recharged_micros"] == 0
    assert tenant["status"] == "active"
    assert tenant["version"] == 1
    assert tenant["concurrency_limit"] == 10
    assert tenant["created_at"].endswith("Z") and tenant["updated_at"].endswith("Z")

    r1 = await _recharge(admin_client, tid, 5_000_000, "key-1")
    assert r1.status_code == 201, r1.text
    b1 = r1.json()
    assert b1["tenant_id"] == tid
    assert b1["amount_micros"] == 5_000_000
    assert b1["balance_after_micros"] == 5_000_000
    assert b1["change_type"] == "RECHARGE"
    assert b1["request_id"] == f"recharge:{tid}:key-1"
    assert "Idempotent-Replayed" not in r1.headers

    r2 = await _recharge(admin_client, tid, 2_500_000, "key-2")
    assert r2.status_code == 201
    assert r2.json()["balance_after_micros"] == 7_500_000
    assert r2.json()["ledger_id"] > b1["ledger_id"]

    detail = (await admin_client.get(f"/admin/tenants/{tid}")).json()
    assert detail["balance_micros"] == 7_500_000
    assert detail["total_recharged_micros"] == 7_500_000

    async with app.state.mysql_engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT id, request_id, change_type, amount_micros, balance_after_micros "
                    "FROM quota_ledgers WHERE tenant_id=:t ORDER BY id"
                ),
                {"t": tid},
            )
        ).all()
    assert [tuple(r)[1:] for r in rows] == [
        (f"recharge:{tid}:key-1", "RECHARGE", 5_000_000, 5_000_000),
        (f"recharge:{tid}:key-2", "RECHARGE", 2_500_000, 7_500_000),
    ]


async def test_same_key_replay_returns_200_and_credits_once(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 1000)  # 热副本已存在

    first = await _recharge(admin_client, tid, 4_000_000, "replay-key")
    assert first.status_code == 201
    assert await redis.get(quota_balance_key(tid)) == str(1000 + 4_000_000)

    for _ in range(3):
        again = await _recharge(admin_client, tid, 4_000_000, "replay-key")
        assert again.status_code == 200
        assert again.headers["Idempotent-Replayed"] == "true"
        assert again.json() == first.json()  # 同一 ledger id、同一 balance_after、同一 created_at

    assert await _balance(app, tid) == (4_000_000, 4_000_000)
    assert await _ledger_count(app, tid) == 1
    # 重放绝不再次 INCRBY
    assert await redis.get(quota_balance_key(tid)) == str(1000 + 4_000_000)


async def test_same_key_different_amount_is_409_and_changes_nothing(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 7)
    first = await _recharge(admin_client, tid, 1_000_000, "conflict-key")
    assert first.status_code == 201

    bad = await _recharge(admin_client, tid, 2_000_000, "conflict-key")
    assert bad.status_code == 409
    err = bad.json()["error"]
    assert err["code"] == "idempotency_conflict"
    assert err["type"] == "conflict_error"

    assert await _balance(app, tid) == (1_000_000, 1_000_000)
    assert await _ledger_count(app, tid) == 1
    assert await redis.get(quota_balance_key(tid)) == str(7 + 1_000_000)
    # 原请求仍可正常重放
    assert (await _recharge(admin_client, tid, 1_000_000, "conflict-key")).status_code == 200


async def test_idempotency_keys_are_scoped_per_tenant(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    t1 = (await _create_tenant(admin_client, "a"))["id"]
    t2 = (await _create_tenant(admin_client, "b"))["id"]
    assert (await _recharge(admin_client, t1, 100, "shared-key")).status_code == 201
    assert (await _recharge(admin_client, t2, 300, "shared-key")).status_code == 201
    assert await _balance(app, t1) == (100, 100)
    assert await _balance(app, t2) == (300, 300)


# --------------------------------------------------------------------------- 并发（合并门禁）
@pytest.mark.parametrize("concurrency", [20, 50])
async def test_concurrent_same_key_credits_exactly_once(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    concurrency: int,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 10)
    amount = 3_000_000

    responses = await asyncio.gather(
        *(_recharge(admin_client, tid, amount, "race-key") for _ in range(concurrency))
    )

    codes = sorted(r.status_code for r in responses)
    assert codes.count(201) == 1, codes
    assert codes.count(200) == concurrency - 1, codes
    bodies = {r.text for r in responses}
    assert len(bodies) == 1, "首次与所有重放的响应体必须完全一致"

    assert await _balance(app, tid) == (amount, amount)
    assert await _ledger_count(app, tid) == 1
    # Redis 只 INCRBY 一次
    assert await redis.get(quota_balance_key(tid)) == str(10 + amount)


async def test_concurrent_same_key_different_amounts_one_winner_rest_conflict(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    amounts = [1_000 * (i + 1) for i in range(30)]
    responses = await asyncio.gather(
        *(_recharge(admin_client, tid, a, "mixed-key") for a in amounts)
    )
    winners = [r for r in responses if r.status_code == 201]
    assert len(winners) == 1
    won = winners[0].json()["amount_micros"]
    for resp, amt in zip(responses, amounts, strict=True):
        if amt == won:
            assert resp.status_code in {200, 201}
        else:
            assert resp.status_code == 409
            assert resp.json()["error"]["code"] == "idempotency_conflict"
    assert await _balance(app, tid) == (won, won)
    assert await _ledger_count(app, tid) == 1


async def test_concurrent_distinct_keys_balance_equals_sum(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 0)
    amounts = [1_000 * (i + 1) for i in range(50)]

    responses = await asyncio.gather(
        *(_recharge(admin_client, tid, a, f"distinct-{i}") for i, a in enumerate(amounts))
    )
    assert all(r.status_code == 201 for r in responses), [r.text for r in responses if r.is_error]

    total = sum(amounts)
    assert await _balance(app, tid) == (total, total)
    assert await _ledger_count(app, tid) == 50
    assert await redis.get(quota_balance_key(tid)) == str(total)

    # 同租户充值被行锁严格串行化：按 id 排序后 balance_after 逐条累加且无重复
    async with app.state.mysql_engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT amount_micros, balance_after_micros FROM quota_ledgers "
                    "WHERE tenant_id=:t ORDER BY id"
                ),
                {"t": tid},
            )
        ).all()
    running = 0
    for amount, balance_after in rows:
        running += int(amount)
        assert int(balance_after) == running
    assert running == total


async def test_concurrent_mixed_replays_and_new_keys(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    """25 个唯一键、每个重复提交 3 次，全部打乱并发：每个键恰好入账一次。"""
    tid = (await _create_tenant(admin_client))["id"]
    jobs = [(f"k{i}", 1_000 * (i + 1)) for i in range(25)] * 3
    responses = await asyncio.gather(*(_recharge(admin_client, tid, a, k) for k, a in jobs))
    assert all(r.status_code in {200, 201} for r in responses)
    assert sum(1 for r in responses if r.status_code == 201) == 25
    total = sum(1_000 * (i + 1) for i in range(25))
    assert await _balance(app, tid) == (total, total)
    assert await _ledger_count(app, tid) == 25


async def test_unique_key_conflict_path_rolls_back_the_update(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """确定性复现竞态：禁用“快速路径”首次查询 → 必然 UPDATE 后在 INSERT 处撞 uk_request_id。

    断言事务被整体回滚（余额未被二次增加），随后在新事务中读到已有流水并重放/冲突。
    """
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 0)
    assert (await _recharge(admin_client, tid, 1_000_000, "uk-path")).status_code == 201

    original = LedgerRepository.get_by_request_id
    skipped: set[int] = set()

    async def skip_first_lookup(self: LedgerRepository, request_id: str) -> Any:
        if id(self) not in skipped:
            skipped.add(id(self))
            return None  # 假装"快速路径"没看到已提交的流水（模拟并发窗口）
        return await original(self, request_id)

    monkeypatch.setattr(LedgerRepository, "get_by_request_id", skip_first_lookup)

    replay = await _recharge(admin_client, tid, 1_000_000, "uk-path")
    assert replay.status_code == 200
    assert replay.json()["balance_after_micros"] == 1_000_000
    assert await _balance(app, tid) == (1_000_000, 1_000_000), "UPDATE 必须随 INSERT 冲突一起回滚"
    assert await _ledger_count(app, tid) == 1
    assert await redis.get(quota_balance_key(tid)) == "1000000"

    skipped.clear()
    conflict = await _recharge(admin_client, tid, 9_999_999, "uk-path")
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"
    assert await _balance(app, tid) == (1_000_000, 1_000_000)
    assert await _ledger_count(app, tid) == 1
    assert await redis.get(quota_balance_key(tid)) == "1000000"


# --------------------------------------------------------------------------- 404 / 校验
async def test_recharge_unknown_tenant_is_404_without_side_effects(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    redis: Redis = app.state.redis
    resp = await _recharge(admin_client, 987_654, 1_000, "ghost")
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"
    assert await _ledger_count(app) == 0
    assert await redis.exists(quota_balance_key(987_654)) == 0
    # 同样的键之后在真实租户上不受影响
    assert (await admin_client.get("/admin/tenants/987654")).status_code == 404


@pytest.mark.parametrize(
    ("amount", "key"),
    [
        (0, "k"),
        (-5, "k"),
        (10**15 + 1, "k"),
        (True, "k"),
        (1.5, "k"),
        (1.0, "k"),
        ("100", "k"),
        (None, "k"),
        (100, None),  # 缺失 Idempotency-Key
        (100, ""),
        (100, "a" * 129),
        (100, "bad key"),
        (100, "bad/key"),
        (100, "中"),
    ],
    ids=repr,
)
async def test_invalid_recharge_requests_are_422_and_change_nothing(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    amount: Any,
    key: str | None,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    headers: dict[bytes, bytes] = {} if key is None else {b"Idempotency-Key": key.encode("utf-8")}
    resp = await admin_client.post(
        f"/admin/tenants/{tid}/recharges",
        json={"amount_micros": amount},
        headers=headers,
    )
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "validation_error"
    assert await _balance(app, tid) == (0, 0)
    assert await _ledger_count(app) == 0


async def test_recharge_boundary_amounts_and_key_charset(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    assert (await _recharge(admin_client, tid, 1, "a" * 128)).status_code == 201
    assert (await _recharge(admin_client, tid, 10**15, "Az09_-:.")).status_code == 201
    assert await _balance(app, tid) == (10**15 + 1, 10**15 + 1)


async def test_balance_overflow_is_rejected_cleanly(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    near_max = 2**63 - 1 - 10
    async with app.state.mysql_engine.begin() as conn:
        await conn.execute(
            text("UPDATE tenants SET balance_micros=:b WHERE id=:i"),
            {"b": near_max, "i": tid},
        )
    resp = await _recharge(admin_client, tid, 1_000, "overflow")
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "balance_overflow"
    assert (await _balance(app, tid))[0] == near_max
    assert await _ledger_count(app) == 0


# --------------------------------------------------------------------------- Redis 同步
async def test_redis_balance_key_absent_is_skipped_and_not_created(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    assert await redis.exists(quota_balance_key(tid)) == 0
    assert (await _recharge(admin_client, tid, 5_000, "no-redis-key")).status_code == 201
    assert await redis.exists(quota_balance_key(tid)) == 0  # 不创建，留给 M4 懒加载
    assert await _balance(app, tid) == (5_000, 5_000)


async def test_redis_balance_key_present_is_incremented_without_touching_ttl_or_other_keys(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    t1 = (await _create_tenant(admin_client, "a"))["id"]
    t2 = (await _create_tenant(admin_client, "b"))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(t1), 500)
    await redis.set(quota_balance_key(t2), 800)
    assert (await _recharge(admin_client, t1, 1_234, "present")).status_code == 201
    assert await redis.get(quota_balance_key(t1)) == "1734"
    assert await redis.get(quota_balance_key(t2)) == "800"
    assert await redis.ttl(quota_balance_key(t1)) == -1  # 无 TTL（INCRBY 不改变）


async def test_redis_unavailable_does_not_fail_recharge_and_warns(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.5, socket_timeout=0.5)
    real_redis = app.state.redis
    app.state.redis = dead
    caplog.set_level(logging.WARNING)
    try:
        resp = await _recharge(admin_client, tid, 7_000_000, "redis-down")
        assert resp.status_code == 201, resp.text
        # 重放同样成功，MySQL 不受影响
        replay = await _recharge(admin_client, tid, 7_000_000, "redis-down")
        assert replay.status_code == 200
    finally:
        app.state.redis = real_redis
        await dead.aclose()

    assert await _balance(app, tid) == (7_000_000, 7_000_000)
    assert await _ledger_count(app, tid) == 1
    warnings = [r for r in caplog.records if "Redis quota balance sync failed" in r.getMessage()]
    assert len(warnings) == 1, "仅首次入账触发一次告警；重放不碰 Redis"
    assert warnings[0].levelno == logging.WARNING


async def test_redis_client_missing_on_app_state_does_not_fail_recharge(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    real_redis = app.state.redis
    del app.state.redis
    caplog.set_level(logging.WARNING)
    try:
        resp = await _recharge(admin_client, tid, 123, "no-client")
    finally:
        app.state.redis = real_redis
    assert resp.status_code == 201
    assert "Redis client unavailable" in caplog.text
    assert await _balance(app, tid) == (123, 123)


async def test_redis_wrong_type_key_only_warns(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), "not-an-integer")
    caplog.set_level(logging.WARNING)
    resp = await _recharge(admin_client, tid, 55, "bad-redis-value")
    assert resp.status_code == 201
    assert "Redis quota balance sync failed" in caplog.text
    assert await _balance(app, tid) == (55, 55)


# --------------------------------------------------------------------------- Lua 脚本集成测试
async def test_incrby_if_exists_lua_semantics(app: FastAPI) -> None:
    redis: Redis = app.state.redis
    key = quota_balance_key(424_242)
    await redis.delete(key)
    assert await incr_balance_if_exists(redis, 424_242, 100) is None
    assert await redis.exists(key) == 0, "Key 不存在时绝不创建"

    await redis.set(key, 10)
    assert await incr_balance_if_exists(redis, 424_242, 5) == 15
    assert await incr_balance_if_exists(redis, 424_242, 10**15) == 10**15 + 15
    assert await redis.get(key) == str(10**15 + 15)

    assert await sync_recharge_to_redis(redis, 424_242, 1) is True
    assert await sync_recharge_to_redis(redis, 111, 1) is False  # 不存在
    assert await sync_recharge_to_redis(None, 1, 1) is False
    await redis.delete(key)


async def test_incrby_if_exists_lua_is_atomic_under_concurrency(app: FastAPI) -> None:
    redis: Redis = app.state.redis
    key = quota_balance_key(515_151)
    await redis.set(key, 0)
    # 连接池上限为 50（redis_max_connections），分批并发
    for _ in range(5):
        await asyncio.gather(*(incr_balance_if_exists(redis, 515_151, 7) for _ in range(40)))
    assert await redis.get(key) == str(200 * 7)

    # 并发删除 + 增加：Key 一旦被删除，后续 INCRBY 绝不会把它"复活"
    await redis.delete(key)
    results = await asyncio.gather(*(incr_balance_if_exists(redis, 515_151, 1) for _ in range(50)))
    assert results == [None] * 50
    assert await redis.exists(key) == 0


# --------------------------------------------------------------------------- 租户 CRUD / 乐观锁
async def test_patch_optimistic_lock(app: FastAPI, admin_client: httpx.AsyncClient) -> None:
    tenant = await _create_tenant(admin_client, "orig", concurrency_limit=3)
    tid = tenant["id"]
    assert tenant["concurrency_limit"] == 3

    r1 = await admin_client.patch(
        f"/admin/tenants/{tid}",
        json={"version": 1, "name": "renamed", "status": "suspended"},
    )
    assert r1.status_code == 200, r1.text
    assert r1.json()["version"] == 2
    assert r1.json()["name"] == "renamed"
    assert r1.json()["status"] == "suspended"
    assert r1.json()["concurrency_limit"] == 3
    assert r1.json()["balance_micros"] == 0

    stale = await admin_client.patch(f"/admin/tenants/{tid}", json={"version": 1, "name": "x"})
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "version_conflict"
    assert (await admin_client.get(f"/admin/tenants/{tid}")).json()["name"] == "renamed"

    r3 = await admin_client.patch(
        f"/admin/tenants/{tid}", json={"version": 2, "concurrency_limit": 9}
    )
    assert r3.status_code == 200 and r3.json()["version"] == 3

    ghost = await admin_client.patch("/admin/tenants/987654", json={"version": 1, "name": "x"})
    assert ghost.status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        {"name": "no-version"},
        {"version": 1},
        {"version": 1, "status": "deleted"},
        {"version": 1, "name": ""},
        {"version": 1, "name": "a" * 129},
        {"version": 1, "concurrency_limit": 0},
        {"version": 1, "concurrency_limit": 10**6},
        {"version": "1", "name": "x"},
        {"version": 1, "name": "x", "balance_micros": 99},
        {"version": 1, "name": None},
    ],
    ids=repr,
)
async def test_patch_validation_errors(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    payload: dict[str, Any],
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    resp = await admin_client.patch(f"/admin/tenants/{tid}", json=payload)
    assert resp.status_code == 422, resp.text
    assert (await admin_client.get(f"/admin/tenants/{tid}")).json()["version"] == 1


async def test_concurrent_patch_with_same_version_only_one_wins(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    responses = await asyncio.gather(
        *(
            admin_client.patch(f"/admin/tenants/{tid}", json={"version": 1, "name": f"n{i}"})
            for i in range(15)
        )
    )
    codes = sorted(r.status_code for r in responses)
    assert codes == [200] + [409] * 14
    assert (await admin_client.get(f"/admin/tenants/{tid}")).json()["version"] == 2


async def test_patch_does_not_disturb_concurrent_recharges(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    jobs = [
        *(_recharge(admin_client, tid, 1_000, f"r{i}") for i in range(20)),
        *(
            admin_client.patch(f"/admin/tenants/{tid}", json={"version": 1, "name": f"p{i}"})
            for i in range(5)
        ),
    ]
    responses = await asyncio.gather(*jobs)
    assert all(r.status_code == 201 for r in responses[:20])
    assert await _balance(app, tid) == (20_000, 20_000)


async def test_tenant_get_404_and_validation(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    assert (await admin_client.get("/admin/tenants/999999")).status_code == 404
    assert (await admin_client.get("/admin/tenants/abc")).status_code == 422
    assert (await admin_client.get("/admin/tenants/0")).status_code == 422
    assert (await admin_client.get(f"/admin/tenants/{2**70}")).status_code == 422


async def test_create_tenant_validation_and_no_initial_balance(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    for bad in (
        {},
        {"name": ""},
        {"name": "a" * 129},
        {"name": "ok", "concurrency_limit": 0},
        {"name": "ok", "concurrency_limit": 10**6},
        {"name": "ok", "balance_micros": 5},
        {"name": "ok", "status": "suspended"},
    ):
        resp = await admin_client.post("/admin/tenants", json=bad)
        assert resp.status_code == 422, (bad, resp.text)
    assert await _scalar(app, "SELECT COUNT(*) FROM tenants") == 0
    created = await admin_client.post("/admin/tenants", json={"name": "z"})
    assert created.headers["Location"] == f"/admin/tenants/{created.json()['id']}"


async def test_list_tenants_cursor_pagination_and_status_filter(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    ids = [(await _create_tenant(admin_client, f"t{i}"))["id"] for i in range(5)]
    await admin_client.patch(f"/admin/tenants/{ids[1]}", json={"version": 1, "status": "suspended"})

    seen: list[int] = []
    cursor: int | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 2}
        if cursor is not None:
            params["cursor"] = cursor
        body = (await admin_client.get("/admin/tenants", params=params)).json()
        pages += 1
        seen.extend(item["id"] for item in body["items"])
        assert len(body["items"]) <= 2
        cursor = body["next_cursor"]
        if cursor is None:
            assert body["has_more"] is False
            break
        assert body["has_more"] is True
    assert pages == 3
    assert seen == sorted(ids, reverse=True)

    suspended = (await admin_client.get("/admin/tenants", params={"status": "suspended"})).json()
    assert [i["id"] for i in suspended["items"]] == [ids[1]]

    for bad in ({"limit": 0}, {"limit": 101}, {"cursor": 0}, {"status": "weird"}, {"limit": "x"}):
        assert (await admin_client.get("/admin/tenants", params=bad)).status_code == 422


# --------------------------------------------------------------------------- 鉴权失败不改库
async def test_auth_failures_return_401_for_every_admin_endpoint_and_change_nothing(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    redis: Redis = app.state.redis
    await redis.set(quota_balance_key(tid), 42)
    before = await _snapshot(app)

    endpoints: list[tuple[str, str, dict[str, Any]]] = [
        ("POST", "/admin/tenants", {"json": {"name": "evil"}}),
        ("GET", "/admin/tenants", {}),
        ("GET", f"/admin/tenants/{tid}", {}),
        ("PATCH", f"/admin/tenants/{tid}", {"json": {"version": 1, "name": "evil"}}),
        (
            "POST",
            f"/admin/tenants/{tid}/recharges",
            {"json": {"amount_micros": 999}, "headers": {"Idempotency-Key": "evil"}},
        ),
        ("POST", f"/admin/tenants/{tid}/recharges", {"json": {"amount_micros": 999}}),
        ("POST", f"/admin/tenants/{tid}/recharges", {"content": b"garbage"}),
    ]
    bad_auth_variants: list[dict[str, str] | None] = [
        None,
        {"Authorization": "Bearer wrong-token"},
        {"Authorization": "Basic " + ADMIN_TOKEN},
        {"Authorization": ADMIN_TOKEN},
    ]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as anon:
        for method, path, kwargs in endpoints:
            for auth in bad_auth_variants:
                extra_headers = dict(kwargs.get("headers", {}))
                if auth:
                    extra_headers.update(auth)
                call_kwargs = {**kwargs, "headers": extra_headers}
                resp = await anon.request(method, path, **call_kwargs)
                assert resp.status_code == 401, (method, path, auth, resp.status_code, resp.text)
                assert resp.headers["www-authenticate"] == "Bearer"

    assert await _snapshot(app) == before
    assert await redis.get(quota_balance_key(tid)) == "42"


async def test_admin_audit_log_for_recharge_and_unauthorized_write(
    app: FastAPI,
    admin_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    tid = (await _create_tenant(admin_client))["id"]
    caplog.set_level(logging.INFO)
    ok = await _recharge(admin_client, tid, 10, "audit-key-secret")
    assert ok.status_code == 201
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as anon:
        denied = await anon.post(
            f"/admin/tenants/{tid}/recharges",
            json={"amount_micros": 10},
            headers={"Idempotency-Key": "audit-key-secret-2"},
        )
    assert denied.status_code == 401

    audit = [
        r
        for r in caplog.records
        if r.__dict__.get("event") == "admin_audit" and r.__dict__["tenant_id"] == str(tid)
    ]
    summary = [
        (r.__dict__["method"], r.__dict__["tenant_id"], r.__dict__["status_code"]) for r in audit
    ]
    assert summary == [("POST", str(tid), 201), ("POST", str(tid), 401)]
    blob = " ".join(r.getMessage() for r in audit)
    assert ADMIN_TOKEN not in blob and "audit-key-secret" not in blob
    assert all(r.__dict__["request_id"] for r in audit)
