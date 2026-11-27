"""【严重-4】commit 后不再 refresh：Redis 失效不占 MySQL 连接；批量替换渠道模型 SQL 条数恒定。"""

import asyncio
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import event
from sqlalchemy.engine import Connection, Engine
from test_admin_tenants_recharge import _create_tenant
from test_m1_acceptance import admin as admin
from test_m1_acceptance import app as app

pytestmark = pytest.mark.integration


class _BlockingRedis:
    """delete 阻塞直到被放行，用来在“Redis I/O 进行中”观察 MySQL 连接池。"""

    def __init__(self, *, fail_after_release: bool = False) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.fail_after_release = fail_after_release
        self.calls: list[str] = []

    async def delete(self, *_args: Any, **_kwargs: Any) -> int:
        self.calls.append("delete")
        self.entered.set()
        await self.release.wait()
        if self.fail_after_release:
            raise ConnectionError("simulated redis failure")
        return 1

    async def publish(self, *_args: Any, **_kwargs: Any) -> int:
        self.calls.append("publish")
        return 0


async def _issue_key(admin: httpx.AsyncClient, tenant_id: int) -> int:
    resp = await admin.post(
        f"/admin/tenants/{tenant_id}/api-keys",
        json={"name": "pool-probe", "rpm_limit": 60, "tpm_limit": 1000},
    )
    assert resp.status_code == 201, resp.text
    return int(resp.json()["id"])


@pytest.mark.parametrize("operation", ["revoke", "patch"])
@pytest.mark.parametrize("fail_after_release", [False, True])
async def test_redis_invalidation_runs_without_holding_a_mysql_connection(
    admin: httpx.AsyncClient, app: FastAPI, operation: str, fail_after_release: bool
) -> None:
    tid = (await _create_tenant(admin))["id"]
    key_id = await _issue_key(admin, tid)
    pool = app.state.mysql_engine.pool
    assert pool.checkedout() == 0

    redis = _BlockingRedis(fail_after_release=fail_after_release)
    app.state.redis = redis
    if operation == "revoke":
        pending = asyncio.create_task(admin.post(f"/admin/api-keys/{key_id}/revoke"))
    else:
        pending = asyncio.create_task(admin.patch(f"/admin/api-keys/{key_id}", json={"name": "n2"}))

    await asyncio.wait_for(redis.entered.wait(), timeout=10)
    # Redis I/O 正在进行：此刻不得占用任何 MySQL 连接/事务
    assert pool.checkedout() == 0
    redis.release.set()

    resp = await asyncio.wait_for(pending, timeout=10)
    assert resp.status_code == 200, resp.text  # Redis 失败只告警，不影响结果
    assert pool.checkedout() == 0
    if operation == "revoke":
        assert resp.json()["is_active"] is False
    else:
        assert resp.json()["name"] == "n2"


async def test_put_channel_models_sql_statement_count_is_independent_of_batch_size(
    admin: httpx.AsyncClient, app: FastAPI
) -> None:
    channel = await admin.post(
        "/admin/channels",
        json={
            "name": "bulk",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": "sk-bulk-statement-count",
        },
    )
    cid = channel.json()["id"]
    sync_engine: Engine = app.state.mysql_engine.sync_engine
    executed: list[str] = []

    def _count(
        _conn: Connection, _cursor: object, statement: str, *_args: object, **_kwargs: object
    ) -> None:
        executed.append(statement.split(None, 1)[0].upper())

    async def put(count: int) -> list[str]:
        executed.clear()
        payload = [{"logical_model": f"m-{i}", "upstream_model": f"u-{i}"} for i in range(count)]
        resp = await admin.put(f"/admin/channels/{cid}/models", json=payload)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert [m["logical_model"] for m in body] == [f"m-{i}" for i in range(count)]
        assert all(m["id"] and m["created_at"] and m["updated_at"] for m in body)
        return list(executed)

    event.listen(sync_engine, "before_cursor_execute", _count)
    try:
        small = await put(10)
        large = await put(500)
    finally:
        event.remove(sync_engine, "before_cursor_execute", _count)

    assert len(large) == len(small), (small, large)
    assert len(large) <= 8, large  # SELECT ... FOR UPDATE / DELETE / 批量 INSERT / SELECT
    assert large.count("SELECT") <= 3
