"""数据面鉴权集成测试（真实 MySQL + 真实 uvicorn socket）。

覆盖：缺失/格式错/未知/吊销/过期/停用租户/正常。"""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
from dp_gateway import ADMIN_TOKEN, Gateway, chat_body
from dp_gateway import gateway as gateway
from sqlalchemy import event, text

from dataplane_support import (
    Behavior,
    make_sse_stream,
    seed_api_key,
    seed_channel,
    seed_tenant,
    wait_until,
)
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.errors import AuthenticationError, PermissionDeniedError
from fluxgate.storage.mysql.session import create_mysql_engine, create_sessionmaker

pytestmark = pytest.mark.integration

PATHS: list[tuple[str, str, dict[str, Any] | None]] = [
    ("GET", "/v1/models", None),
    ("POST", "/v1/chat/completions", chat_body()),
]


def _bearer(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


async def _call(gw: Gateway, method: str, path: str, body: Any, headers: dict[str, str]) -> Any:
    return await gw.client.request(method, path, json=body, headers=headers)


def _assert_openai_error(resp: httpx.Response, status: int, code: str) -> dict[str, Any]:
    assert resp.status_code == status, resp.text
    payload: dict[str, Any] = resp.json()
    assert set(payload) == {"error"}
    assert set(payload["error"]) == {"message", "type", "code", "param"}
    assert payload["error"]["code"] == code
    assert payload["error"]["message"]
    assert resp.headers["x-request-id"]
    return payload


@pytest.mark.parametrize(("method", "path", "body"), PATHS)
async def test_missing_or_malformed_authorization_is_401_invalid_api_key(
    gateway: Gateway, method: str, path: str, body: Any
) -> None:
    tenant = await seed_tenant(gateway.settings)
    good = await seed_api_key(gateway.settings, tenant)
    bad_headers: list[dict[str, str]] = [
        {},
        {"Authorization": ""},
        {"Authorization": "Bearer"},
        {"Authorization": f"Basic {good.raw}"},
        {"Authorization": good.raw},  # 缺少 Bearer 方案
        {"Authorization": "Bearer sk-not-a-fluxgate-key"},
        {"Authorization": "Bearer fg-" + "a" * 400},
        {"Authorization": "Bearer fg-unknown-key-0123456789"},
    ]
    bodies = []
    for headers in bad_headers:
        resp = await _call(gateway, method, path, body, headers)
        payload = _assert_openai_error(resp, 401, "invalid_api_key")
        assert resp.headers["www-authenticate"] == "Bearer"
        bodies.append(payload)
    # 缺失 / 格式错 / 未知 Key 的响应完全一致：不泄露 Key 是否存在
    assert all(b == bodies[0] for b in bodies)


@pytest.mark.parametrize(("method", "path", "body"), PATHS)
async def test_revoked_key_is_indistinguishable_from_unknown_key(
    gateway: Gateway, method: str, path: str, body: Any
) -> None:
    tenant = await seed_tenant(gateway.settings)
    revoked = await seed_api_key(gateway.settings, tenant, is_active=False)
    unknown = await _call(gateway, method, path, body, _bearer("fg-never-issued-0123456789abcdef"))
    resp = await _call(gateway, method, path, body, _bearer(revoked.raw))
    assert _assert_openai_error(resp, 401, "invalid_api_key") == unknown.json()


@pytest.mark.parametrize(("method", "path", "body"), PATHS)
async def test_expired_key_is_401_api_key_expired(
    gateway: Gateway, method: str, path: str, body: Any
) -> None:
    tenant = await seed_tenant(gateway.settings)
    expired = await seed_api_key(
        gateway.settings, tenant, expires_at=datetime.now(UTC) - timedelta(seconds=5)
    )
    resp = await _call(gateway, method, path, body, _bearer(expired.raw))
    _assert_openai_error(resp, 401, "api_key_expired")


@pytest.mark.parametrize(("method", "path", "body"), PATHS)
async def test_suspended_tenant_is_403_tenant_suspended(
    gateway: Gateway, method: str, path: str, body: Any
) -> None:
    tenant = await seed_tenant(gateway.settings, status="suspended")
    key = await seed_api_key(gateway.settings, tenant)
    resp = await _call(gateway, method, path, body, _bearer(key.raw))
    _assert_openai_error(resp, 403, "tenant_suspended")


async def test_key_with_not_yet_expired_date_and_active_tenant_is_accepted(
    gateway: Gateway,
) -> None:
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(
        gateway.settings, tenant, expires_at=datetime.now(UTC) + timedelta(hours=1)
    )
    resp = await gateway.client.get("/v1/models", headers=_bearer(key.raw))
    assert resp.status_code == 200
    assert resp.json() == {"object": "list", "data": []}


@pytest.mark.parametrize(("method", "path", "body"), PATHS)
async def test_admin_token_cannot_be_used_as_data_plane_key(
    gateway: Gateway, method: str, path: str, body: Any
) -> None:
    resp = await _call(gateway, method, path, body, _bearer(ADMIN_TOKEN))
    _assert_openai_error(resp, 401, "invalid_api_key")
    # 反向：数据面 Key 也不能访问 /admin（M1 既有保证，这里与数据面一并回归）
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant)
    admin = await gateway.client.get("/admin/tenants", headers=_bearer(key.raw))
    assert admin.status_code == 401


async def test_key_without_tenant_row_is_invalid(gateway: Gateway) -> None:
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant)
    engine = create_mysql_engine(gateway.settings)
    try:
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant})
    finally:
        await engine.dispose()
    resp = await gateway.client.get("/v1/models", headers=_bearer(key.raw))
    _assert_openai_error(resp, 401, "invalid_api_key")


async def test_authentication_happens_before_body_validation(gateway: Gateway) -> None:
    # 无 Key + 坏 JSON / 非法字段 -> 401（而不是 422）
    for content in (b"{not json", b'{"model": 5}', b""):
        resp = await gateway.client.post(
            "/v1/chat/completions", content=content, headers={"Content-Type": "application/json"}
        )
        _assert_openai_error(resp, 401, "invalid_api_key")


async def test_valid_key_with_invalid_body_gets_openai_422(gateway: Gateway) -> None:
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant)
    resp = await gateway.client.post(
        "/v1/chat/completions",
        json={"model": "gpt-x", "messages": [], "temperature": 9},
        headers=_bearer(key.raw),
    )
    payload = _assert_openai_error(resp, 422, "validation_error")
    assert payload["error"]["type"] == "invalid_request_error"
    assert payload["error"]["param"] in {"messages", "temperature"}

    bad_json = await gateway.client.post(
        "/v1/chat/completions",
        content=b"{not json",
        headers={**_bearer(key.raw), "Content-Type": "application/json"},
    )
    assert bad_json.status_code in {400, 422}
    assert set(bad_json.json()["error"]) == {"message", "type", "code", "param"}


async def test_authenticator_contract_returns_context_and_uses_short_session(
    gateway: Gateway,
) -> None:
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant, rpm_limit=7, tpm_limit=777)
    engine = create_mysql_engine(gateway.settings)
    try:
        authenticator = KeyAuthenticator(create_sessionmaker(engine))
        ctx = await authenticator.authenticate(key.raw)
        assert (ctx.tenant_id, ctx.api_key_id, ctx.rpm_limit, ctx.tpm_limit) == (
            tenant,
            key.key_id,
            7,
            777,
        )
        assert cast(Any, engine.pool).checkedout() == 0  # 鉴权结束即归还连接
        with pytest.raises(AuthenticationError):
            await authenticator.authenticate("fg-nope")
        suspended = await seed_tenant(gateway.settings, status="suspended")
        skey = await seed_api_key(gateway.settings, suspended)
        with pytest.raises(PermissionDeniedError):
            await authenticator.authenticate(skey.raw)
        assert cast(Any, engine.pool).checkedout() == 0
    finally:
        await engine.dispose()


async def test_auth_context_carries_tenant_concurrency_limit_from_one_query(
    gateway: Gateway,
) -> None:
    tenant = await seed_tenant(gateway.settings, concurrency_limit=3)
    default_tenant = await seed_tenant(gateway.settings, name="dp-default")
    key = await seed_api_key(gateway.settings, tenant)
    default_key = await seed_api_key(gateway.settings, default_tenant)
    authenticator: KeyAuthenticator = gateway.app.state.key_authenticator
    engine = gateway.app.state.mysql_engine
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        ctx = await authenticator.authenticate(key.raw)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)
    assert ctx.concurrency_limit == 3
    assert len(statements) == 1  # 一次查询（api_keys JOIN tenants）同时取出并发上限
    assert "tenants" in statements[0] and "concurrency_limit" in statements[0]
    assert (await authenticator.authenticate(default_key.raw)).concurrency_limit == 10

    changed = await gateway.client.patch(
        f"/admin/tenants/{tenant}",
        json={"version": 1, "concurrency_limit": 9},
        headers=_bearer(ADMIN_TOKEN),
    )
    assert changed.status_code == 200, changed.text
    assert (await authenticator.authenticate(key.raw)).concurrency_limit == 9  # M2 无缓存


async def test_key_authenticator_is_a_lifespan_singleton_reused_by_requests(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch
) -> None:
    singleton = gateway.app.state.key_authenticator
    assert isinstance(singleton, KeyAuthenticator)
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant)

    constructed = 0
    original_init = KeyAuthenticator.__init__

    def counting_init(self: KeyAuthenticator, *args: Any, **kwargs: Any) -> None:
        nonlocal constructed
        constructed += 1
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(KeyAuthenticator, "__init__", counting_init)
    authenticated: list[str] = []
    original_authenticate = singleton.authenticate

    async def spy(raw_key: str) -> Any:
        authenticated.append(raw_key)
        return await original_authenticate(raw_key)

    monkeypatch.setattr(singleton, "authenticate", spy)
    for _ in range(5):
        resp = await gateway.client.get("/v1/models", headers=_bearer(key.raw))
        assert resp.status_code == 200
    assert constructed == 0  # 请求路径上没有再创建任何 KeyAuthenticator
    assert authenticated == [key.raw] * 5  # 全部经由 lifespan 创建的单例
    assert gateway.app.state.key_authenticator is singleton
    assert gateway.app.state.mysql_engine.pool.checkedout() == 0  # 仍是独立短会话


async def test_mysql_connections_are_not_held_during_streaming(gateway: Gateway) -> None:
    """流式响应期间不得占用 MySQL 连接（鉴权/选渠道均为短会话）。"""
    tenant = await seed_tenant(gateway.settings)
    key = await seed_api_key(gateway.settings, tenant)
    await seed_channel(gateway.settings, base_url=gateway.upstream.base_url)
    gateway.upstream.behavior = Behavior(
        pieces=[make_sse_stream(["a"], done=False)], hang_after_pieces=True
    )
    pool = gateway.app.state.mysql_engine.pool
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=chat_body(stream=True), headers=_bearer(key.raw)
    ) as resp:
        assert resp.status_code == 200
        chunks = resp.aiter_raw()  # 持有迭代器引用：break 出 async for 会让生成器被回收并关闭连接
        await anext(chunks)
        await asyncio.sleep(0.2)
        assert pool.checkedout() == 0  # 流还在进行（上游 hang），但没有 MySQL 连接被占用
        assert gateway.upstream.active_streams == 1
    assert await gateway.upstream.wait_disconnect(1.0)
    assert await wait_until(lambda: gateway.upstream.active_streams == 0)
