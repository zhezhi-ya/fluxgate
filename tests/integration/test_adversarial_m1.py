"""M1 边界与故障恢复测试，使用真实存储和控制面路由。"""

import asyncio
import hashlib
import json
import logging
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from test_admin_tenants_recharge import _balance, _create_tenant, _ledger_count, _recharge
from test_m1_acceptance import ADMIN_TOKEN, UPSTREAM_SECRET
from test_m1_acceptance import _schema as _schema
from test_m1_acceptance import admin as admin
from test_m1_acceptance import anon as anon
from test_m1_acceptance import app as app

from fluxgate.api.admin.schemas.channels import normalize_http_base_url
from fluxgate.config import get_settings
from fluxgate.storage.mysql.repositories.channels import ChannelRepository
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository, build_recharge_request_id
from fluxgate.storage.redis.balance_sync import quota_balance_key

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mixed", [False, True])
async def test_hundred_recharges_share_one_ledger(
    admin: httpx.AsyncClient, app: FastAPI, mixed: bool
) -> None:
    tid = (await _create_tenant(admin))["id"]
    key = quota_balance_key(tid)
    await app.state.redis.set(key, 0)
    replies = await asyncio.gather(
        *(_recharge(admin, tid, i + 1 if mixed else 1, "a:b") for i in range(100))
    )
    assert sorted(r.status_code for r in replies) == sorted([201] + [409 if mixed else 200] * 99)
    winner = next(r.json()["amount_micros"] for r in replies if r.status_code == 201)
    assert await _ledger_count(app, tid) == 1
    assert await _balance(app, tid) == (winner, winner)
    assert await app.state.redis.get(key) == str(winner)


def test_colon_in_request_id_round_trips() -> None:
    for tenant in (1, 12, 123):
        for key in ("2:x", "a:b", "x", "::"):
            assert build_recharge_request_id(tenant, key).split(":", 2) == [
                "recharge",
                str(tenant),
                key,
            ]


@pytest.mark.parametrize("total", [False, True])
async def test_overflow_preserves_all_stores(
    admin: httpx.AsyncClient, app: FastAPI, total: bool
) -> None:
    tid = (await _create_tenant(admin))["id"]
    maximum = 2**63 - 1
    before = (0, maximum) if total else (maximum, maximum)
    async with app.state.mysql_engine.begin() as conn:
        await conn.execute(
            text("UPDATE tenants SET balance_micros=:b,total_recharged_micros=:t WHERE id=:id"),
            {"b": before[0], "t": before[1], "id": tid},
        )
    key = quota_balance_key(tid)
    await app.state.redis.set(key, before[0])
    assert (await _recharge(admin, tid, 1, "overflow")).status_code == 422
    assert await _balance(app, tid) == before
    assert await _ledger_count(app, tid) == 0
    assert await app.state.redis.get(key) == str(before[0])


@pytest.mark.parametrize("phase", ["insert", "commit"])
async def test_failed_transactions_release_connections(
    admin: httpx.AsyncClient, app: FastAPI, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    tid = (await _create_tenant(admin))["id"]
    key = quota_balance_key(tid)
    await app.state.redis.set(key, 0)
    pool = app.state.mysql_engine.pool
    baseline = pool.checkedout()
    fault = AsyncMock(side_effect=RuntimeError("simulated storage failure"))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url=admin.base_url,
        headers=admin.headers,
    ) as client:
        with monkeypatch.context() as patch:
            if phase == "commit":
                patch.setattr(AsyncSession, "commit", fault)
            else:
                patch.setattr(LedgerRepository, "_insert_recharge_ledger", fault)
            for _ in range(50):
                assert (await _recharge(client, tid, 7, "retry")).status_code == 500
        assert fault.await_count == 50
        assert pool.checkedout() == baseline
        assert await _balance(app, tid) == (0, 0)
        assert await _ledger_count(app, tid) == 0
        assert await app.state.redis.get(key) == "0"
        assert (await _recharge(client, tid, 7, "retry")).status_code == 201
        assert await _balance(app, tid) == (7, 7)
        assert await app.state.redis.get(key) == "7"


@pytest.mark.parametrize(
    "body", [b"{}", b'{"amount_micros":1e2}', b'{"amount_micros":' + b"9" * 256 + b"}"]
)
async def test_raw_recharge_validation(admin: httpx.AsyncClient, app: FastAPI, body: bytes) -> None:
    tid = (await _create_tenant(admin))["id"]
    resp = await admin.post(
        f"/admin/tenants/{tid}/recharges",
        content=body,
        headers={"Content-Type": "application/json", "Idempotency-Key": "edge"},
    )
    assert resp.status_code == 422
    assert await _balance(app, tid) == (0, 0)
    assert await _ledger_count(app, tid) == 0


async def test_patch_races_recharge(admin: httpx.AsyncClient, app: FastAPI) -> None:
    tid = (await _create_tenant(admin))["id"]
    path = f"/admin/tenants/{tid}"
    credit, *updates = await asyncio.gather(
        _recharge(admin, tid, 17, "patch"),
        *(admin.patch(path, json={"name": f"n{i}", "version": 1}) for i in range(20)),
    )
    assert credit.status_code == 201
    assert sorted(r.status_code for r in updates) == [200] + [409] * 19
    assert (await admin.get(path)).json()["version"] == 2
    assert await _balance(app, tid) == (17, 17)


@pytest.mark.parametrize(
    "token", ["null", ADMIN_TOKEN[:-1] + "x", hashlib.sha256(ADMIN_TOKEN.encode()).hexdigest()]
)
async def test_invalid_credentials_redacted(
    anon: httpx.AsyncClient, token: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    resp = await anon.get("/admin/tenants", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 401
    assert json.dumps(token) not in resp.text and token not in caplog.text


@pytest.mark.parametrize("param", ["name", "model_name", "logical_model", "cursor", "limit"])
async def test_quote_in_admin_fields(admin: httpx.AsyncClient, param: str) -> None:
    value = "O'Reilly"
    if param == "name":
        tenant = await _create_tenant(admin, value)
        assert (await admin.get(f"/admin/tenants/{tenant['id']}")).json()["name"] == value
    elif param == "model_name":
        assert (await admin.get(f"/admin/pricings/{value}")).status_code == 422
    elif param == "logical_model":
        reply = await admin.put(
            "/admin/channels/1/models",
            json=[{"logical_model": value, "upstream_model": "ordinary"}],
        )
        assert reply.status_code == 422
    else:
        assert (await admin.get("/admin/tenants", params={param: value})).status_code == 422


async def test_channel_internal_failure_redacts_key(
    admin: httpx.AsyncClient, app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    failure = AsyncMock(side_effect=RuntimeError("synthetic failure"))
    monkeypatch.setattr(ChannelRepository, "create_channel", failure)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url=admin.base_url,
        headers=admin.headers,
    ) as client:
        resp = await client.post(
            "/admin/channels",
            json={
                "name": "error",
                "api_key": UPSTREAM_SECRET,
                "provider_type": "mock",
                "base_url": "https://example.test",
            },
        )
    failure.assert_awaited_once()
    assert resp.status_code == 500 and UPSTREAM_SECRET not in resp.text


class UnexpectedTenantCreated(AssertionError):
    """解析器接受了应被拒绝的请求体。"""


@pytest.mark.parametrize(
    "body_kind",
    [
        pytest.param(
            "large",
            marks=pytest.mark.xfail(
                strict=True, raises=UnexpectedTenantCreated, reason="BUG-1: 超限请求体仍创建租户"
            ),
        ),
        "nested",
        pytest.param(
            "duplicate",
            marks=pytest.mark.xfail(
                strict=True, raises=UnexpectedTenantCreated, reason="BUG-2: 重复 JSON 键仍创建租户"
            ),
        ),
    ],
)
async def test_invalid_body_rejected(admin: httpx.AsyncClient, body_kind: str) -> None:
    if body_kind == "large":
        body = b'{"name":"large"}' + b" " * (10 * 1024 * 1024)
    elif body_kind == "duplicate":
        body = b'{"name":"first","name":"second"}'
    else:
        body = b'{"name":' + b"[" * 64 + b"0" + b"]" * 64 + b"}"
    async with asyncio.timeout(10):
        resp = await admin.post(
            "/admin/tenants", content=body, headers={"Content-Type": "application/json"}
        )
    if resp.status_code == 201:
        raise UnexpectedTenantCreated(body_kind)
    assert 400 <= resp.status_code < 500


@pytest.mark.parametrize(
    "headers",
    [
        [(b"authorization", b"Bearer wrong Bearer other")],
        [(b"authorization", b" Bearer wrong ")],
        [(b"authorization", b"Bearer\twrong")],
        [(b"authorization", b"bEaReR wrong")],
        [(b"authorization", b"Bearer")],
        [(b"authorization", b"Basic wrong")],
        [(b"authorization", b"Bearer " + b"x" * 10240)],
        [(b"authorization", b"Bearer wrong\xff")],
        [(b"authorization", b"Bearer wrong\x01")],
        [(b"authorization", b"Bearer wrong"), (b"authorization", b"Bearer other")],
    ],
    ids=[
        "multiple-schemes",
        "spaces",
        "tab",
        "scheme-case",
        "empty",
        "basic",
        "length",
        "utf8",
        "control",
        "duplicates",
    ],
)
async def test_invalid_header_denied(
    anon: httpx.AsyncClient, headers: list[tuple[bytes, bytes]], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    resp = await anon.get("/admin/tenants", headers=headers)
    assert resp.status_code == 401
    for _, value in headers:
        if value != b"Bearer":
            assert value.decode("latin1") not in resp.text + caplog.text


class RouteStatusMismatch(AssertionError):
    """框架在进入管理路由前已返回响应。"""


method_status = pytest.mark.xfail(
    strict=True, raises=RouteStatusMismatch, reason="BUG-3: 未鉴权方法返回 405"
)
slash_status = pytest.mark.xfail(
    strict=True, raises=RouteStatusMismatch, reason="BUG-4: 未鉴权尾斜杠返回 307"
)


@pytest.mark.parametrize(
    ("method", "path"),
    [
        pytest.param("HEAD", "/admin/tenants", marks=method_status),
        pytest.param("OPTIONS", "/admin/tenants", marks=method_status),
        pytest.param("GET", "/admin/tenants/", marks=slash_status),
        ("GET", "/admin//tenants"),
        ("GET", "/ADMIN/tenants"),
        ("GET", "/admin/../admin/tenants"),
        ("GET", "/admin/%74enants"),
        ("GET", "/admin/missing"),
    ],
)
async def test_anonymous_route_status(anon: httpx.AsyncClient, method: str, path: str) -> None:
    response = await anon.request(method, path, follow_redirects=False)
    if method in ("HEAD", "OPTIONS") and response.status_code == 405:
        raise RouteStatusMismatch(405)
    if path.endswith("/") and response.status_code == 307:
        raise RouteStatusMismatch(307)
    assert response.status_code in (401, 404)


async def test_documentation_visibility(anon: httpx.AsyncClient) -> None:
    docs = await anon.get("/docs")
    schema = await anon.get("/openapi.json")
    if schema.status_code == 200:
        paths = schema.json()["paths"]
        for path, methods in paths.items():
            if path.startswith("/admin/"):
                assert all(operation.get("security") for operation in methods.values())
        print("public_admin_schema=", "/admin/tenants" in paths, "docs_status=", docs.status_code)
    else:
        assert schema.status_code in (401, 403, 404)


@pytest.mark.parametrize("configured", ["", "   "])
async def test_blank_configuration_denies_admin(
    anon: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch, configured: str
) -> None:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", configured)
    get_settings.cache_clear()
    for value in ("Bearer ", "Bearer    ", f"Bearer {ADMIN_TOKEN}"):
        assert (
            await anon.get("/admin/tenants", headers={"Authorization": value})
        ).status_code == 401


async def test_issued_keys_unique_and_revoked_state_persists(
    admin: httpx.AsyncClient, app: FastAPI
) -> None:
    tid = (await _create_tenant(admin))["id"]
    path = f"/admin/tenants/{tid}/api-keys"
    replies = await asyncio.gather(
        *(
            admin.post(path, json={"name": f"k{i}", "rpm_limit": 60, "tpm_limit": 1000})
            for i in range(200)
        )
    )
    assert all(r.status_code == 201 for r in replies)
    raw = {r.json()["key"] for r in replies}
    assert len(raw) == 200
    async with app.state.mysql_engine.connect() as conn:
        rows = (
            await conn.execute(
                text("SELECT key_prefix,key_hash FROM api_keys WHERE tenant_id=:t"), {"t": tid}
            )
        ).all()
    assert set(rows) == {(k[:8], hashlib.sha256(k.encode()).hexdigest()) for k in raw}
    key_path = f"/admin/api-keys/{replies[0].json()['id']}"
    for _ in range(2):
        assert (await admin.post(key_path + "/revoke")).status_code == 200
    updated = await admin.patch(key_path, json={"name": "archived"})
    assert updated.status_code == 200 and updated.json()["is_active"] is False


@pytest.mark.parametrize(
    "url",
    [
        "file:///example",
        "javascript:void(0)",
        "http://",
        "https://ex ample.test",
        "https://exam\nple.test",
        "https://example.test/" + "x" * 4096,
    ],
)
def test_invalid_channel_url(url: str) -> None:
    with pytest.raises(ValueError):
        normalize_http_base_url(url)


@pytest.mark.parametrize(
    "params",
    [
        {"cursor": "-1"},
        {"cursor": "0"},
        {"cursor": str(2**100)},
        {"cursor": "abc"},
        {"limit": "101"},
    ],
)
async def test_cursor_bounds(admin: httpx.AsyncClient, params: dict[str, str]) -> None:
    assert (await admin.get("/admin/tenants", params=params)).status_code == 422


async def test_channel_and_issued_key_log_redaction(
    admin: httpx.AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    payload = {
        "name": "redaction",
        "api_key": UPSTREAM_SECRET,
        "provider_type": "mock",
        "base_url": "https://example.test",
    }
    replies = [
        await admin.post("/admin/channels", json=payload),
        await admin.post("/admin/channels", json={**payload, "provider_type": "invalid"}),
        await admin.patch("/admin/channels/9223372036854775807", json={"api_key": UPSTREAM_SECRET}),
    ]
    assert [r.status_code for r in replies] == [201, 422, 404]
    assert all(UPSTREAM_SECRET not in r.text for r in replies)
    tid = (await _create_tenant(admin))["id"]
    reply = await admin.post(
        f"/admin/tenants/{tid}/api-keys", json={"name": "audit", "rpm_limit": 60, "tpm_limit": 1000}
    )
    assert reply.status_code == 201
    audit = [r for r in caplog.records if getattr(r, "event", None) == "admin_audit"]
    assert len(audit) == 5
    fields = caplog.text + repr([vars(r) for r in caplog.records])
    for secret in (UPSTREAM_SECRET, ADMIN_TOKEN, reply.json()["key"]):
        assert secret not in fields


async def test_invalid_utf8_returns_client_error(admin: httpx.AsyncClient) -> None:
    reply = await admin.post(
        "/admin/tenants", content=b'{"name":"\xff"}', headers={"Content-Type": "application/json"}
    )
    assert 400 <= reply.status_code < 500
