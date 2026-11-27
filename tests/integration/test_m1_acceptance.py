"""M1 验收：经真实管理员鉴权，走完 开户→充值→发 Key→建渠道/映射→定价（真实 MySQL+Redis）。"""

import asyncio
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from sqlalchemy import text

from fluxgate.config import get_settings
from fluxgate.main import create_app

pytestmark = pytest.mark.integration

ADMIN_TOKEN = "m1-acceptance-admin-token-0123456789"
AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
FERNET_KEY = Fernet.generate_key().decode()
UPSTREAM_SECRET = "sk-upstream-super-secret-1234"


def _alembic(*args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args], capture_output=True, text=True, check=False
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
    monkeypatch.setenv("FERNET_KEY", FERNET_KEY)
    get_settings.cache_clear()
    application = create_app()
    async with application.router.lifespan_context(application):
        yield application
    get_settings.cache_clear()


@pytest.fixture
async def anon(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
        yield ac


@pytest.fixture
async def admin(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://testserver", headers=AUTH
    ) as ac:
        yield ac


async def test_all_admin_route_families_require_auth_before_body_parsing(
    anon: httpx.AsyncClient,
) -> None:
    """每个 /admin 路由族：无 token → 401；带坏 JSON 体且无 token 也必须 401（而不是 422）。"""
    cases = [
        ("POST", "/admin/tenants"),
        ("GET", "/admin/tenants"),
        ("POST", "/admin/tenants/1/recharges"),
        ("POST", "/admin/tenants/1/api-keys"),
        ("PATCH", "/admin/api-keys/1"),
        ("POST", "/admin/api-keys/1/revoke"),
        ("POST", "/admin/channels"),
        ("GET", "/admin/channels"),
        ("PUT", "/admin/channels/1/models"),
        ("PUT", "/admin/pricings/gpt-x"),
        ("GET", "/admin/pricings"),
    ]
    for method, path in cases:
        resp = await anon.request(method, path)
        assert resp.status_code == 401, (method, path, resp.status_code)
        bad = await anon.request(
            method, path, content=b"{not json", headers={"Content-Type": "application/json"}
        )
        assert bad.status_code == 401, (method, path, "bad-body", bad.status_code)
        wrong = await anon.request(method, path, headers={"Authorization": "Bearer wrong"})
        assert wrong.status_code == 401, (method, path, "wrong-token", wrong.status_code)
        assert wrong.json()["error"]["type"]


async def test_open_tenant_recharge_issue_key_flow(
    admin: httpx.AsyncClient, anon: httpx.AsyncClient, app: FastAPI
) -> None:
    # 开户
    resp = await admin.post("/admin/tenants", json={"name": "acceptance-co"})
    assert resp.status_code == 201, resp.text
    tenant = resp.json()
    tid = tenant["id"]
    assert tenant["balance_micros"] == 0

    # 充值 + 幂等重放
    first = await admin.post(
        f"/admin/tenants/{tid}/recharges",
        json={"amount_micros": 5_000_000},
        headers={"Idempotency-Key": "acc-1"},
    )
    assert first.status_code == 201, first.text
    replay = await admin.post(
        f"/admin/tenants/{tid}/recharges",
        json={"amount_micros": 5_000_000},
        headers={"Idempotency-Key": "acc-1"},
    )
    assert replay.status_code == 200
    assert replay.json() == first.json()
    conflict = await admin.post(
        f"/admin/tenants/{tid}/recharges",
        json={"amount_micros": 1},
        headers={"Idempotency-Key": "acc-1"},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"
    got = await admin.get(f"/admin/tenants/{tid}")
    assert got.json()["balance_micros"] == 5_000_000

    # 发 Key：明文只返回一次，库内无明文
    created = await admin.post(
        f"/admin/tenants/{tid}/api-keys",
        json={"name": "k1", "rpm_limit": 60, "tpm_limit": 100_000},
    )
    assert created.status_code == 201, created.text
    raw = created.json()["key"]
    assert raw.startswith("fg-")
    listing = await admin.get(f"/admin/tenants/{tid}/api-keys")
    assert listing.status_code == 200
    assert raw not in listing.text
    async with app.state.mysql_engine.connect() as conn:
        rows = (await conn.execute(text("SELECT key_prefix, key_hash FROM api_keys"))).all()
    assert len(rows) == 1
    assert rows[0][0] == raw[:8]
    assert raw not in rows[0][1] and len(rows[0][1]) == 64

    # 吊销（幂等）
    key_id = created.json()["id"]
    for _ in range(2):
        revoked = await admin.post(f"/admin/api-keys/{key_id}/revoke")
        assert revoked.status_code == 200
        assert revoked.json()["is_active"] is False

    # 管理端不接受租户 API Key 作为管理员凭据
    forged = await anon.get("/admin/tenants", headers={"Authorization": f"Bearer {raw}"})
    assert forged.status_code == 401


async def test_channel_and_pricing_flow_never_leaks_secrets(
    admin: httpx.AsyncClient, app: FastAPI
) -> None:
    resp = await admin.post(
        "/admin/channels",
        json={
            "name": "mock-a",
            "provider_type": "mock",
            "base_url": "http://mock-upstream:8001/",
            "api_key": UPSTREAM_SECRET,
        },
    )
    assert resp.status_code == 201, resp.text
    assert UPSTREAM_SECRET not in resp.text
    channel = resp.json()
    assert channel["api_key_masked"].endswith("1234")
    cid = channel["id"]

    put = await admin.put(
        f"/admin/channels/{cid}/models",
        json=[{"logical_model": "gpt-x", "upstream_model": "mock-gpt-x"}],
    )
    assert put.status_code == 200, put.text
    dup = await admin.put(
        f"/admin/channels/{cid}/models",
        json=[
            {"logical_model": "dup", "upstream_model": "a"},
            {"logical_model": "dup", "upstream_model": "b"},
        ],
    )
    assert dup.status_code == 422

    got = await admin.get(f"/admin/channels/{cid}")
    assert UPSTREAM_SECRET not in got.text
    assert (await admin.get("/admin/channels")).status_code == 200
    async with app.state.mysql_engine.connect() as conn:
        enc = (await conn.execute(text("SELECT api_key_enc FROM upstream_channels"))).scalar()
        mapped = (await conn.execute(text("SELECT logical_model FROM channel_models"))).all()
    assert enc and UPSTREAM_SECRET not in enc
    assert Fernet(FERNET_KEY.encode()).decrypt(enc.encode()).decode() == UPSTREAM_SECRET
    assert [r[0] for r in mapped] == ["gpt-x"]

    body = {
        "input_micros_per_1m": 150_000,
        "output_micros_per_1m": 600_000,
        "default_max_tokens": 2048,
    }
    p1 = await admin.put("/admin/pricings/gpt-x", json=body)
    assert p1.status_code in (200, 201), p1.text
    body["output_micros_per_1m"] = 700_000
    p2 = await admin.put("/admin/pricings/gpt-x", json=body)
    assert p2.status_code in (200, 201)
    one = await admin.get("/admin/pricings/gpt-x")
    assert one.json()["output_micros_per_1m"] == 700_000
    assert len((await admin.get("/admin/pricings")).json()["items"]) == 1


async def test_concurrent_mixed_admin_writes_do_not_corrupt_balance(
    admin: httpx.AsyncClient,
) -> None:
    tenant = (await admin.post("/admin/tenants", json={"name": "mix"})).json()
    tid = tenant["id"]

    async def recharge(i: int) -> int:
        r = await admin.post(
            f"/admin/tenants/{tid}/recharges",
            json={"amount_micros": 1_000},
            headers={"Idempotency-Key": f"mix-{i % 10}"},
        )
        return r.status_code

    codes = await asyncio.gather(*(recharge(i) for i in range(40)))
    assert set(codes) <= {200, 201}
    assert codes.count(201) == 10
    assert (await admin.get(f"/admin/tenants/{tid}")).json()["balance_micros"] == 10_000
