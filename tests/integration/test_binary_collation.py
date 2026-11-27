"""【严重-1】标识符二进制（大小写敏感）排序规则：幂等键、模型名与唯一键语义（真实 MySQL 8.0）。"""

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from test_admin_tenants_recharge import _balance, _create_tenant, _ledger_count, _recharge
from test_m1_acceptance import admin as admin
from test_m1_acceptance import app as app

pytestmark = pytest.mark.integration


async def test_idempotency_keys_differing_only_by_case_are_independent_recharges(
    admin: httpx.AsyncClient, app: FastAPI
) -> None:
    tid = (await _create_tenant(admin))["id"]

    first = await _recharge(admin, tid, 100, "Order-Abc")
    second = await _recharge(admin, tid, 100, "Order-abc")
    third = await _recharge(admin, tid, 250, "ORDER-ABC")  # 金额不同也不应被误报 409

    assert [first.status_code, second.status_code, third.status_code] == [201, 201, 201]
    assert (
        len({first.json()["ledger_id"], second.json()["ledger_id"], third.json()["ledger_id"]}) == 3
    )
    assert first.json()["request_id"] == f"recharge:{tid}:Order-Abc"
    assert second.json()["request_id"] == f"recharge:{tid}:Order-abc"
    assert await _ledger_count(app, tid) == 3
    assert await _balance(app, tid) == (450, 450)

    # 完全相同的键仍然是幂等重放：不重复入账
    replay = await _recharge(admin, tid, 100, "Order-abc")
    assert replay.status_code == 200
    assert replay.json() == second.json()
    conflict = await _recharge(admin, tid, 7, "Order-Abc")
    assert conflict.status_code == 409
    assert await _ledger_count(app, tid) == 3
    assert await _balance(app, tid) == (450, 450)


async def test_pricing_model_name_is_case_sensitive(admin: httpx.AsyncClient) -> None:
    body = {"input_micros_per_1m": 1, "output_micros_per_1m": 2, "default_max_tokens": 10}
    upper = await admin.put("/admin/pricings/GPT-4o", json=body)
    lower = await admin.put("/admin/pricings/gpt-4o", json={**body, "input_micros_per_1m": 9})
    assert upper.status_code == lower.status_code == 200
    assert upper.json()["id"] != lower.json()["id"]
    assert upper.json()["model_name"] == "GPT-4o" and lower.json()["model_name"] == "gpt-4o"

    assert (await admin.get("/admin/pricings/GPT-4o")).json()["input_micros_per_1m"] == 1
    assert (await admin.get("/admin/pricings/gpt-4o")).json()["input_micros_per_1m"] == 9
    assert (await admin.get("/admin/pricings/Gpt-4o")).status_code == 404

    # uk_model_name 仍然有效：同名再次 PUT 落在同一行
    again = await admin.put("/admin/pricings/gpt-4o", json={**body, "input_micros_per_1m": 11})
    assert again.json()["id"] == lower.json()["id"]
    assert len((await admin.get("/admin/pricings")).json()["items"]) == 2


async def test_channel_logical_model_is_case_sensitive_and_exact_duplicates_rejected(
    admin: httpx.AsyncClient, app: FastAPI
) -> None:
    channel = await admin.post(
        "/admin/channels",
        json={
            "name": "case-ch",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": "sk-case-sensitive-0001",
        },
    )
    cid = channel.json()["id"]
    path = f"/admin/channels/{cid}/models"

    ok = await admin.put(
        path,
        json=[
            {"logical_model": "GPT-4o", "upstream_model": "u-upper"},
            {"logical_model": "gpt-4o", "upstream_model": "u-lower"},
        ],
    )
    assert ok.status_code == 200
    assert [(m["logical_model"], m["upstream_model"]) for m in ok.json()] == [
        ("GPT-4o", "u-upper"),
        ("gpt-4o", "u-lower"),
    ]

    exact = await admin.put(
        path,
        json=[
            {"logical_model": "gpt-4o", "upstream_model": "a"},
            {"logical_model": "gpt-4o", "upstream_model": "b"},
        ],
    )
    assert exact.status_code == 422

    async with app.state.mysql_engine.connect() as conn:
        rows = (
            await conn.execute(
                text("SELECT logical_model FROM channel_models WHERE channel_id=:c ORDER BY id"),
                {"c": cid},
            )
        ).all()
    assert [r[0] for r in rows] == ["GPT-4o", "gpt-4o"]


async def test_unique_keys_remain_effective_and_case_sensitive(app: FastAPI) -> None:
    """uk_request_id / uk_model_name / uk_channel_logical_model / uk_key_hash 有效且区分大小写。"""
    engine = app.state.mysql_engine

    async def run(sql: str, **params: object) -> None:
        async with engine.begin() as conn:
            await conn.execute(text(sql), params)

    ledger_sql = (
        "INSERT INTO quota_ledgers (request_id, tenant_id, change_type, amount_micros, "
        "balance_after_micros) VALUES (:r, 1, 'RECHARGE', 1, 1)"
    )
    await run(ledger_sql, r="Req-X")
    await run(ledger_sql, r="req-x")  # 仅大小写不同 -> 独立
    with pytest.raises(IntegrityError):
        await run(ledger_sql, r="Req-X")

    pricing_sql = (
        "INSERT INTO model_pricings (model_name, input_micros_per_1m, output_micros_per_1m) "
        "VALUES (:m, 1, 1)"
    )
    await run(pricing_sql, m="Model-A")
    await run(pricing_sql, m="model-a")
    with pytest.raises(IntegrityError):
        await run(pricing_sql, m="Model-A")

    mapping_sql = (
        "INSERT INTO channel_models (channel_id, logical_model, upstream_model) VALUES (1, :m, 'u')"
    )
    await run(mapping_sql, m="Alpha")
    await run(mapping_sql, m="alpha")
    with pytest.raises(IntegrityError):
        await run(mapping_sql, m="Alpha")

    key_sql = (
        "INSERT INTO api_keys (tenant_id, name, key_prefix, key_hash) "
        "VALUES (1, 'k', 'fg-12345', :h)"
    )
    await run(key_sql, h="a" * 64)
    await run(key_sql, h="A" * 64)
    with pytest.raises(IntegrityError):
        await run(key_sql, h="a" * 64)
