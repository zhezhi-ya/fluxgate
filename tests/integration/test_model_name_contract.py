"""【严重-2】含 ``/`` 或 ``@`` 的模型名全链路：渠道映射 → 定价 → 查询；畸形/穿越名一律 422。"""

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text
from test_m1_acceptance import admin as admin
from test_m1_acceptance import app as app

pytestmark = pytest.mark.integration

PRICING_BODY = {"input_micros_per_1m": 150_000, "output_micros_per_1m": 600_000}
NAMESPACED_MODELS = [
    "deepseek-ai/DeepSeek-V3",
    "Qwen/Qwen2.5-72B-Instruct",
    "claude-3-5-sonnet@20241022",
    "org/team/model-v1.2",
]


async def _create_channel(admin: httpx.AsyncClient) -> int:
    resp = await admin.post(
        "/admin/channels",
        json={
            "name": "ns-channel",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": "sk-namespaced-0001",
        },
    )
    assert resp.status_code == 201, resp.text
    return int(resp.json()["id"])


async def test_namespaced_models_map_price_and_query(admin: httpx.AsyncClient) -> None:
    cid = await _create_channel(admin)
    put = await admin.put(
        f"/admin/channels/{cid}/models",
        json=[{"logical_model": name, "upstream_model": name} for name in NAMESPACED_MODELS],
    )
    assert put.status_code == 200, put.text
    assert [m["logical_model"] for m in put.json()] == NAMESPACED_MODELS

    for index, name in enumerate(NAMESPACED_MODELS):
        priced = await admin.put(
            f"/admin/pricings/{name}", json={**PRICING_BODY, "default_max_tokens": 1000 + index}
        )
        assert priced.status_code == 200, (name, priced.text)
        assert priced.json()["model_name"] == name

        fetched = await admin.get(f"/admin/pricings/{name}")
        assert fetched.status_code == 200, (name, fetched.text)
        assert fetched.json()["model_name"] == name
        assert fetched.json()["default_max_tokens"] == 1000 + index

    listing = await admin.get("/admin/pricings", params={"limit": 100})
    assert listing.status_code == 200
    assert {item["model_name"] for item in listing.json()["items"]} == set(NAMESPACED_MODELS)

    # 再次 PUT 同名（含 /）落在同一行，而不是新增
    again = await admin.put(
        "/admin/pricings/deepseek-ai/DeepSeek-V3", json={**PRICING_BODY, "default_max_tokens": 7}
    )
    assert again.status_code == 200 and again.json()["default_max_tokens"] == 7
    assert len((await admin.get("/admin/pricings", params={"limit": 100})).json()["items"]) == 4


async def test_static_pricings_list_route_is_not_swallowed_by_path_route(
    admin: httpx.AsyncClient,
) -> None:
    resp = await admin.get("/admin/pricings")
    assert resp.status_code == 200
    assert set(resp.json()) == {"items", "next_cursor", "has_more"}


@pytest.mark.parametrize(
    "raw_path",
    [
        "/admin/pricings/double//slash",
        "/admin/pricings/trailing/",
        "/admin/pricings/-leading-dash",
        "/admin/pricings/has space",
        "/admin/pricings/a/%2e%2e/b",
        "/admin/pricings/%2e%2e%2f%2e%2e%2ftenants",
        "/admin/pricings/a/%2e/b",
        "/admin/pricings/%2e%2e",
        "/admin/pricings/a/%2e%2e",
        "/admin/pricings/bad;name",
        "/admin/pricings/" + "m" * 129,
    ],
)
async def test_malformed_or_traversal_model_names_return_422(
    admin: httpx.AsyncClient, app: FastAPI, raw_path: str
) -> None:
    body = {**PRICING_BODY, "default_max_tokens": 10}
    # 用 %2e 编码点段：httpx 客户端不会归一化，ASGI 层解码后路径含真实 ``..``
    put = await admin.put(raw_path, json=body)
    assert put.status_code == 422, (raw_path, put.status_code, put.text)
    assert put.json()["error"]["code"] == "validation_error"

    got = await admin.get(raw_path)
    assert got.status_code == 422, (raw_path, got.status_code, got.text)

    async with app.state.mysql_engine.connect() as conn:
        assert (await conn.execute(text("SELECT COUNT(*) FROM model_pricings"))).scalar() == 0


@pytest.mark.parametrize(
    "bad_name", ["double//slash", "trailing/", "a/../b", "a/./b", "-x", "bad name", "x" * 129]
)
async def test_malformed_logical_and_upstream_models_return_422(
    admin: httpx.AsyncClient, bad_name: str
) -> None:
    cid = await _create_channel(admin)
    for item in (
        {"logical_model": bad_name, "upstream_model": "ok"},
        {"logical_model": "ok", "upstream_model": bad_name},
    ):
        resp = await admin.put(f"/admin/channels/{cid}/models", json=[item])
        assert resp.status_code == 422, (item, resp.text)
