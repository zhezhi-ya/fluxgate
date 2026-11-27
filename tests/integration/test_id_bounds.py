"""建议-2：api_keys/channels/pricing 的路径 ID 与 cursor 统一限制在 [1, 2**63-1]（超界 422）。"""

import httpx
import pytest
from test_admin_tenants_recharge import _create_tenant
from test_m1_acceptance import admin as admin
from test_m1_acceptance import app as app

pytestmark = pytest.mark.integration

MAX_BIGINT = 2**63 - 1
BAD_IDS = [0, -1, MAX_BIGINT + 1, 2**70]
BODY_KEY = {"name": "k", "rpm_limit": 60, "tpm_limit": 1000}
BODY_MODELS = [{"logical_model": "m", "upstream_model": "u"}]


@pytest.mark.parametrize("bad_id", BAD_IDS)
@pytest.mark.parametrize(
    ("method", "template", "body"),
    [
        ("GET", "/admin/tenants/{id}/api-keys", None),
        ("POST", "/admin/tenants/{id}/api-keys", BODY_KEY),
        ("PATCH", "/admin/api-keys/{id}", {"name": "n"}),
        ("POST", "/admin/api-keys/{id}/revoke", None),
        ("GET", "/admin/channels/{id}", None),
        ("PATCH", "/admin/channels/{id}", {"is_enabled": False}),
        ("PUT", "/admin/channels/{id}/models", BODY_MODELS),
    ],
)
async def test_out_of_range_path_ids_return_422(
    admin: httpx.AsyncClient, method: str, template: str, body: object, bad_id: int
) -> None:
    resp = await admin.request(method, template.format(id=bad_id), json=body)
    assert resp.status_code == 422, (method, template, bad_id, resp.text)
    assert resp.json()["error"]["code"] == "validation_error"


async def test_max_bigint_path_id_is_accepted_and_reaches_the_database(
    admin: httpx.AsyncClient,
) -> None:
    for method, path in (
        ("GET", f"/admin/channels/{MAX_BIGINT}"),
        ("POST", f"/admin/api-keys/{MAX_BIGINT}/revoke"),
        ("GET", f"/admin/tenants/{MAX_BIGINT}/api-keys"),
    ):
        resp = await admin.request(method, path)
        assert resp.status_code == 404, (method, path, resp.text)


@pytest.mark.parametrize("bad_cursor", [0, -1, MAX_BIGINT + 1, 2**70])
async def test_out_of_range_cursors_return_422(admin: httpx.AsyncClient, bad_cursor: int) -> None:
    tid = (await _create_tenant(admin))["id"]
    for path in ("/admin/channels", "/admin/pricings", f"/admin/tenants/{tid}/api-keys"):
        resp = await admin.get(path, params={"cursor": bad_cursor})
        assert resp.status_code == 422, (path, bad_cursor, resp.text)


async def test_max_bigint_cursor_is_accepted(admin: httpx.AsyncClient) -> None:
    tid = (await _create_tenant(admin))["id"]
    for path in ("/admin/channels", "/admin/pricings", f"/admin/tenants/{tid}/api-keys"):
        resp = await admin.get(path, params={"cursor": MAX_BIGINT})
        assert resp.status_code == 200, (path, resp.text)
