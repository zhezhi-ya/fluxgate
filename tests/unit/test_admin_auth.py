"""管理员鉴权全部分支单元测试（DEV_SPEC 6.6.1）：不依赖真实 MySQL / Redis。

关键技巧：携带正确 token 访问路径参数非法的端点（如 ``/admin/tenants/abc``）会得到 422，
这证明鉴权已通过且未触达数据库；未鉴权则必须先得到 401。
"""

import hashlib
import logging
from collections.abc import AsyncIterator

import httpx
import pytest
from fastapi import FastAPI

from fluxgate.api.admin.auth import extract_bearer_token
from fluxgate.config import get_settings
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

ADMIN_TOKEN = "unit-admin-token-Zx9!Qw"
PROBE_PATH = "/admin/tenants/abc"  # 鉴权通过 → 422（path 非整数），未通过 → 401


def _build_client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver")


@pytest.fixture
async def admin_client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[httpx.AsyncClient]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", ADMIN_TOKEN)
    get_settings.cache_clear()
    async with _build_client(create_app()) as ac:
        yield ac


def _assert_unauthorized(resp: httpx.Response) -> None:
    assert resp.status_code == 401, resp.text
    assert resp.headers["www-authenticate"] == "Bearer"
    error = resp.json()["error"]
    assert error["type"] == "authentication_error"
    assert error["code"] == "unauthorized"
    assert set(error) == {"message", "type", "code", "param"}
    assert ADMIN_TOKEN not in resp.text


@pytest.mark.parametrize(
    "header_value",
    [
        pytest.param(None, id="missing-header"),
        pytest.param("", id="empty-header"),
        pytest.param("Bearer", id="scheme-only"),
        pytest.param("Bearer ", id="scheme-empty-token"),
        pytest.param("Basic " + ADMIN_TOKEN, id="wrong-scheme-basic"),
        pytest.param("Token " + ADMIN_TOKEN, id="wrong-scheme-token"),
        pytest.param(ADMIN_TOKEN, id="no-scheme"),
        pytest.param("Bearer wrong-token", id="wrong-token"),
        pytest.param("Bearer " + ADMIN_TOKEN + "x", id="token-with-suffix"),
        pytest.param("Bearer " + ADMIN_TOKEN[:-1], id="token-prefix"),
        pytest.param("Bearer " + ADMIN_TOKEN.upper(), id="token-case-differs"),
        pytest.param("Bearer " + ADMIN_TOKEN + " extra", id="token-with-trailing-part"),
        pytest.param("Bearer " + "é" * 20, id="non-ascii-latin1-token"),
    ],
)
async def test_invalid_credentials_are_rejected_with_401(
    admin_client: httpx.AsyncClient,
    header_value: str | None,
) -> None:
    headers: dict[bytes, bytes] = {}
    if header_value is not None:
        headers[b"Authorization"] = header_value.encode("latin-1")
    _assert_unauthorized(await admin_client.get(PROBE_PATH, headers=headers))


@pytest.mark.parametrize("scheme", ["Bearer", "bearer", "BEARER", "bEaReR"])
async def test_correct_token_passes_and_scheme_is_case_insensitive(
    admin_client: httpx.AsyncClient,
    scheme: str,
) -> None:
    resp = await admin_client.get(PROBE_PATH, headers={"Authorization": f"{scheme} {ADMIN_TOKEN}"})
    # 鉴权通过，随后因路径参数非法得到 422（而非 401）
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"


async def test_extra_whitespace_between_scheme_and_token_is_tolerated(
    admin_client: httpx.AsyncClient,
) -> None:
    resp = await admin_client.get(
        PROBE_PATH,
        headers={"Authorization": f"Bearer   {ADMIN_TOKEN}"},
    )
    assert resp.status_code == 422


@pytest.mark.parametrize("configured", [None, "", "   "], ids=["unset", "empty", "whitespace"])
async def test_empty_or_unconfigured_token_never_allows_access(
    monkeypatch: pytest.MonkeyPatch,
    configured: str | None,
) -> None:
    """配置 token 为空/未配置 → 一律 401，哪怕请求也带空 token 或各种猜测值。"""
    if configured is None:
        monkeypatch.delenv("ADMIN_BOOTSTRAP_TOKEN", raising=False)
    else:
        monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", configured)
    get_settings.cache_clear()

    async with _build_client(create_app()) as ac:
        candidates: list[dict[str, str]] = [
            {},
            {"Authorization": "Bearer"},
            {"Authorization": "Bearer "},
            {"Authorization": "Bearer  "},
            {"Authorization": "Bearer null"},
            {"Authorization": "Bearer " + hashlib.sha256(b"").hexdigest()},
            {"Authorization": f"Bearer {ADMIN_TOKEN}"},
        ]
        for headers in candidates:
            for method, path in (
                ("GET", PROBE_PATH),
                ("GET", "/admin/tenants"),
                ("POST", "/admin/tenants"),
                ("POST", "/admin/tenants/1/recharges"),
            ):
                resp = await ac.request(method, path, headers=headers)
                assert resp.status_code == 401, f"{method} {path} {headers}: {resp.status_code}"
                assert resp.headers["www-authenticate"] == "Bearer"


async def test_unauthenticated_request_gets_401_before_body_parsing(
    admin_client: httpx.AsyncClient,
) -> None:
    """非法 JSON body 的未鉴权请求必须得到 401 而不是 422（AdminAPIRoute 先鉴权）。"""
    bad_body = b"{not-json"
    json_header = {"Content-Type": "application/json"}
    _assert_unauthorized(
        await admin_client.post("/admin/tenants", content=bad_body, headers=json_header)
    )
    _assert_unauthorized(
        await admin_client.patch("/admin/tenants/1", content=bad_body, headers=json_header)
    )
    # 鉴权通过后才轮到校验 → 422
    resp = await admin_client.post(
        "/admin/tenants",
        content=b"{not-json",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert resp.status_code == 422


async def test_missing_idempotency_key_without_auth_is_401_not_422(
    admin_client: httpx.AsyncClient,
) -> None:
    resp = await admin_client.post("/admin/tenants/1/recharges", json={"amount_micros": 1})
    _assert_unauthorized(resp)


async def test_token_and_hash_never_logged_or_leaked(
    admin_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    wrong = "wrong-token-LEAKPROBE"
    digests = [
        hashlib.sha256(ADMIN_TOKEN.encode()).hexdigest(),
        hashlib.sha256(wrong.encode()).hexdigest(),
    ]
    responses = [
        await admin_client.get(PROBE_PATH, headers={"Authorization": f"Bearer {wrong}"}),
        await admin_client.get(PROBE_PATH, headers={"Authorization": f"Bearer {ADMIN_TOKEN}"}),
        await admin_client.post(
            "/admin/tenants",
            json={"name": "x"},
            headers={"Authorization": f"Bearer {wrong}"},
        ),
    ]
    haystack = caplog.text + "".join(r.text + str(r.headers) for r in responses)
    for secret in (ADMIN_TOKEN, wrong, *digests):
        assert secret not in haystack


async def test_unconfigured_rejection_warns_without_secrets(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "")
    get_settings.cache_clear()
    caplog.set_level(logging.WARNING)
    async with _build_client(create_app()) as ac:
        resp = await ac.get(PROBE_PATH, headers={"Authorization": "Bearer attacker-guess-123"})
    assert resp.status_code == 401
    assert "not configured" in caplog.text
    assert "attacker-guess-123" not in caplog.text


async def test_response_does_not_reveal_whether_token_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """已配置/未配置两种状态下，对未授权方的 401 响应体完全一致。"""
    bodies: list[dict[str, object]] = []
    for configured in (ADMIN_TOKEN, ""):
        monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", configured)
        get_settings.cache_clear()
        async with _build_client(create_app()) as ac:
            resp = await ac.get(PROBE_PATH, headers={"Authorization": "Bearer nope"})
        assert resp.status_code == 401
        bodies.append(resp.json())
    assert bodies[0] == bodies[1]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        ("", None),
        ("Bearer", None),
        ("Bearer abc", "abc"),
        ("bearer abc", "abc"),
        ("BEARER   abc  ", "abc"),
        ("Basic abc", None),
        ("abc", None),
    ],
)
def test_extract_bearer_token(raw: str | None, expected: str | None) -> None:
    assert extract_bearer_token(raw) == expected
