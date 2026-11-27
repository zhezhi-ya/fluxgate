"""管理端写操作审计中间件单元测试：字段、范围、不泄密。"""

import json
import logging
import re
import uuid

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from fluxgate.api.middlewares import REQUEST_ID_HEADER, TraceMiddleware, UnhandledErrorMiddleware
from fluxgate.api.middlewares.admin_audit import (
    AdminAuditMiddleware,
    extract_tenant_id,
)
from fluxgate.config import get_settings
from fluxgate.errors import register_exception_handlers
from fluxgate.logging import JsonLogFormatter
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

AUDIT_LOGGER = "fluxgate.api.middlewares.admin_audit"
SECRET_BODY = "BODY-SECRET-VALUE-777"
SECRET_BEARER = "Bearer SUPER-SECRET-TOKEN-999"
SECRET_IDEM = "idem-key-secret-555"
SECRET_QUERY = "q-secret-321"


AUDIT_FIELDS = {"event", "method", "path", "tenant_id", "status_code", "request_id"}


def _audit_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == AUDIT_LOGGER]


def _render(record: logging.LogRecord) -> dict[str, object]:
    """用生产使用的 JsonLogFormatter 渲染并解析最终 JSON（避免只断言 LogRecord 的假阳性）。"""
    rendered = json.loads(JsonLogFormatter().format(record))
    assert isinstance(rendered, dict)
    return rendered


def _make_app() -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(AdminAuditMiddleware)
    app.add_middleware(TraceMiddleware)

    @app.post("/admin/tenants/{tenant_id}/recharges", status_code=201)
    async def recharge(tenant_id: str, request: Request) -> dict[str, str]:
        await request.body()
        return {"echo": SECRET_BODY, "tenant": tenant_id}

    @app.post("/admin/tenants")
    async def create() -> JSONResponse:
        return JSONResponse({"ok": True}, status_code=201)

    @app.patch("/admin/tenants/{tenant_id}")
    async def patch(tenant_id: str) -> dict[str, str]:
        return {"id": tenant_id}

    @app.delete("/admin/api-keys/{key_id}")
    async def delete_key(key_id: int) -> dict[str, int]:
        return {"id": key_id}

    @app.get("/admin/tenants")
    async def list_tenants() -> list[int]:
        return []

    @app.post("/v1/chat/completions")
    async def chat() -> dict[str, str]:
        return {"ok": "yes"}

    @app.post("/administrator/x")
    async def not_admin() -> dict[str, str]:
        return {"ok": "yes"}

    @app.post("/admin/boom")
    async def boom() -> None:
        raise RuntimeError("kaboom")

    return app


@pytest.fixture
async def audit_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()),
        base_url="http://testserver",
    )


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/admin/tenants/12", "12"),
        ("/admin/tenants/12/recharges", "12"),
        ("/admin/tenants/007", "007"),
        ("/admin/tenants", ""),
        ("/admin/tenants/", ""),
        ("/admin/tenants/abc", ""),
        ("/admin/tenants/12abc", ""),
        ("/admin/tenants/-1", ""),
        ("/admin/api-keys/12", ""),
        ("/admin/tenants/" + "9" * 20, ""),
        ("/other/admin/tenants/1", ""),
    ],
)
def test_extract_tenant_id(path: str, expected: str) -> None:
    assert extract_tenant_id(path) == expected


async def test_write_requests_are_audited_with_exact_fields(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with audit_client as ac:
        resp = await ac.post(
            "/admin/tenants/42/recharges?secret=" + SECRET_QUERY,
            json={"amount_micros": 1, "note": SECRET_BODY},
            headers={
                "Authorization": SECRET_BEARER,
                "Idempotency-Key": SECRET_IDEM,
                "X-Request-ID": "req-audit-1",
            },
        )
    assert resp.status_code == 201

    records = _audit_records(caplog)
    assert len(records) == 1
    rec = records[0]
    assert rec.levelno == logging.INFO
    assert rec.__dict__["event"] == "admin_audit"
    assert rec.__dict__["method"] == "POST"
    assert rec.__dict__["path"] == "/admin/tenants/42/recharges"
    assert rec.__dict__["tenant_id"] == "42"
    assert rec.__dict__["status_code"] == 201
    assert rec.__dict__["request_id"] == "req-audit-1"
    assert rec.getMessage() == (
        "event=admin_audit method=POST path=/admin/tenants/42/recharges "
        "tenant_id=42 status_code=201 request_id=req-audit-1"
    )

    # 最终输出的 JSON 里必须有 6 个顶层审计键（不只是 LogRecord 上的 extra 属性）
    rendered = _render(rec)
    assert {k: rendered[k] for k in AUDIT_FIELDS} == {
        "event": "admin_audit",
        "method": "POST",
        "path": "/admin/tenants/42/recharges",
        "tenant_id": "42",
        "status_code": 201,
        "request_id": "req-audit-1",
    }
    assert rendered["level"] == "INFO" and rendered["logger"] == AUDIT_LOGGER


async def test_audit_never_leaks_secrets(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    async with audit_client as ac:
        await ac.post(
            "/admin/tenants/42/recharges?secret=" + SECRET_QUERY,
            json={"amount_micros": 1, "note": SECRET_BODY},
            headers={"Authorization": SECRET_BEARER, "Idempotency-Key": SECRET_IDEM},
        )
    records = _audit_records(caplog)
    assert records
    blob = " ".join(
        r.getMessage() + " " + " ".join(str(v) for v in r.__dict__.values()) for r in records
    )
    for secret in (SECRET_BODY, SECRET_BEARER, "SUPER-SECRET-TOKEN-999", SECRET_IDEM, SECRET_QUERY):
        assert secret not in blob
    # 额外字段白名单
    extra_keys = {
        k
        for k in records[0].__dict__
        if k in {"event", "method", "path", "tenant_id", "status_code", "request_id"}
    }
    assert extra_keys == {"event", "method", "path", "tenant_id", "status_code", "request_id"}


@pytest.mark.parametrize(
    ("method", "path", "expected_status", "expected_tenant"),
    [
        ("POST", "/admin/tenants", 201, ""),
        ("PATCH", "/admin/tenants/7", 200, "7"),
        ("DELETE", "/admin/api-keys/9", 200, ""),
        ("DELETE", "/admin/api-keys/not-int", 422, ""),
        ("POST", "/admin/does-not-exist", 404, ""),
    ],
)
async def test_each_write_method_and_error_status_is_audited(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
    method: str,
    path: str,
    expected_status: int,
    expected_tenant: str,
) -> None:
    caplog.set_level(logging.INFO)
    async with audit_client as ac:
        resp = await ac.request(method, path)
    assert resp.status_code == expected_status
    (rec,) = _audit_records(caplog)
    assert rec.__dict__["method"] == method
    assert rec.__dict__["status_code"] == expected_status
    assert rec.__dict__["tenant_id"] == expected_tenant


async def test_reads_and_non_admin_paths_are_not_audited(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with audit_client as ac:
        assert (await ac.get("/admin/tenants")).status_code == 200
        assert (await ac.post("/v1/chat/completions")).status_code == 200
        assert (await ac.post("/administrator/x")).status_code == 200
        assert (await ac.options("/admin/tenants")).status_code in {200, 405}
    assert _audit_records(caplog) == []


async def test_unhandled_exception_is_audited_as_500(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with audit_client as ac:
        resp = await ac.post("/admin/boom")
    assert resp.status_code == 500
    (rec,) = _audit_records(caplog)
    assert rec.__dict__["status_code"] == 500


async def test_path_control_characters_are_escaped(
    audit_client: httpx.AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with audit_client as ac:
        await ac.post("/admin/x%0A%0Aevent=forged%0Dline")
    (rec,) = _audit_records(caplog)
    message = rec.getMessage()
    assert "\n" not in message and "\r" not in message
    assert "\\n" in message


async def test_auth_failed_write_on_real_app_is_audited_with_401(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "real-admin-token")
    get_settings.cache_clear()
    caplog.set_level(logging.INFO)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()),
        base_url="http://testserver",
    ) as ac:
        r1 = await ac.post(
            "/admin/tenants/5/recharges",
            json={"amount_micros": 100},
            headers={"Authorization": "Bearer wrong-one", "Idempotency-Key": SECRET_IDEM},
        )
        r2 = await ac.patch("/admin/tenants/5", json={"version": 1, "name": "x"})
        r3 = await ac.get("/admin/tenants")  # 读操作不审计
    assert (r1.status_code, r2.status_code, r3.status_code) == (401, 401, 401)

    records = _audit_records(caplog)
    assert [(r.__dict__["method"], r.__dict__["status_code"]) for r in records] == [
        ("POST", 401),
        ("PATCH", 401),
    ]
    assert all(r.__dict__["tenant_id"] == "5" for r in records)
    blob = " ".join(r.getMessage() for r in records)
    assert "wrong-one" not in blob and SECRET_IDEM not in blob and "real-admin-token" not in blob


# ------------------------------------------------------------ 经格式化器渲染的审计日志
def _audit_rendered(caplog: pytest.LogCaptureFixture) -> list[dict[str, object]]:
    """经 JsonLogFormatter 渲染后的最终 JSON（生产环境 stdout 实际看到的内容）。"""
    return [_render(r) for r in _audit_records(caplog)]


def _message_tokens(message: object) -> dict[str, str]:
    assert isinstance(message, str)
    tokens = message.split(" ")
    return dict(token.split("=", 1) for token in tokens)


async def test_rendered_audit_json_has_required_top_level_keys(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.post(
            "/admin/tenants/42/recharges", json={}, headers={REQUEST_ID_HEADER: "req-audit-9"}
        )
    assert resp.status_code == 201
    (rendered,) = _audit_rendered(caplog)
    assert AUDIT_FIELDS <= set(rendered)
    assert rendered["event"] == "admin_audit"
    assert rendered["method"] == "POST"
    assert rendered["path"] == "/admin/tenants/42/recharges"
    assert rendered["tenant_id"] == "42"
    assert rendered["status_code"] == 201
    assert rendered["request_id"] == "req-audit-9"
    assert set(_message_tokens(rendered["message"])) == AUDIT_FIELDS


@pytest.mark.parametrize(
    "forged_id",
    [
        "fake status_code=200 tenant_id=1",
        "fake  event=admin_audit",
        " lead status_code=200",
        "tab\tstatus_code=200",
        "a=b c=d",
    ],
)
async def test_forged_request_id_is_regenerated_and_cannot_inject_fields(
    caplog: pytest.LogCaptureFixture, forged_id: str
) -> None:
    caplog.set_level(logging.INFO)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.post("/admin/tenants", json={}, headers={REQUEST_ID_HEADER: forged_id})
    assert resp.status_code == 201
    (rendered,) = _audit_rendered(caplog)
    request_id = str(rendered["request_id"])
    assert request_id != forged_id and " " not in request_id
    assert str(uuid.UUID(request_id)) == request_id  # 非法值 -> 重新生成 UUID
    assert resp.headers[REQUEST_ID_HEADER] == request_id
    assert rendered["status_code"] == 201 and rendered["tenant_id"] == ""
    tokens = _message_tokens(rendered["message"])
    assert set(tokens) == AUDIT_FIELDS and tokens["status_code"] == "201"


async def test_path_with_spaces_and_forged_fields_is_escaped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.post("/admin/x%20status_code=200%20tenant_id=1%0Aevent=forged")
    assert resp.status_code == 404
    (rendered,) = _audit_rendered(caplog)
    path = str(rendered["path"])
    assert " " not in path and "\n" not in path
    assert rendered["status_code"] == 404 and rendered["tenant_id"] == ""
    tokens = _message_tokens(rendered["message"])
    assert set(tokens) == AUDIT_FIELDS
    assert tokens["status_code"] == "404" and tokens["tenant_id"] == ""
    assert re.fullmatch(r"[0-9a-f-]{36}", tokens["request_id"])


@pytest.mark.parametrize("valid_id", ["req-1", "a.b_c:d/e@f+g=h~i", "X" * 128])
async def test_safe_request_ids_pass_through(
    caplog: pytest.LogCaptureFixture, valid_id: str
) -> None:
    caplog.set_level(logging.INFO)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.post("/admin/tenants", json={}, headers={REQUEST_ID_HEADER: valid_id})
    assert resp.headers[REQUEST_ID_HEADER] == valid_id


@pytest.mark.parametrize("bad_id", ["x" * 129, 'quote"d', "back\\slash", "semi;colon", "a<b>"])
async def test_unsafe_request_ids_are_regenerated(bad_id: str) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.post("/admin/tenants", json={}, headers={REQUEST_ID_HEADER: bad_id})
    assert resp.headers[REQUEST_ID_HEADER] != bad_id
    uuid.UUID(resp.headers[REQUEST_ID_HEADER])
