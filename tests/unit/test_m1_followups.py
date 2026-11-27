"""M1 评审建议级收尾：鉴权标记、502/504 异常、ops 路由、schemas 位置、alembic 日志、BIGINT 类型。"""

import importlib.util
import io
import logging
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from alembic import command
from alembic.config import Config
from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.routing import APIRoute
from starlette.exceptions import HTTPException as StarletteHTTPException

from fluxgate.api import deps
from fluxgate.api.admin import auth as auth_module
from fluxgate.api.admin.auth import AdminAPIRoute, require_admin
from fluxgate.config import get_settings
from fluxgate.errors import (
    AppError,
    BadGatewayError,
    GatewayTimeoutError,
    register_exception_handlers,
)
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]
TOKEN = "followups-admin-token"


# --------------------------------------------------------------------------- 建议-4 鉴权标记
def _auth_app(*, with_admin_route: bool) -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)
    router = (
        APIRouter(route_class=AdminAPIRoute, dependencies=[Depends(require_admin)])
        if with_admin_route
        else APIRouter(dependencies=[Depends(require_admin)])
    )

    @router.get("/ping")
    async def ping(request: Request) -> dict[str, bool]:
        return {"marked": getattr(request.state, "admin_authenticated", False) is True}

    app.include_router(router, prefix="/admin")
    return app


@pytest.fixture
def auth_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", TOKEN)
    get_settings.cache_clear()
    calls: list[str] = []
    real = auth_module.authenticate_admin_request

    def counting(request: Request) -> None:
        calls.append(request.url.path)
        real(request)

    monkeypatch.setattr(auth_module, "authenticate_admin_request", counting)
    return calls


async def test_admin_route_authenticates_once_and_marks_request(auth_calls: list[str]) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_auth_app(with_admin_route=True)),
        base_url="http://testserver",
    ) as ac:
        ok = await ac.get("/admin/ping", headers={"Authorization": f"Bearer {TOKEN}"})
        assert ok.status_code == 200 and ok.json() == {"marked": True}
        assert len(auth_calls) == 1  # AdminAPIRoute 鉴权后，require_admin 见标记直接放行

        auth_calls.clear()
        denied = await ac.get("/admin/ping", headers={"Authorization": "Bearer wrong"})
        assert denied.status_code == 401
        assert len(auth_calls) == 1


async def test_require_admin_without_admin_route_still_authenticates_and_marker_not_forgeable(
    auth_calls: list[str],
) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_auth_app(with_admin_route=False)),
        base_url="http://testserver",
    ) as ac:
        forged = await ac.get("/admin/ping", headers={"X-Admin-Authenticated": "true"})
        assert forged.status_code == 401
        ok = await ac.get("/admin/ping", headers={"Authorization": f"Bearer {TOKEN}"})
        assert ok.status_code == 200 and ok.json() == {"marked": False}
        assert len(auth_calls) == 2


async def test_dependency_override_cannot_bypass_admin_api_route(auth_calls: list[str]) -> None:
    app = _auth_app(with_admin_route=True)
    app.dependency_overrides[require_admin] = lambda: None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as ac:
        assert (await ac.get("/admin/ping")).status_code == 401  # 测试应使用真实 Token Header


# --------------------------------------------------------------------------- 建议-5 502/504
def _errors_app() -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/bad-gateway")
    async def bad_gateway() -> None:
        raise BadGatewayError("Upstream returned an invalid response")

    @app.get("/gateway-timeout")
    async def gateway_timeout() -> None:
        raise GatewayTimeoutError("Upstream did not respond before the first byte deadline")

    @app.get("/http-502")
    async def http_502() -> None:
        raise StarletteHTTPException(502, detail="secret upstream detail")

    @app.get("/http-504")
    async def http_504() -> None:
        raise StarletteHTTPException(504, detail="secret upstream detail")

    return app


@pytest.mark.parametrize(
    ("path", "status", "error_type", "code"),
    [
        ("/bad-gateway", 502, "upstream_error", "bad_gateway"),
        ("/gateway-timeout", 504, "upstream_timeout_error", "gateway_timeout"),
    ],
)
async def test_gateway_errors_use_openai_compatible_payload(
    path: str, status: int, error_type: str, code: str
) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_errors_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.get(path)
    assert resp.status_code == status
    error = resp.json()["error"]
    assert set(error) == {"message", "type", "code", "param"}
    assert (error["type"], error["code"], error["param"]) == (error_type, code, None)
    assert error["message"]


@pytest.mark.parametrize(("path", "status"), [("/http-502", 502), ("/http-504", 504)])
async def test_bare_http_502_504_are_sanitized_with_matching_types(path: str, status: int) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_errors_app()), base_url="http://testserver"
    ) as ac:
        resp = await ac.get(path)
    assert resp.status_code == status
    assert "secret upstream detail" not in resp.text
    assert resp.json()["error"]["type"] != "internal_error"


def test_gateway_error_classes_are_app_errors_with_expected_defaults() -> None:
    bad, timeout = BadGatewayError("x"), GatewayTimeoutError("y")
    assert isinstance(bad, AppError) and isinstance(timeout, AppError)
    assert (bad.status_code, bad.error_type, bad.code) == (502, "upstream_error", "bad_gateway")
    assert (timeout.status_code, timeout.error_type, timeout.code) == (
        504,
        "upstream_timeout_error",
        "gateway_timeout",
    )
    assert bad.to_payload()["error"]["message"] == "x"


# --------------------------------------------------------------------------- 建议-1 模块位置
def test_ops_probes_live_in_api_ops_router() -> None:
    from fluxgate.api.ops import router as ops_router

    paths = {route.path for route in ops_router.routes if isinstance(route, APIRoute)}
    assert paths == {"/healthz", "/readyz"}
    # 新版 FastAPI 对 include_router 做惰性挂载，用 OpenAPI 文档断言应用层可见路径
    assert {"/healthz", "/readyz"} <= set(create_app().openapi()["paths"])


def test_tenant_schemas_moved_into_schemas_package() -> None:
    from fluxgate.api.admin.schemas.tenants import RechargeRequest, TenantCreate

    assert TenantCreate.model_validate({"name": "t"}).name == "t"
    assert RechargeRequest.model_validate({"amount_micros": 1}).amount_micros == 1
    assert importlib.util.find_spec("fluxgate.api.admin.tenant_schemas") is None


def test_shared_bigint_types_exported_from_deps() -> None:
    assert deps.MAX_BIGINT == 2**63 - 1
    assert deps.PositiveBigIntPath is not None and deps.CursorQuery is not None


# --------------------------------------------------------------------------- 建议-3 alembic 日志
@pytest.fixture
def restore_root_logging() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


def test_alembic_env_does_not_disable_existing_loggers(restore_root_logging: None) -> None:
    probe = logging.getLogger("fluxgate.followups.probe")
    assert not probe.disabled
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))
    cfg.output_buffer = io.StringIO()
    command.upgrade(cfg, "base:head", sql=True)  # 离线模式：只生成 SQL，不连接数据库
    assert "CREATE TABLE tenants" in cfg.output_buffer.getvalue()
    assert probe.disabled is False
