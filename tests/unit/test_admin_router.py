"""/admin 路由聚合器单元测试：验证缺失 auth 模块时 fail-closed 401 与内部 ImportError 透传。"""

import importlib.machinery
import sys
from types import ModuleType

import httpx
import pytest
from fastapi import APIRouter, FastAPI, Header

from fluxgate.api.admin import build_admin_router
from fluxgate.api.middlewares import TraceMiddleware, UnhandledErrorMiddleware
from fluxgate.errors import AuthenticationError, register_exception_handlers

pytestmark = pytest.mark.unit


def _make_fake_module(name: str) -> ModuleType:
    mod = ModuleType(name)
    mod.__spec__ = importlib.machinery.ModuleSpec(name, loader=None)
    return mod


async def test_default_app_admin_routes_fail_closed_401(client: httpx.AsyncClient) -> None:
    """默认应用（auth 模块已就绪、未携带 token）：已注册的 /admin 端点一律 401。

    注：auth.py 就绪后聚合器不再注册兜底通配路由（未注册路径为 404，属正常路由行为）；
    "auth 模块缺失 → 全部 401" 的 fail-closed 路径由下面的 monkeypatch 用例覆盖。
    """
    for method, path in (
        ("GET", "/admin/tenants"),
        ("POST", "/admin/tenants"),
        ("GET", "/admin/tenants/1"),
        ("PATCH", "/admin/tenants/1"),
        ("POST", "/admin/tenants/1/recharges"),
    ):
        resp = await client.request(method, path)
        assert resp.status_code == 401, f"{method} {path} returned {resp.status_code}"
        payload = resp.json()
        assert payload["error"]["type"] == "authentication_error"
        assert payload["error"]["code"] == "unauthorized"


async def test_subrouter_with_missing_auth_module_is_still_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """即便子路由模块（如 tenants）已存在，只要 auth 模块缺失，访问该子路由仍必须 401 拒绝。"""
    pkg_name = "_fake_admin_pkg_no_auth"
    pkg_mod = _make_fake_module(pkg_name)
    pkg_mod.__path__ = []

    tenants_mod = _make_fake_module(f"{pkg_name}.tenants")
    sub_router = APIRouter()
    handler_called = False

    @sub_router.get("/tenants")
    async def list_tenants() -> dict[str, bool]:
        nonlocal handler_called
        handler_called = True
        return {"ok": True}

    tenants_mod.router = sub_router  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, pkg_name, pkg_mod)
    monkeypatch.setitem(sys.modules, f"{pkg_name}.tenants", tenants_mod)

    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(TraceMiddleware)
    app.include_router(build_admin_router(package=pkg_name))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        resp = await ac.get("/admin/tenants")

    assert resp.status_code == 401
    assert handler_called is False


def test_internal_import_error_in_existing_submodule_is_not_swallowed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pytest.TempPathFactory,
) -> None:
    """子模块文件存在但其内部导入缺失第三方依赖时，不得吞掉真实的 ModuleNotFoundError。"""
    base_dir = tmp_path if not hasattr(tmp_path, "mktemp") else tmp_path.mktemp("pkg")
    pkg_name = "_fake_broken_admin_pkg"
    pkg_dir = base_dir / pkg_name  # type: ignore[operator]
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "tenants.py").write_text(
        "import definitely_nonexistent_internal_dependency_xyz\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(base_dir))
    try:
        with pytest.raises(
            ModuleNotFoundError,
            match="definitely_nonexistent_internal_dependency_xyz",
        ):
            build_admin_router(package=pkg_name)
    finally:
        sys.modules.pop(f"{pkg_name}.tenants", None)
        sys.modules.pop(pkg_name, None)


async def test_aggregator_attaches_require_admin_when_auth_module_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """当 auth.require_admin 与子路由均就绪时，聚合器统一附加管理员鉴权依赖。"""
    pkg_name = "_fake_admin_pkg_with_auth"
    pkg_mod = _make_fake_module(pkg_name)
    pkg_mod.__path__ = []

    auth_mod = _make_fake_module(f"{pkg_name}.auth")

    async def require_admin(authorization: str | None = Header(default=None)) -> None:
        if authorization != "Bearer secret-admin":
            raise AuthenticationError("Admin token invalid")

    auth_mod.require_admin = require_admin  # type: ignore[attr-defined]

    tenants_mod = _make_fake_module(f"{pkg_name}.tenants")
    tenants_router = APIRouter()

    @tenants_router.get("/tenants")
    async def get_tenants() -> dict[str, str]:
        return {"status": "authorized"}

    tenants_mod.router = tenants_router  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, pkg_name, pkg_mod)
    monkeypatch.setitem(sys.modules, f"{pkg_name}.auth", auth_mod)
    monkeypatch.setitem(sys.modules, f"{pkg_name}.tenants", tenants_mod)

    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(build_admin_router(package=pkg_name))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        unauth = await ac.get("/admin/tenants")
        assert unauth.status_code == 401

        authed = await ac.get(
            "/admin/tenants",
            headers={"Authorization": "Bearer secret-admin"},
        )
        assert authed.status_code == 200
        assert authed.json() == {"status": "authorized"}
