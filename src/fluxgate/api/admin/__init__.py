"""控制面管理接口路由聚合器 /admin/*（对应 DEV_SPEC 第 6.6、6.6.1、6.10.4 章）。

聚合规则：
1. 按固定子模块列表 ``("tenants", "api_keys", "channels", "pricing", "analytics")`` 动态探测；
   仅在子模块本身不存在时跳过，绝不吞掉已存在模块内部的真实 ``ImportError``。
2. 管理员鉴权依赖由 ``fluxgate.api.admin.auth.require_admin`` 提供，聚合时统一附加
   ``dependencies=[Depends(require_admin)]``。
3. **Fail-Closed 安全兜底**：若 ``auth`` 模块尚未就绪或未提供可调用的 ``require_admin``，
   所有 ``/admin`` 及 ``/admin/*`` 请求一律直接拒绝并返回 ``401``，严禁无鉴权放行。
"""

import importlib
import importlib.util
from collections.abc import Callable
from types import ModuleType
from typing import Any, NoReturn

from fastapi import APIRouter, Depends

from fluxgate.errors import AuthenticationError

ADMIN_SUBMODULES: tuple[str, ...] = ("tenants", "api_keys", "channels", "pricing", "analytics")
_ALL_HTTP_METHODS: list[str] = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"]


async def _fail_closed_require_admin() -> NoReturn:
    """当 auth 模块缺失或未导出 require_admin 时的 fail-closed 兜底依赖。"""
    raise AuthenticationError(
        "Admin authentication is not configured",
        code="unauthorized",
    )


def _import_optional_submodule(package: str, submodule: str) -> ModuleType | None:
    """导入可选子模块；仅当目标子模块自身不存在时返回 None，内部依赖导入错误原样抛出。"""
    full_name = f"{package}.{submodule}"
    try:
        spec = importlib.util.find_spec(full_name)
    except ModuleNotFoundError as exc:
        if exc.name == full_name:
            return None
        raise

    if spec is None:
        return None

    try:
        return importlib.import_module(full_name)
    except ModuleNotFoundError as exc:
        if exc.name == full_name:
            return None
        raise


def build_admin_router(package: str = __name__) -> APIRouter:
    """构建 /admin 路由聚合器（支持在单测中针对模拟包名重复调用验证 fail-closed 行为）。"""
    admin_router = APIRouter(prefix="/admin", tags=["admin"])

    auth_module = _import_optional_submodule(package, "auth")
    raw_require_admin = getattr(auth_module, "require_admin", None) if auth_module else None
    auth_configured = callable(raw_require_admin)
    auth_dependency: Callable[..., Any] = (
        raw_require_admin if callable(raw_require_admin) else _fail_closed_require_admin
    )
    common_dependencies = [Depends(auth_dependency)]

    if auth_module is not None:
        auth_sub_router = getattr(auth_module, "router", None)
        if isinstance(auth_sub_router, APIRouter):
            admin_router.include_router(auth_sub_router, dependencies=common_dependencies)

    for submodule_name in ADMIN_SUBMODULES:
        module = _import_optional_submodule(package, submodule_name)
        if module is None:
            continue
        sub_router = getattr(module, "router", None)
        if not isinstance(sub_router, APIRouter):
            raise RuntimeError(
                f"Module '{package}.{submodule_name}' must expose an APIRouter named 'router'"
            )
        admin_router.include_router(sub_router, dependencies=common_dependencies)

    if not auth_configured:

        async def _reject_unconfigured_admin(_path: str = "") -> None:
            raise AuthenticationError(
                "Admin authentication is not configured",
                code="unauthorized",
            )

        admin_router.add_api_route(
            "",
            _reject_unconfigured_admin,
            methods=_ALL_HTTP_METHODS,
            dependencies=common_dependencies,
            response_model=None,
            include_in_schema=False,
        )
        admin_router.add_api_route(
            "/{_path:path}",
            _reject_unconfigured_admin,
            methods=_ALL_HTTP_METHODS,
            dependencies=common_dependencies,
            response_model=None,
            include_in_schema=False,
        )

    return admin_router


router: APIRouter = build_admin_router()

__all__ = ["ADMIN_SUBMODULES", "build_admin_router", "router"]
