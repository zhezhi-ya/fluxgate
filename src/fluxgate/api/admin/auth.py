"""管理员鉴权（对应 DEV_SPEC 6.6 / 6.6.1 / D3）。

契约：
- 请求头 ``Authorization: Bearer <token>``，scheme 大小写不敏感。
- 对配置的 ``ADMIN_BOOTSTRAP_TOKEN`` 与请求 token 分别取 SHA-256，再用
  ``hmac.compare_digest`` 常量时间比较（避免长度/前缀侧信道）。
- **配置 token 为空/未配置 → 一律 401，绝不放行**。
- 缺失 / 格式错误 / 不匹配统一返回同一条 401（OpenAI 兼容错误格式，带
  ``WWW-Authenticate: Bearer``），不区分失败原因，避免向未授权方泄露配置状态。
- token 及其哈希永不进入日志与错误信息。

另提供 :class:`AdminAPIRoute`：在 FastAPI 解析请求体 **之前** 先完成管理员鉴权，
保证"未鉴权请求无论 body/参数是否合法，一律先得到 401"（普通 ``Depends`` 在
body 为非法 JSON 时会先返回 422）。聚合器仍会为所有子路由统一附加 ``require_admin``。
"""

import hashlib
import hmac
import logging
from collections.abc import Callable, Coroutine
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request, Response
from fastapi.routing import APIRoute
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from fluxgate.config import get_settings
from fluxgate.errors import AuthenticationError

logger = logging.getLogger(__name__)

ADMIN_AUTHENTICATED_STATE_KEY = "admin_authenticated"

_UNAUTHORIZED_MESSAGE = "Invalid or missing admin credentials"
_WWW_AUTHENTICATE = {"WWW-Authenticate": "Bearer"}

# 仅用于在 OpenAPI/Swagger 中声明 Bearer 安全方案（auto_error=False：本身永不抛错，
# 真正的校验由 authenticate_admin_request 完成）。
_openapi_bearer = HTTPBearer(
    auto_error=False,
    scheme_name="AdminBearer",
    description="管理员 Token（环境变量 ADMIN_BOOTSTRAP_TOKEN）",
)


def _unauthorized() -> AuthenticationError:
    return AuthenticationError(
        _UNAUTHORIZED_MESSAGE,
        code="unauthorized",
        headers=_WWW_AUTHENTICATE,
    )


def _sha256_digest(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8")).digest()


def extract_bearer_token(authorization: str | None) -> str | None:
    """从 Authorization 头解析 Bearer token；scheme 大小写不敏感，格式非法返回 None。"""
    if not authorization:
        return None
    parts = authorization.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token or None


def authenticate_admin_request(request: Request) -> None:
    """校验请求的管理员 Token；失败抛出 401 ``AuthenticationError``（fail-closed）。"""
    configured = get_settings().admin_bootstrap_token.get_secret_value().strip()
    if not configured:
        # 只记录事实，不含任何 token / 哈希
        logger.warning("Admin request rejected: ADMIN_BOOTSTRAP_TOKEN is not configured")
        raise _unauthorized()

    token = extract_bearer_token(request.headers.get("authorization"))
    if token is None:
        raise _unauthorized()

    if not hmac.compare_digest(_sha256_digest(configured), _sha256_digest(token)):
        raise _unauthorized()


async def require_admin(
    request: Request,
    _credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_openapi_bearer)] = None,
) -> None:
    """FastAPI 依赖：要求合法的管理员 Bearer Token（由 /admin 聚合器统一附加）。

    ``AdminAPIRoute`` 已在解析请求体前完成鉴权并标记 ``request.state.admin_authenticated``，
    此处见标记直接放行，避免重复计算 SHA-256；无标记（非 ``AdminAPIRoute`` 路由）则照常鉴权。
    标记只存在于服务端的 per-request state，客户端无法通过请求头伪造。

    注意：``app.dependency_overrides[require_admin]`` **无法**绕过 ``AdminAPIRoute`` 的鉴权；
    测试应通过设置 ``ADMIN_BOOTSTRAP_TOKEN`` 并携带 ``Authorization`` 头来通过鉴权。
    """
    if getattr(request.state, ADMIN_AUTHENTICATED_STATE_KEY, False) is True:
        return
    authenticate_admin_request(request)


class AdminAPIRoute(APIRoute):
    """在请求体解析之前先做管理员鉴权的路由类（防止非法 body 绕过 401 得到 422）。"""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original_handler = super().get_route_handler()

        async def admin_route_handler(request: Request) -> Response:
            authenticate_admin_request(request)
            setattr(request.state, ADMIN_AUTHENTICATED_STATE_KEY, True)
            return await original_handler(request)

        return admin_route_handler


# 聚合器会探测并挂载本模块的 router；鉴权模块本身不提供端点。
router = APIRouter()

__all__ = [
    "ADMIN_AUTHENTICATED_STATE_KEY",
    "AdminAPIRoute",
    "authenticate_admin_request",
    "extract_bearer_token",
    "require_admin",
    "router",
]
