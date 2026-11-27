"""管理端写操作审计纯 ASGI 中间件（对应 DEV_SPEC 6.6 / 6.6.1）。

仅对 ``/admin`` 前缀下的 POST/PUT/PATCH/DELETE，在响应完成后输出一条结构化日志::

    event=admin_audit method=POST path=/admin/tenants/1/recharges tenant_id=1
    status_code=201 request_id=...   （实际为同一行）

字段严格限定为 method / path / tenant_id / status_code / request_id。**绝不读取或记录**
请求体、响应体、查询串、Authorization 头与 Idempotency-Key 等任何请求头。
鉴权失败（401）的写请求同样记录。

注意：本中间件须注册在 TraceMiddleware 之内（以便读取 request_id）、
UnhandledErrorMiddleware 之外（以便记录兜底 500）。
"""

import logging
import re

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.logging import request_id_ctx_var

logger = logging.getLogger(__name__)

AUDITED_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
ADMIN_PREFIX = "/admin"
_TENANT_PATH_RE = re.compile(r"^/admin/tenants/(\d{1,19})(?:/|$)")
_MAX_LOGGED_PATH_LEN = 256


def _is_admin_path(path: str) -> bool:
    return path == ADMIN_PREFIX or path.startswith(ADMIN_PREFIX + "/")


def extract_tenant_id(path: str) -> str:
    """从 ``/admin/tenants/{id}[/...]`` 解析数字租户 ID；否则返回空字符串。"""
    match = _TENANT_PATH_RE.match(path)
    return match.group(1) if match else ""


def _sanitize_path(path: str) -> str:
    """转义控制/非 ASCII 字符与空格并截断，防止日志注入（``key=value`` 以空格分隔字段）。"""
    escaped = path.encode("unicode_escape").decode("ascii").replace(" ", "\\x20")
    return escaped[:_MAX_LOGGED_PATH_LEN]


def _resolve_request_id(scope: Scope) -> str:
    state = scope.get("state")
    if isinstance(state, dict):
        value = state.get("request_id")
        if isinstance(value, str) and value:
            return value
    return request_id_ctx_var.get() or ""


class AdminAuditMiddleware:
    """管理端写操作审计日志（响应完成后输出，不改变请求/响应）。"""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or scope.get("method", "").upper() not in AUDITED_METHODS
            or not _is_admin_path(scope.get("path", ""))
        ):
            await self.app(scope, receive, send)
            return

        status_code = 0

        async def tracked_send(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, tracked_send)
        except BaseException:
            if status_code == 0:
                status_code = 500
            raise
        finally:
            self._emit(scope, status_code)

    @staticmethod
    def _emit(scope: Scope, status_code: int) -> None:
        path = scope.get("path", "")
        method = str(scope.get("method", "")).upper()
        tenant_id = extract_tenant_id(path)
        request_id = _resolve_request_id(scope)
        safe_path = _sanitize_path(path)
        logger.info(
            "event=admin_audit method=%s path=%s tenant_id=%s status_code=%s request_id=%s",
            method,
            safe_path,
            tenant_id,
            status_code,
            request_id,
            extra={
                "event": "admin_audit",
                "method": method,
                "path": safe_path,
                "tenant_id": tenant_id,
                "status_code": status_code,
                "request_id": request_id,
            },
        )
