"""请求链路追踪纯 ASGI 中间件：读取或生成 X-Request-ID 并写入上下文与响应头。"""

import re
import uuid

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.logging import request_id_ctx_var

REQUEST_ID_HEADER = "X-Request-ID"
_REQUEST_ID_HEADER_BYTES = b"x-request-id"
_MAX_REQUEST_ID_LEN = 128
# 仅允许“安全字符集”：不含空白（防日志 key=value 字段注入）、引号、反斜杠、分号、尖括号等。
# X-Request-ID 只用于链路追踪；账务 request_id 必须由服务端生成（DEV_SPEC 9 章强约束 1）。
_SAFE_REQUEST_ID_RE = re.compile(rf"[A-Za-z0-9._:/@+=~-]{{1,{_MAX_REQUEST_ID_LEN}}}")


def _sanitize_request_id(raw_value: str | None) -> str:
    """校验客户端传入的 X-Request-ID；缺失、过长或含非安全字符（含空格）时重新生成 UUID。"""
    if raw_value is not None:
        candidate = raw_value.strip()
        if _SAFE_REQUEST_ID_RE.fullmatch(candidate):
            return candidate
    return str(uuid.uuid4())


def _extract_header_request_id(scope: Scope) -> str | None:
    raw_headers = scope.get("headers") or ()
    for header_name, header_value in raw_headers:
        if header_name.lower() == _REQUEST_ID_HEADER_BYTES:
            try:
                return str(header_value.decode("latin-1"))
            except UnicodeDecodeError:
                return None
    return None


class TraceMiddleware:
    """纯 ASGI 链路追踪中间件（兼容 SSE 流式响应与异步 ContextVar 传播）。"""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = _sanitize_request_id(_extract_header_request_id(scope))
        state = scope.setdefault("state", {})
        if isinstance(state, dict):
            state["request_id"] = request_id

        token = request_id_ctx_var.set(request_id)

        async def send_with_request_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                raw_headers = list(message.get("headers", []))
                filtered = [(k, v) for k, v in raw_headers if k.lower() != _REQUEST_ID_HEADER_BYTES]
                filtered.append((_REQUEST_ID_HEADER_BYTES, request_id.encode("latin-1")))
                message = {**message, "headers": filtered}
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            request_id_ctx_var.reset(token)
