"""请求链路追踪纯 ASGI 中间件：读取或生成 X-Request-ID 并写入上下文与响应头。"""

import uuid

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.logging import request_id_ctx_var

REQUEST_ID_HEADER = "X-Request-ID"
_REQUEST_ID_HEADER_BYTES = b"x-request-id"
_MAX_REQUEST_ID_LEN = 128


def _sanitize_request_id(raw_value: str | None) -> str:
    """校验客户端传入的 X-Request-ID；缺失、空白、过长或含控制字符时生成新 UUID。"""
    if raw_value is not None:
        candidate = raw_value.strip()
        if 1 <= len(candidate) <= _MAX_REQUEST_ID_LEN and all(
            0x21 <= ord(ch) <= 0x7E or ch == " " for ch in candidate
        ):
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
