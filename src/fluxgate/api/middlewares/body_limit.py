"""请求体大小限制纯 ASGI 中间件（BUG-1：超大请求体不得被完整读入内存/解析）。

两道防线：

1. 声明了 ``Content-Length`` 且超过上限 -> 不调用下游应用，直接返回 413；
2. 无 ``Content-Length``（分块传输）或声明与实际不符 -> 包装 ``receive``，对 ``http.request`` 分块
   **累计计数**，一旦超限立即抛出 413 ``HTTPException``：FastAPI 在解析请求体时会原样重新抛出
   ``HTTPException``，由统一异常处理器渲染成 OpenAI 兼容错误体；若异常直接逃逸到本中间件
   （响应尚未开始），也在此渲染同样的 413 响应。

错误体为 OpenAI 兼容格式 ``{"error": {"message","type","code","param"}}``。纯 ASGI 实现，不使用
``BaseHTTPMiddleware``，对 M2 的流式响应与取消语义无副作用。阈值来自
``Settings.max_request_body_bytes``（默认 1 MiB）。
"""

from collections.abc import Mapping

from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.errors import build_error_payload

_CONTENT_LENGTH = b"content-length"


class RequestEntityTooLargeError(StarletteHTTPException):
    """请求体超过上限（HTTP 413）。"""

    def __init__(self, max_bytes: int) -> None:
        super().__init__(
            status_code=413,
            detail=f"Request body too large; the maximum allowed size is {max_bytes} bytes",
        )


def _declared_content_length(scope: Scope) -> int | None:
    for name, value in scope.get("headers") or ():
        if name.lower() == _CONTENT_LENGTH:
            try:
                declared = int(value)
            except ValueError:
                return None
            return declared if declared >= 0 else None
    return None


class RequestBodyLimitMiddleware:
    """拒绝超过 ``max_bytes`` 的请求体（既检查 Content-Length，也对流式分块累计计数）。"""

    def __init__(
        self,
        app: ASGIApp,
        max_bytes: int,
        *,
        prefix_limits: Mapping[str, int] | None = None,
    ) -> None:
        """``prefix_limits`` 为 ``{路径前缀: 上限}``：路径等于前缀或以 ``前缀/`` 开头时用该上限。

        例如数据面 ``{"/v1": max_chat_body_bytes}``；其余路径沿用 ``max_bytes``。
        """
        if max_bytes < 1:
            raise ValueError("max_bytes must be >= 1")
        resolved: dict[str, int] = {}
        for prefix, limit in (prefix_limits or {}).items():
            if limit < 1:
                raise ValueError("prefix limit must be >= 1")
            resolved[prefix.rstrip("/")] = limit
        self.app = app
        self.max_bytes = max_bytes
        self.prefix_limits = resolved

    def limit_for_path(self, path: str) -> int:
        """返回该请求路径适用的请求体上限（字节）。"""
        for prefix, limit in self.prefix_limits.items():
            if path == prefix or path.startswith(prefix + "/"):
                return limit
        return self.max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        limit = self.limit_for_path(str(scope.get("path", "")))
        declared = _declared_content_length(scope)
        if declared is not None and declared > limit:
            await self._reject(limit, scope, receive, send)
            return

        received = 0
        response_started = False

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    raise RequestEntityTooLargeError(limit)
            return message

        async def tracked_send(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, tracked_send)
        except RequestEntityTooLargeError:
            if response_started:
                raise
            await self._reject(limit, scope, receive, send)

    @staticmethod
    async def _reject(limit: int, scope: Scope, receive: Receive, send: Send) -> None:
        response = JSONResponse(
            status_code=413,
            content=build_error_payload(
                f"Request body too large; the maximum allowed size is {limit} bytes",
                error_type="invalid_request_error",
                code="request_entity_too_large",
                param=None,
            ),
            # 请求体未读完，不复用该连接
            headers={"Connection": "close"},
        )
        await response(scope, receive, send)


__all__ = ["RequestBodyLimitMiddleware", "RequestEntityTooLargeError"]
