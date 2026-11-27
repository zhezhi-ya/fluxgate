"""统一未捕获异常兜底 ASGI 中间件与异常处理器注册入口（严禁 500 泄漏堆栈或敏感信息）。"""

import logging

from fastapi.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.errors import build_error_payload, register_exception_handlers

logger = logging.getLogger(__name__)

__all__ = ["UnhandledErrorMiddleware", "register_exception_handlers"]


class UnhandledErrorMiddleware:
    """捕获首包发送前的未预期异常，记录结构化错误日志并返回脱敏 500 JSON 响应。"""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        response_started = False

        async def tracked_send(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive, tracked_send)
        except Exception:
            method = scope.get("method", "UNKNOWN")
            path = scope.get("path", "")
            logger.exception("Unhandled server exception during %s %s", method, path)
            if response_started:
                raise

            response = JSONResponse(
                status_code=500,
                content=build_error_payload(
                    "Internal server error",
                    error_type="internal_error",
                    code="internal_error",
                    param=None,
                ),
            )
            await response(scope, receive, send)
