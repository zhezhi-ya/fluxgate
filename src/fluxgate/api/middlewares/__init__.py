"""请求链路追踪、监控打点与统一异常处理中间件（对应 DEV_SPEC 第 5、6.11.4、8 章）。"""

from fluxgate.api.middlewares.body_limit import (
    RequestBodyLimitMiddleware,
    RequestEntityTooLargeError,
)
from fluxgate.api.middlewares.error_handler import (
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.api.middlewares.metrics import MetricsMiddleware
from fluxgate.api.middlewares.trace import REQUEST_ID_HEADER, TraceMiddleware

__all__ = [
    "MetricsMiddleware",
    "REQUEST_ID_HEADER",
    "RequestBodyLimitMiddleware",
    "RequestEntityTooLargeError",
    "TraceMiddleware",
    "UnhandledErrorMiddleware",
    "register_exception_handlers",
]
