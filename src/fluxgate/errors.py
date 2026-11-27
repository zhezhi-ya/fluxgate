"""业务异常体系与 OpenAI 兼容统一错误响应（对应 DEV_SPEC 第 5、6.6.1 章）。"""

import logging
from collections.abc import Mapping
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = logging.getLogger(__name__)

_UNSET: Any = object()

_HTTP_STATUS_ERROR_MAP: dict[int, tuple[str, str]] = {
    400: ("invalid_request_error", "bad_request"),
    401: ("authentication_error", "unauthorized"),
    402: ("insufficient_quota", "insufficient_quota"),
    403: ("permission_error", "forbidden"),
    404: ("not_found_error", "not_found"),
    405: ("invalid_request_error", "method_not_allowed"),
    409: ("conflict_error", "conflict"),
    413: ("invalid_request_error", "request_entity_too_large"),
    422: ("invalid_request_error", "validation_error"),
    429: ("rate_limit_error", "rate_limit_exceeded"),
    502: ("upstream_error", "bad_gateway"),
    503: ("service_unavailable", "service_unavailable"),
    504: ("upstream_timeout_error", "gateway_timeout"),
}

# 5xx 对外只暴露固定的脱敏文案（绝不透传框架/上游 detail）
_SAFE_5XX_MESSAGES: dict[int, str] = {
    502: "Bad gateway",
    503: "Service temporarily unavailable",
    504: "Gateway timeout",
}


class ErrorDetail(BaseModel):
    """OpenAI 兼容错误详情对象。"""

    message: str
    type: str
    code: str | None = None
    param: str | None = None


class ErrorResponse(BaseModel):
    """OpenAI 兼容顶层错误响应结构：{"error": {"message", "type", "code", "param"}}。"""

    error: ErrorDetail


def build_error_payload(
    message: str,
    *,
    error_type: str,
    code: str | None = None,
    param: str | None = None,
) -> dict[str, dict[str, str | None]]:
    """构造标准 OpenAI 兼容错误响应字典。"""
    return {
        "error": {
            "message": message,
            "type": error_type,
            "code": code,
            "param": param,
        }
    }


class AppError(Exception):
    """FluxGate 业务异常基类，所有子类均可直接映射为标准 OpenAI 错误响应。"""

    status_code: int = 500
    default_error_type: str = "internal_error"
    default_code: str | None = "internal_error"

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_type: str | None = None,
        code: str | None = _UNSET,
        param: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code
        self.error_type = error_type if error_type is not None else self.default_error_type
        self.code: str | None = self.default_code if code is _UNSET else code
        self.param = param
        self.headers: dict[str, str] | None = dict(headers) if headers is not None else None

    def to_payload(self) -> dict[str, dict[str, str | None]]:
        """转换为标准 OpenAI 错误 JSON 负载。"""
        return build_error_payload(
            self.message,
            error_type=self.error_type,
            code=self.code,
            param=self.param,
        )


class AuthenticationError(AppError):
    """鉴权失败异常（HTTP 401）。"""

    status_code = 401
    default_error_type = "authentication_error"
    default_code = "unauthorized"


class PermissionDeniedError(AppError):
    """权限不足异常（HTTP 403）。"""

    status_code = 403
    default_error_type = "permission_error"
    default_code = "forbidden"


class NotFoundError(AppError):
    """资源不存在异常（HTTP 404）。"""

    status_code = 404
    default_error_type = "not_found_error"
    default_code = "not_found"


class ConflictError(AppError):
    """资源状态或幂等冲突异常（HTTP 409，可传 code='idempotency_conflict' 等）。"""

    status_code = 409
    default_error_type = "conflict_error"
    default_code = "conflict"


class ValidationFailedError(AppError):
    """请求参数或业务规则校验失败异常（默认 HTTP 422）。"""

    status_code = 422
    default_error_type = "invalid_request_error"
    default_code = "validation_error"


class QuotaExceededError(AppError):
    """租户可用额度不足异常（HTTP 402）。"""

    status_code = 402
    default_error_type = "insufficient_quota"
    default_code = "insufficient_quota"


class RateLimitExceededError(AppError):
    """限流或并发槽超限异常（HTTP 429）。"""

    status_code = 429
    default_error_type = "rate_limit_error"
    default_code = "rate_limit_exceeded"


class ServiceUnavailableError(AppError):
    """底层依赖或上游渠道暂不可用异常（HTTP 503）。"""

    status_code = 503
    default_error_type = "service_unavailable"
    default_code = "service_unavailable"


class BadGatewayError(AppError):
    """上游返回非法协议/5xx 导致无法完成代理的异常（HTTP 502，面向 M2 反向代理）。"""

    status_code = 502
    default_error_type = "upstream_error"
    default_code = "bad_gateway"


class GatewayTimeoutError(AppError):
    """上游在超时时间内未返回（如首包超时）的异常（HTTP 504，面向 M2 反向代理）。"""

    status_code = 504
    default_error_type = "upstream_timeout_error"
    default_code = "gateway_timeout"


def _extract_validation_error_info(exc: RequestValidationError) -> tuple[str, str | None]:
    """从 FastAPI RequestValidationError 提取简洁的错误描述与首个出错参数名。"""
    errors = exc.errors()
    if not errors:
        return "Request validation failed", None

    first = errors[0]
    raw_msg = str(first.get("msg", "Invalid value"))
    raw_loc = first.get("loc", ())
    loc_parts = [
        str(part)
        for part in raw_loc
        if str(part) not in {"body", "query", "path", "header", "cookie"}
    ]
    if not loc_parts and raw_loc:
        loc_parts = [str(part) for part in raw_loc]
    param = ".".join(loc_parts) if loc_parts else None
    message = (
        f"Invalid request parameter '{param}': {raw_msg}"
        if param
        else f"Request validation failed: {raw_msg}"
    )
    return message, param


def register_exception_handlers(app: FastAPI) -> None:
    """在 FastAPI 应用实例上注册统一 OpenAI 兼容异常处理器。"""

    @app.exception_handler(AppError)
    async def _handle_app_error(_request: Request, exc: AppError) -> JSONResponse:
        if exc.status_code >= 500:
            logger.error("Application server error: code=%s", exc.code)
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.to_payload(),
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_validation_error(
        _request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        message, param = _extract_validation_error_info(exc)
        return JSONResponse(
            status_code=422,
            content=build_error_payload(
                message,
                error_type="invalid_request_error",
                code="validation_error",
                param=param,
            ),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(
        _request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        status_code = exc.status_code
        if status_code >= 500:
            error_type, code = _HTTP_STATUS_ERROR_MAP.get(
                status_code,
                ("internal_error", "internal_error"),
            )
            safe_message = _SAFE_5XX_MESSAGES.get(status_code, "Internal server error")
            return JSONResponse(
                status_code=status_code,
                content=build_error_payload(
                    safe_message,
                    error_type=error_type,
                    code=code,
                    param=None,
                ),
                headers=exc.headers,
            )

        error_type, code = _HTTP_STATUS_ERROR_MAP.get(
            status_code,
            ("invalid_request_error", f"http_{status_code}"),
        )
        detail_msg = exc.detail if isinstance(exc.detail, str) and exc.detail else "Request failed"
        return JSONResponse(
            status_code=status_code,
            content=build_error_payload(
                detail_msg,
                error_type=error_type,
                code=code,
                param=None,
            ),
            headers=exc.headers,
        )

    @app.exception_handler(Exception)
    async def _handle_unexpected_exception(request: Request, _exc: Exception) -> JSONResponse:
        logger.exception("Unhandled exception on %s %s", request.method, request.url.path)
        headers: dict[str, str] = {}
        req_id = getattr(request.state, "request_id", None)
        if isinstance(req_id, str) and req_id:
            headers["X-Request-ID"] = req_id
        return JSONResponse(
            status_code=500,
            content=build_error_payload(
                "Internal server error",
                error_type="internal_error",
                code="internal_error",
                param=None,
            ),
            headers=headers or None,
        )
