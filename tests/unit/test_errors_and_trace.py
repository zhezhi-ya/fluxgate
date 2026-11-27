"""统一错误响应格式、500 脱敏与 X-Request-ID 链路追踪中间件单元测试。"""

import uuid

import httpx
import pytest
from fastapi import FastAPI, Query

from fluxgate.api.middlewares import REQUEST_ID_HEADER, TraceMiddleware, UnhandledErrorMiddleware
from fluxgate.errors import (
    AuthenticationError,
    ConflictError,
    NotFoundError,
    ValidationFailedError,
    register_exception_handlers,
)
from fluxgate.logging import request_id_ctx_var

pytestmark = pytest.mark.unit


def _build_test_app() -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(TraceMiddleware)

    @app.get("/ctx-echo")
    async def ctx_echo() -> dict[str, str | None]:
        return {"ctx_request_id": request_id_ctx_var.get()}

    @app.get("/err/auth")
    async def err_auth() -> None:
        raise AuthenticationError("Invalid bearer token", code="invalid_api_key")

    @app.get("/err/not-found")
    async def err_not_found() -> None:
        raise NotFoundError("Tenant 42 does not exist")

    @app.post("/err/conflict")
    async def err_conflict() -> None:
        raise ConflictError(
            "Idempotency key reused with different payload",
            code="idempotency_conflict",
            param="Idempotency-Key",
        )

    @app.get("/err/domain-validation")
    async def err_domain_validation() -> None:
        raise ValidationFailedError("amount_micros must be positive", param="amount_micros")

    @app.get("/items")
    async def list_items(limit: int = Query(..., gt=0, le=100)) -> dict[str, int]:
        return {"limit": limit}

    @app.get("/err/boom")
    async def err_boom() -> None:
        raise RuntimeError("mysql+asyncmy://root:SUPER_SECRET_PWD@127.0.0.1/db")

    return app


def _assert_openai_error_envelope(
    payload: dict[str, object],
    *,
    expected_type: str,
    expected_code: str | None,
    expected_param: str | None = None,
) -> dict[str, object]:
    assert set(payload.keys()) == {"error"}
    err = payload["error"]
    assert isinstance(err, dict)
    assert set(err.keys()) == {"message", "type", "code", "param"}
    assert isinstance(err["message"], str) and len(err["message"]) > 0
    assert err["type"] == expected_type
    assert err["code"] == expected_code
    assert err["param"] == expected_param
    return err


async def test_trace_middleware_generates_and_propagates_request_id() -> None:
    """未携带 X-Request-ID 时应自动生成合法 UUID，注入 ContextVar 并在响应头回写。"""
    app = _build_test_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        resp = await ac.get("/ctx-echo")

    assert resp.status_code == 200
    header_req_id = resp.headers.get(REQUEST_ID_HEADER)
    assert header_req_id is not None
    parsed = uuid.UUID(header_req_id)
    assert str(parsed) == header_req_id
    assert resp.json() == {"ctx_request_id": header_req_id}
    assert request_id_ctx_var.get() is None


async def test_trace_middleware_passthrough_existing_request_id() -> None:
    """客户端传入合法 X-Request-ID 时应原样透传至 ContextVar 与响应头。"""
    app = _build_test_app()
    custom_id = "req-trace-passthrough-2026"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        resp = await ac.get("/ctx-echo", headers={REQUEST_ID_HEADER: custom_id})

    assert resp.status_code == 200
    assert resp.headers.get(REQUEST_ID_HEADER) == custom_id
    assert resp.json() == {"ctx_request_id": custom_id}
    assert request_id_ctx_var.get() is None


async def test_unified_error_responses_401_404_409_422_500() -> None:
    """验证 401、404（业务与未命中路由）、409、422、500 均符合 OpenAI 错误结构且 500 严格脱敏。"""
    app = _build_test_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        # 401 AuthenticationError
        r401 = await ac.get("/err/auth", headers={REQUEST_ID_HEADER: "req-401"})
        assert r401.status_code == 401
        assert r401.headers.get(REQUEST_ID_HEADER) == "req-401"
        _assert_openai_error_envelope(
            r401.json(),
            expected_type="authentication_error",
            expected_code="invalid_api_key",
        )

        # 404 NotFoundError & 404 Route missing
        r404_biz = await ac.get("/err/not-found")
        assert r404_biz.status_code == 404
        _assert_openai_error_envelope(
            r404_biz.json(),
            expected_type="not_found_error",
            expected_code="not_found",
        )

        r404_route = await ac.get("/non-existent-endpoint")
        assert r404_route.status_code == 404
        _assert_openai_error_envelope(
            r404_route.json(),
            expected_type="not_found_error",
            expected_code="not_found",
        )

        # 409 ConflictError with custom code & param
        r409 = await ac.post("/err/conflict")
        assert r409.status_code == 409
        _assert_openai_error_envelope(
            r409.json(),
            expected_type="conflict_error",
            expected_code="idempotency_conflict",
            expected_param="Idempotency-Key",
        )

        # 422 FastAPI RequestValidationError & ValidationFailedError
        r422_fastapi = await ac.get("/items?limit=0")
        assert r422_fastapi.status_code == 422
        _assert_openai_error_envelope(
            r422_fastapi.json(),
            expected_type="invalid_request_error",
            expected_code="validation_error",
            expected_param="limit",
        )

        r422_domain = await ac.get("/err/domain-validation")
        assert r422_domain.status_code == 422
        _assert_openai_error_envelope(
            r422_domain.json(),
            expected_type="invalid_request_error",
            expected_code="validation_error",
            expected_param="amount_micros",
        )

        # 500 Unhandled Exception: 严禁泄漏堆栈或敏感连接串
        r500 = await ac.get("/err/boom", headers={REQUEST_ID_HEADER: "req-500"})
        assert r500.status_code == 500
        assert r500.headers.get(REQUEST_ID_HEADER) == "req-500"
        err500 = _assert_openai_error_envelope(
            r500.json(),
            expected_type="internal_error",
            expected_code="internal_error",
        )
        assert err500["message"] == "Internal server error"
        assert "SUPER_SECRET_PWD" not in r500.text
        assert "Traceback" not in r500.text
        assert "RuntimeError" not in r500.text


async def test_readyz_returns_503_when_dependencies_uninitialized(
    client: httpx.AsyncClient,
) -> None:
    """未启动外部存储连接池时，GET /readyz 应返回 503，而 /healthz 仍返回 200。"""
    health_resp = await client.get("/healthz")
    assert health_resp.status_code == 200

    ready_resp = await client.get("/readyz")
    assert ready_resp.status_code == 503
    body = ready_resp.json()
    assert body["status"] == "unavailable"
    assert body["checks"] == {"mysql": "unavailable", "redis": "unavailable"}
    assert body["error"]["code"] == "dependency_unavailable"
