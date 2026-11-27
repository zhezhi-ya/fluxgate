"""请求体大小限制中间件（BUG-1）与 redirect_slashes 关闭（BUG-4）。"""

from collections.abc import AsyncIterator

import httpx
import pytest
from fastapi import FastAPI, Request

from fluxgate.api.middlewares import (
    REQUEST_ID_HEADER,
    RequestBodyLimitMiddleware,
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.config import Settings, get_settings
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

LIMIT = 1024


def _make_app(limit: int = LIMIT) -> tuple[FastAPI, dict[str, int]]:
    seen = {"handler_calls": 0, "bytes": 0}
    app = FastAPI()
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(RequestBodyLimitMiddleware, max_bytes=limit)
    app.add_middleware(TraceMiddleware)

    @app.post("/echo")
    async def echo(request: Request) -> dict[str, int]:
        seen["handler_calls"] += 1
        body = await request.body()
        seen["bytes"] = len(body)
        return {"size": len(body)}

    @app.post("/json")
    async def parse_json(payload: dict[str, str]) -> dict[str, int]:
        seen["handler_calls"] += 1
        return {"keys": len(payload)}

    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    return app, seen


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver", timeout=10
    )


def _assert_openai_413(resp: httpx.Response) -> None:
    assert resp.status_code == 413
    error = resp.json()["error"]
    assert set(error) == {"message", "type", "code", "param"}
    assert error["type"] == "invalid_request_error"
    assert error["code"] == "request_entity_too_large"
    assert REQUEST_ID_HEADER in resp.headers  # 413 同样带链路追踪头


async def test_content_length_over_limit_is_rejected_before_handler_runs() -> None:
    app, seen = _make_app()
    async with _client(app) as ac:
        resp = await ac.post("/echo", content=b"x" * (LIMIT + 1))
    _assert_openai_413(resp)
    assert seen["handler_calls"] == 0


async def test_body_exactly_at_limit_is_accepted() -> None:
    app, seen = _make_app()
    async with _client(app) as ac:
        ok = await ac.post("/echo", content=b"x" * LIMIT)
        over = await ac.post("/echo", content=b"x" * (LIMIT + 1))
    assert ok.status_code == 200 and ok.json() == {"size": LIMIT}
    assert over.status_code == 413
    assert seen["bytes"] == LIMIT


async def _chunks(total: int, chunk: int) -> AsyncIterator[bytes]:
    sent = 0
    while sent < total:
        size = min(chunk, total - sent)
        sent += size
        yield b"y" * size


@pytest.mark.parametrize("path", ["/echo", "/json"])
async def test_chunked_body_without_content_length_is_counted_and_rejected(path: str) -> None:
    app, seen = _make_app()
    async with _client(app) as ac:
        request = ac.build_request("POST", path, content=_chunks(LIMIT * 4, 100))
        assert "content-length" not in request.headers
        resp = await ac.send(request)
    _assert_openai_413(resp)
    assert seen["bytes"] == 0  # 超限前处理函数未拿到完整请求体


async def test_chunked_body_within_limit_is_accepted() -> None:
    app, _ = _make_app()
    async with _client(app) as ac:
        resp = await ac.post("/echo", content=_chunks(LIMIT, 100))
    assert resp.status_code == 200 and resp.json() == {"size": LIMIT}


async def test_requests_without_body_and_non_http_scopes_are_unaffected() -> None:
    app, _ = _make_app()
    async with _client(app) as ac:
        assert (await ac.get("/ping")).status_code == 200

    calls: list[str] = []

    async def inner(scope: dict[str, object], receive: object, send: object) -> None:
        calls.append(str(scope["type"]))

    middleware = RequestBodyLimitMiddleware(inner, max_bytes=1)  # type: ignore[arg-type]

    async def _noop(*_a: object, **_k: object) -> None: ...

    await middleware({"type": "lifespan"}, _noop, _noop)  # type: ignore[arg-type]
    assert calls == ["lifespan"]


def test_middleware_rejects_non_positive_limit() -> None:
    with pytest.raises(ValueError):
        RequestBodyLimitMiddleware(lambda *a: None, max_bytes=0)  # type: ignore[arg-type]


# --------------------------------------------------------------------------- Settings / create_app
def test_max_request_body_bytes_defaults_to_one_mib_and_is_configurable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(str(tmp_path))
    monkeypatch.delenv("MAX_REQUEST_BODY_BYTES", raising=False)
    assert Settings().max_request_body_bytes == 1024 * 1024
    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "2048")
    assert Settings().max_request_body_bytes == 2048
    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "0")
    with pytest.raises(ValueError):
        Settings()


async def test_create_app_enforces_configured_limit_on_admin_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "512")
    get_settings.cache_clear()
    async with _client(create_app()) as ac:
        resp = await ac.post(
            "/admin/tenants",
            content=b'{"name":"x"}' + b" " * 600,
            headers={"Content-Type": "application/json"},
        )
    _assert_openai_413(resp)


# --------------------------------------------------------------------------- BUG-4
async def test_trailing_slash_is_not_redirected() -> None:
    async with _client(create_app()) as ac:
        for path in ("/healthz/", "/admin/tenants/", "/admin/pricings/"):
            resp = await ac.get(path, follow_redirects=False)
            assert resp.status_code != 307, path
            assert resp.status_code in (401, 404, 422), (path, resp.status_code)
        assert (await ac.get("/healthz")).status_code == 200
