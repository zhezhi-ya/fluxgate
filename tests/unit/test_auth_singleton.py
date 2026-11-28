"""一般-7：get_auth_context 复用进程级 KeyAuthenticator 单例；AuthContext 含 concurrency_limit。"""

from typing import Any

import pytest
from fastapi import FastAPI
from starlette.requests import Request

from fluxgate.api.deps import get_auth_context, get_key_authenticator
from fluxgate.core.auth.key_authenticator import AuthContext, KeyAuthenticator

pytestmark = pytest.mark.unit

CONTEXT = AuthContext(
    tenant_id=1, api_key_id=2, rpm_limit=3, tpm_limit=4, concurrency_limit=5
)  # concurrency_limit 为必填字段


def _request(app: FastAPI, authorization: str | None = "Bearer fg-abc") -> Request:
    headers = [(b"authorization", authorization.encode())] if authorization else []
    return Request({"type": "http", "app": app, "headers": headers, "state": {}})


async def test_get_auth_context_uses_the_authenticator_on_app_state() -> None:
    app = FastAPI()
    seen: list[str] = []

    class Recorder(KeyAuthenticator):
        def __init__(self) -> None:  # 不需要会话工厂
            pass

        async def authenticate(self, raw_key: str) -> AuthContext:
            seen.append(raw_key)
            return CONTEXT

    app.state.key_authenticator = recorder = Recorder()
    request = _request(app)
    assert get_key_authenticator(request, session_factory=object()) is recorder  # type: ignore[arg-type]
    for _ in range(3):
        assert await get_auth_context(request, recorder) is CONTEXT
    assert seen == ["fg-abc"] * 3


def test_authenticator_is_created_once_per_app_when_lifespan_did_not_run() -> None:
    app = FastAPI()
    request = _request(app)
    factory: Any = object()
    first = get_key_authenticator(request, session_factory=factory)
    assert isinstance(first, KeyAuthenticator)
    assert get_key_authenticator(request, session_factory=factory) is first
    assert app.state.key_authenticator is first
    assert get_key_authenticator(_request(FastAPI()), session_factory=factory) is not first


async def test_missing_bearer_is_rejected_before_touching_the_authenticator() -> None:
    from fluxgate.errors import AuthenticationError

    app = FastAPI()
    called = False

    class Boom(KeyAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, raw_key: str) -> AuthContext:
            nonlocal called
            called = True
            return CONTEXT

    with pytest.raises(AuthenticationError):
        await get_auth_context(_request(app, authorization=None), Boom())
    assert not called
