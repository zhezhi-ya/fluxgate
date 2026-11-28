"""一般-1：lifespan 停机顺序——先排空在途收尾任务，再关闭 upstream client / redis / mysql。"""

import pytest
from fastapi import FastAPI

from fluxgate import main
from fluxgate.core.auth.key_authenticator import KeyAuthenticator

pytestmark = pytest.mark.unit


async def test_lifespan_drains_background_tasks_before_closing_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []

    class FakeUpstreamClient:
        async def aclose(self) -> None:
            order.append("upstream_client.aclose")

    async def fake_drain(timeout: float) -> int:
        order.append(f"drain({timeout > 0})")
        return 0

    async def fake_close_redis(_client: object) -> None:
        order.append("close_redis")

    async def fake_close_mysql(_engine: object) -> None:
        order.append("close_mysql")

    monkeypatch.setattr(main, "setup_logging", lambda _level: None)
    monkeypatch.setattr(main, "init_mysql", lambda _settings: ("engine", "sessionmaker"))
    monkeypatch.setattr(main, "init_redis", lambda _settings: "redis")
    monkeypatch.setattr(main, "create_upstream_client", lambda _settings: FakeUpstreamClient())
    monkeypatch.setattr(main, "drain_background_tasks", fake_drain)
    monkeypatch.setattr(main, "close_redis", fake_close_redis)
    monkeypatch.setattr(main, "close_mysql", fake_close_mysql)

    async with main.lifespan(app := FastAPI()):
        order.append("serving")
        # 进程级单例鉴权器由 lifespan 创建并挂在 app.state
        assert isinstance(app.state.key_authenticator, KeyAuthenticator)

    assert order == [
        "serving",
        "drain(True)",  # 最先排空
        "upstream_client.aclose",
        "close_redis",
        "close_mysql",
    ]


async def test_lifespan_still_closes_everything_when_startup_body_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []

    class FakeUpstreamClient:
        async def aclose(self) -> None:
            order.append("upstream_client.aclose")

    async def fake_drain(_timeout: float) -> int:
        order.append("drain")
        return 0

    async def noop_close(_resource: object) -> None:
        order.append("close")

    monkeypatch.setattr(main, "setup_logging", lambda _level: None)
    monkeypatch.setattr(main, "init_mysql", lambda _settings: ("engine", "sessionmaker"))
    monkeypatch.setattr(main, "init_redis", lambda _settings: "redis")
    monkeypatch.setattr(main, "create_upstream_client", lambda _settings: FakeUpstreamClient())
    monkeypatch.setattr(main, "drain_background_tasks", fake_drain)
    monkeypatch.setattr(main, "close_redis", noop_close)
    monkeypatch.setattr(main, "close_mysql", noop_close)

    with pytest.raises(RuntimeError, match="boom"):
        async with main.lifespan(FastAPI()):
            raise RuntimeError("boom")
    assert order == ["drain", "upstream_client.aclose", "close", "close"]
