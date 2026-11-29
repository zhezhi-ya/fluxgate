"""数据面集成测试共享夹具：真实 MySQL/Redis + 真实 uvicorn 网关 + FakeUpstream（真实 socket）。

用法：测试模块 ``from dp_gateway import gateway as gateway`` 等导入夹具（沿用 M1 的导入夹具约定）。
网关与假上游、测试客户端在同一事件循环内运行；日志用挂在 ``stream_proxy`` 记录器上的收集器捕获
（lifespan 里的 ``setup_logging`` 会清空 root handlers，caplog 在此不可用）。
"""

import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import httpx
import pytest
from fastapi import FastAPI

from dataplane_support import FakeUpstream, new_fernet_key, serve_app
from fluxgate.config import Settings, get_settings
from fluxgate.main import create_app

ADMIN_TOKEN = "dp-admin-token-0123456789abcdef"
PROXY_LOGGER = "fluxgate.core.proxy.stream_proxy"


class LogCollector(logging.Handler):
    """收集 ``proxy_result`` 结构化日志记录。"""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if getattr(record, "event", None) == "proxy_result":
            self.records.append(record)


@dataclass
class Gateway:
    settings: Settings
    app: FastAPI
    url: str
    client: httpx.AsyncClient
    upstream: FakeUpstream
    logs: LogCollector = field(default_factory=LogCollector)
    fernet_key: str = ""


@asynccontextmanager
async def run_gateway(
    monkeypatch: pytest.MonkeyPatch,
    *,
    allow_private: bool = True,
    env: Mapping[str, str] | None = None,
    fernet_key: str | None = None,
) -> AsyncIterator[Gateway]:
    fernet = fernet_key or new_fernet_key()
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", ADMIN_TOKEN)
    monkeypatch.setenv("FERNET_KEY", fernet)
    for name, value in (env or {}).items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ALLOW_PRIVATE_UPSTREAM_URLS", "true" if allow_private else "false")
    get_settings.cache_clear()
    settings = get_settings()
    upstream = FakeUpstream()
    await upstream.start()
    app = create_app()
    collector = LogCollector()
    proxy_logger = logging.getLogger(PROXY_LOGGER)
    proxy_logger.addHandler(collector)
    try:
        async with serve_app(app, lifespan="on") as url:
            client = httpx.AsyncClient(
                base_url=url,
                timeout=httpx.Timeout(20.0),
                limits=httpx.Limits(max_connections=400),
            )
            try:
                yield Gateway(settings, app, url, client, upstream, collector, fernet)
            finally:
                await client.aclose()
    finally:
        proxy_logger.removeHandler(collector)
        await upstream.stop()
        get_settings.cache_clear()


@pytest.fixture
async def gateway(monkeypatch: pytest.MonkeyPatch, _schema: None) -> AsyncIterator[Gateway]:
    async with run_gateway(monkeypatch, allow_private=True) as gw:
        yield gw


@pytest.fixture
async def strict_gateway(monkeypatch: pytest.MonkeyPatch, _schema: None) -> AsyncIterator[Gateway]:
    """``allow_private_upstream_urls=false`` 的网关（验证出站 SSRF 守卫）。"""
    async with run_gateway(monkeypatch, allow_private=False) as gw:
        yield gw


def chat_body(model: str = "gpt-x", *, stream: bool = False, **extra: object) -> dict[str, object]:
    return {
        "model": model,
        "messages": [{"role": "user", "content": "hello"}],
        "stream": stream,
        **extra,
    }
