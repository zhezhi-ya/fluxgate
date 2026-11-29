"""M3 任务 A 集成测试支持：多实例（同进程多份 ``create_app()``）、SQL 计数、管理端造数。"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from dataplane_support import new_fernet_key
from fluxgate.config import Settings, get_settings
from fluxgate.core.auth.auth_cache import AuthCache
from fluxgate.core.auth.invalidation_listener import InvalidationListener
from fluxgate.core.auth.key_authenticator import KeyAuthenticator
from fluxgate.main import create_app

ADMIN_TOKEN = "m3-admin-token-0123456789abcdef"


@dataclass
class Instance:
    """一个完整的网关实例（独立 lifespan：MySQL 池、Redis、AuthCache、监听任务）。"""

    app: FastAPI
    admin: httpx.AsyncClient
    api: httpx.AsyncClient

    @property
    def authenticator(self) -> KeyAuthenticator:
        authenticator: KeyAuthenticator = self.app.state.key_authenticator
        return authenticator

    @property
    def cache(self) -> AuthCache:
        cache: AuthCache = self.app.state.auth_cache
        return cache

    @property
    def listener(self) -> InvalidationListener:
        listener: InvalidationListener = self.app.state.invalidation_listener
        return listener

    @property
    def engine(self) -> AsyncEngine:
        engine: AsyncEngine = self.app.state.mysql_engine
        return engine

    @property
    def redis(self) -> Redis:
        redis: Redis = self.app.state.redis
        return redis

    async def models(self, raw_key: str) -> httpx.Response:
        return await self.api.get("/v1/models", headers=bearer(raw_key))


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@asynccontextmanager
async def run_instances(
    monkeypatch: pytest.MonkeyPatch, *, count: int = 2, l1_ttl: int = 2, **env: str
) -> AsyncIterator[list[Instance]]:
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", ADMIN_TOKEN)
    monkeypatch.setenv("FERNET_KEY", new_fernet_key())
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("AUTH_L1_TTL_SECONDS", str(l1_ttl))
    for name, value in env.items():
        monkeypatch.setenv(name.upper(), value)
    get_settings.cache_clear()
    async with AsyncExitStack() as stack:
        instances: list[Instance] = []
        for _ in range(count):
            app = create_app()
            await stack.enter_async_context(app.router.lifespan_context(app))
            transport = httpx.ASGITransport(app=app)
            api = await stack.enter_async_context(
                httpx.AsyncClient(transport=transport, base_url="http://testserver")
            )
            admin = await stack.enter_async_context(
                httpx.AsyncClient(
                    transport=transport,
                    base_url="http://testserver",
                    headers=bearer(ADMIN_TOKEN),
                )
            )
            instances.append(Instance(app=app, admin=admin, api=api))
        for inst in instances:
            await asyncio.wait_for(inst.listener.connected.wait(), timeout=5)
        try:
            yield instances
        finally:
            get_settings.cache_clear()


@contextmanager
def count_sql(engine: AsyncEngine, needle: str = "api_keys") -> Iterator[list[str]]:
    """记录经该引擎执行、且包含 ``needle`` 的 SQL 语句（SQLAlchemy ``before_cursor_execute``）。"""
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        if needle in statement:
            statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)


@dataclass
class Provisioned:
    tenant_id: int
    key_id: int
    raw: str
    tenant_version: int = 1


async def provision(
    inst: Instance, *, rpm: int = 60, tpm: int = 100_000, concurrency: int | None = None
) -> Provisioned:
    """经管理 API 开户 + 签发 Key。"""
    body: dict[str, Any] = {"name": f"m3-{uuid4().hex[:8]}"}
    if concurrency is not None:
        body["concurrency_limit"] = concurrency
    tenant = await inst.admin.post("/admin/tenants", json=body)
    assert tenant.status_code == 201, tenant.text
    tenant_id = int(tenant.json()["id"])
    key = await inst.admin.post(
        f"/admin/tenants/{tenant_id}/api-keys",
        json={"name": "m3-key", "rpm_limit": rpm, "tpm_limit": tpm},
    )
    assert key.status_code == 201, key.text
    return Provisioned(
        tenant_id=tenant_id,
        key_id=int(key.json()["id"]),
        raw=str(key.json()["key"]),
        tenant_version=int(tenant.json()["version"]),
    )


async def eventually(
    predicate: Callable[[], Awaitable[bool]], *, timeout: float, interval: float = 0.02
) -> float:
    """轮询到 ``predicate`` 为真；返回耗时（秒），超时则 AssertionError。"""
    start = time.monotonic()
    while True:
        if await predicate():
            return time.monotonic() - start
        if time.monotonic() - start > timeout:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(interval)


class LogSink(logging.Handler):
    """收集全部日志（含异常堆栈文本），用来断言不泄露 Key 明文/哈希。"""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.texts: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.texts.append(self.format(record))

    @property
    def joined(self) -> str:
        return "\n".join(self.texts)


@contextmanager
def capture_logs() -> Iterator[LogSink]:
    sink = LogSink()
    sink.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.addHandler(sink)
    try:
        yield sink
    finally:
        root.removeHandler(sink)


def settings_now() -> Settings:
    return get_settings()
