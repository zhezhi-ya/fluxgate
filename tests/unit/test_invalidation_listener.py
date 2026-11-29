"""M3 任务 A 单元测试：Pub/Sub 失效监听（载荷解析、L1 失效、退避、重连清 L1、停机顺序）。"""

import asyncio
import logging
from typing import Any

import pytest
from fastapi import FastAPI
from redis.asyncio.retry import Retry

from fluxgate import main
from fluxgate.config import Settings
from fluxgate.core.auth.auth_cache import AuthCache, KeyFact, TenantFact
from fluxgate.core.auth.invalidation_listener import (
    Invalidation,
    InvalidationListener,
    parse_invalidation_message,
)

pytestmark = pytest.mark.unit

HASH = "a" * 64
KEY = KeyFact(key_id=1, tenant_id=7, rpm_limit=3, tpm_limit=4, expires_at=None, is_active=True)
TENANT = TenantFact(status="active", concurrency_limit=5)


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (f'{{"type":"api_key","key_hash":"{HASH}"}}', Invalidation("api_key", key_hash=HASH)),
        (
            f'{{"type":"api_key","key_hash":"{HASH}"}}'.encode(),
            Invalidation("api_key", key_hash=HASH),
        ),
        ('{"type":"tenant","tenant_id":42}', Invalidation("tenant", tenant_id=42)),
    ],
)
def test_parse_valid_payloads(data: object, expected: Invalidation) -> None:
    assert parse_invalidation_message(data) == expected


@pytest.mark.parametrize(
    "data",
    [
        None,
        42,
        "",
        "not json",
        "[]",
        '"api_key"',
        "{}",
        '{"type":"other"}',
        '{"type":"api_key"}',
        '{"type":"api_key","key_hash":5}',
        '{"type":"api_key","key_hash":"short"}',
        '{"type":"api_key","key_hash":"' + "Z" * 64 + '"}',
        '{"type":"tenant"}',
        '{"type":"tenant","tenant_id":"7"}',
        '{"type":"tenant","tenant_id":true}',
        '{"type":"tenant","tenant_id":0}',
        '{"type":"tenant","tenant_id":-3}',
        b"\xff\xfe",
    ],
)
def test_parse_rejects_malformed_payloads(data: object) -> None:
    assert parse_invalidation_message(data) is None


class _Conn:
    def __init__(self) -> None:
        self.retry: Any = "default"


class _Pubsub:
    """脚本化的 Pub/Sub 桩：先确认订阅，再按脚本吐出消息/异常。"""

    def __init__(self, script: list[Any], *, on_close: Any = None) -> None:
        self._script = list(script)
        self._on_close = on_close
        self.closed = False
        self.connection = _Conn()

    async def subscribe(self, _channel: str) -> None:
        if self._script and isinstance(self._script[0], BaseException):
            raise self._script.pop(0)

    async def get_message(self, **_kwargs: Any) -> dict[str, Any] | None:
        if not self._script:
            await asyncio.sleep(0.01)
            return None
        item = self._script.pop(0)
        if isinstance(item, BaseException):
            raise item
        if item == "ack":
            return {"type": "subscribe", "data": 1}
        return {"type": "message", "data": item}

    async def ping(self) -> None:
        return None

    async def aclose(self) -> None:
        self.closed = True
        if self._on_close is not None:
            self._on_close()


class _Redis:
    def __init__(self, scripts: list[list[Any]], *, on_pubsub_close: Any = None) -> None:
        self._scripts = scripts
        self._on_pubsub_close = on_pubsub_close
        self.created: list[_Pubsub] = []

    def pubsub(self) -> _Pubsub:
        script = self._scripts.pop(0) if self._scripts else ["ack"]
        ps = _Pubsub(script, on_close=self._on_pubsub_close)
        self.created.append(ps)
        return ps


def _cache() -> AuthCache:
    return AuthCache(Settings(_env_file=None), None)


async def _prime(cache: AuthCache) -> None:
    async def loader() -> tuple[KeyFact | None, TenantFact | None]:
        return KEY, TENANT

    await cache.get_key_fact(HASH, loader)
    assert HASH in cache._keys.l1 and "7" in cache._tenants.l1


async def _until(predicate: Any, timeout: float = 3.0) -> None:
    async def poll() -> None:
        while not predicate():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(poll(), timeout)


async def test_messages_invalidate_l1_entries_and_disable_silent_reconnect() -> None:
    cache = _cache()
    await _prime(cache)
    redis = _Redis(
        [
            [
                "ack",
                f'{{"type":"api_key","key_hash":"{HASH}"}}',
                '{"type":"tenant","tenant_id":7}',
            ]
        ]
    )
    listener = InvalidationListener(redis, cache, initial_backoff=0.01, max_backoff=0.02)
    listener.start()
    try:
        await _until(lambda: listener.messages_applied == 2)
    finally:
        await listener.stop()
    assert HASH not in cache._keys.l1 and "7" not in cache._tenants.l1
    assert cache.stats.l1_invalidations == 2
    assert redis.created[0].closed
    retry = redis.created[0].connection.retry
    assert isinstance(retry, Retry) and retry._supported_errors == ()


async def test_malformed_payloads_are_ignored_with_warning_without_leaking_content(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cache = _cache()
    secret_like = "b" * 64
    redis = _Redis([["ack", "garbage", f'{{"type":"x","key_hash":"{secret_like}"}}', "[1]"]])
    listener = InvalidationListener(redis, cache, initial_backoff=0.01, max_backoff=0.02)
    caplog.set_level(logging.WARNING)
    listener.start()
    try:
        await _until(lambda: listener.connect_count == 1)
        await _prime(cache)  # 订阅成功会清空 L1，所以在连接建立之后再填充
        await _until(lambda: listener.messages_ignored == 3)
    finally:
        await listener.stop()
    assert HASH in cache._keys.l1  # 畸形载荷不得误删任何东西
    assert "malformed or unknown" in caplog.text
    assert secret_like not in caplog.text and "garbage" not in caplog.text


async def test_reconnect_after_disconnect_clears_whole_l1_and_keeps_listening() -> None:
    cache = _cache()
    await _prime(cache)
    redis = _Redis(
        [
            ["ack", ConnectionError("killed")],  # 第 1 次连接：订阅成功后被服务端断开
            [ConnectionError("still down")],  # 第 2 次：订阅失败（Redis 仍不可用）
            ["ack", f'{{"type":"api_key","key_hash":"{HASH}"}}'],  # 第 3 次：恢复
        ]
    )
    listener = InvalidationListener(redis, cache, initial_backoff=0.01, max_backoff=0.02)
    listener.start()
    try:
        await _until(lambda: listener.connect_count == 1)
        assert cache.stats.l1_cleared == 1
        await _prime(cache)  # 断线期间 L1 又被填充（可能陈旧）
        await _until(lambda: listener.connect_count == 2)
        assert cache.stats.l1_cleared == 2  # 重连成功后清空整个 L1
        assert len(cache._keys.l1) == 0 and len(cache._tenants.l1) == 0
        await _until(lambda: listener.messages_applied == 1)  # 重连后仍能处理广播
    finally:
        await listener.stop()
    assert len(redis.created) == 3
    assert all(ps.closed for ps in redis.created)


async def test_exponential_backoff_caps_at_max_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    real_sleep = asyncio.sleep

    async def record_sleep(delay: float) -> None:
        if delay >= 0.1:
            slept.append(round(delay, 2))
            await real_sleep(0)
            return
        await real_sleep(delay)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    cache = _cache()
    scripts: list[list[Any]] = [[ConnectionError("down")] for _ in range(8)] + [["ack"]]
    redis = _Redis(scripts)
    listener = InvalidationListener(redis, cache, initial_backoff=0.1, max_backoff=5.0)
    listener.start()
    try:
        await _until(lambda: listener.connect_count == 1)
    finally:
        await listener.stop()
    assert slept == [0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 5.0, 5.0]


async def test_listener_survives_any_exception_and_stop_cancels_it() -> None:
    cache = _cache()
    redis = _Redis([[RuntimeError("boom")], [OSError("net")], ["ack"]])
    listener = InvalidationListener(redis, cache, initial_backoff=0.005, max_backoff=0.01)
    listener.start()
    await _until(lambda: listener.connect_count == 1)
    assert listener.running
    await listener.stop()
    assert not listener.running
    await listener.stop()  # 幂等


async def test_lifespan_cancels_invalidation_listener_before_closing_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []
    fake_redis = _Redis([["ack"]], on_pubsub_close=lambda: order.append("listener.pubsub.aclose"))

    class FakeUpstreamClient:
        async def aclose(self) -> None:
            order.append("upstream.aclose")

    async def fake_drain(_timeout: float) -> int:
        order.append("drain")
        return 0

    async def fake_close_redis(_client: object) -> None:
        order.append("close_redis")

    async def fake_close_mysql(_engine: object) -> None:
        order.append("close_mysql")

    monkeypatch.setattr(main, "setup_logging", lambda _level: None)
    monkeypatch.setattr(main, "init_mysql", lambda _settings: ("engine", "sessionmaker"))
    monkeypatch.setattr(main, "init_redis", lambda _settings: fake_redis)
    monkeypatch.setattr(main, "create_upstream_client", lambda _settings: FakeUpstreamClient())
    monkeypatch.setattr(main, "drain_background_tasks", fake_drain)
    monkeypatch.setattr(main, "close_redis", fake_close_redis)
    monkeypatch.setattr(main, "close_mysql", fake_close_mysql)

    async with main.lifespan(app := FastAPI()):
        await app.state.invalidation_listener.connected.wait()
        order.append("serving")

    assert order.index("listener.pubsub.aclose") < order.index("close_redis")
    assert not app.state.invalidation_listener.running
