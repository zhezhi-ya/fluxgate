"""鉴权与定价缓存 Pub/Sub 失效监听（DEV_SPEC 6.9.1、6.10.1）：每进程一个订阅任务。

频道 ``channel:cache_invalidate``。

载荷：``{"type":"api_key","key_hash":"<64 hex>"}`` -> 删 L1 对应 Key 事实；
``{"type":"tenant","tenant_id":N}`` -> 删 L1 对应租户事实；
``{"type":"pricing","model_name":"..."}`` -> 删 L1 对应模型定价事实；
其他/畸形载荷安全忽略并告警（**日志不含载荷内容**）。

可靠性（Pub/Sub 是 at-most-once，仅作加速，一致性由 L1 TTL 兜底）：

- 订阅断线/异常 -> 指数退避（0.1s 起，上限 5s）自动重连，捕获一切异常，绝不拖垮进程；
- **每次订阅成功（含重连）并确认订阅后清空整个 L1**（断线期间可能丢消息）；
- 停机时由 ``main.lifespan`` **先取消监听任务再关 Redis**。
"""

import asyncio
import contextlib
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from fluxgate.core.auth.auth_cache import CACHE_INVALIDATE_CHANNEL, AuthCache
from fluxgate.core.model_names import is_valid_model_name

if TYPE_CHECKING:
    from fluxgate.core.billing.pricing import PricingCache

logger = logging.getLogger(__name__)

INITIAL_BACKOFF_SECONDS = 0.1
MAX_BACKOFF_SECONDS = 5.0
SUBSCRIBE_ACK_TIMEOUT_SECONDS = 5.0
_STABLE_CONNECTION_SECONDS = 2.0
_KEY_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(slots=True, frozen=True)
class Invalidation:
    kind: Literal["api_key", "tenant", "pricing"]
    key_hash: str | None = None
    tenant_id: int | None = None
    model_name: str | None = None


def parse_invalidation_message(data: object) -> Invalidation | None:
    """解析广播载荷；非法/畸形返回 ``None``（调用方忽略并告警）。"""
    if isinstance(data, bytes):
        try:
            data = data.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(data, str):
        return None
    try:
        payload = json.loads(data)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    kind = payload.get("type")
    if kind == "api_key":
        key_hash = payload.get("key_hash")
        if isinstance(key_hash, str) and _KEY_HASH_RE.match(key_hash):
            return Invalidation(kind="api_key", key_hash=key_hash)
        return None
    if kind == "tenant":
        tenant_id = payload.get("tenant_id")
        if isinstance(tenant_id, int) and not isinstance(tenant_id, bool) and tenant_id >= 1:
            return Invalidation(kind="tenant", tenant_id=tenant_id)
        return None
    if kind == "pricing":
        model_name = payload.get("model_name")
        if isinstance(model_name, str) and is_valid_model_name(model_name):
            return Invalidation(kind="pricing", model_name=model_name)
        return None
    return None


class InvalidationListener:
    """单进程 Pub/Sub 订阅任务（须在运行事件循环内 ``start()``）。"""

    def __init__(
        self,
        redis: Any,
        cache: AuthCache,
        *,
        pricing_cache: "PricingCache | None" = None,
        channel: str = CACHE_INVALIDATE_CHANNEL,
        initial_backoff: float = INITIAL_BACKOFF_SECONDS,
        max_backoff: float = MAX_BACKOFF_SECONDS,
        poll_timeout: float = 1.0,
        ping_interval: float = 15.0,
        close_client_on_stop: bool = False,
    ) -> None:
        self._redis = redis
        self._close_client_on_stop = close_client_on_stop
        self._cache = cache
        self._pricing_cache = pricing_cache
        self._channel = channel
        self._initial_backoff = initial_backoff
        self._max_backoff = max_backoff
        self._poll_timeout = poll_timeout
        self._ping_interval = ping_interval
        self._task: asyncio.Task[None] | None = None
        self.connect_count = 0  # 成功订阅次数（含首次）
        self.messages_applied = 0
        self.messages_ignored = 0
        self.connected = asyncio.Event()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        if self.running:
            return
        self._task = asyncio.create_task(self._run(), name="auth-cache-invalidation-listener")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self.connected.clear()
        if self._close_client_on_stop:
            self._close_client_on_stop = False
            with contextlib.suppress(Exception):
                await self._redis.aclose(close_connection_pool=True)

    # ------------------------------------------------------------------ 内部

    def handle_message(self, data: object) -> bool:
        """应用一条载荷；返回是否被识别。"""
        parsed = parse_invalidation_message(data)
        if parsed is None:
            self.messages_ignored += 1
            size = len(data) if isinstance(data, (str, bytes)) else -1
            logger.warning(
                "auth cache invalidation: ignoring malformed or unknown message (type=%s, size=%s)",
                type(data).__name__,
                size,
            )
            return False
        if parsed.kind == "api_key" and parsed.key_hash is not None:
            self._cache.invalidate_key_l1(parsed.key_hash)
        elif parsed.kind == "tenant" and parsed.tenant_id is not None:
            self._cache.invalidate_tenant_l1(parsed.tenant_id)
        elif parsed.kind == "pricing" and parsed.model_name is not None:
            if self._pricing_cache is not None:
                self._pricing_cache.invalidate_model_l1(parsed.model_name)
        self.messages_applied += 1
        return True

    async def _run(self) -> None:
        backoff = self._initial_backoff
        while True:
            pubsub: Any = None
            started = 0.0
            try:
                pubsub = self._redis.pubsub()
                await pubsub.subscribe(self._channel)
                self._disable_silent_reconnect(pubsub)
                await self._wait_subscribed(pubsub)
                # 订阅已被服务端确认：此后的失效消息都会收到；清空 L1 覆盖断线期间可能丢失的消息
                self._cache.clear_l1()
                if self._pricing_cache is not None:
                    self._pricing_cache.clear_l1()
                self.connect_count += 1
                self.connected.set()
                started = time.monotonic()
                await self._consume(pubsub)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected.clear()
                logger.warning(
                    "auth cache invalidation listener disconnected; retrying in %.1fs (%s: %s)",
                    backoff,
                    type(exc).__name__,
                    exc,
                )
            finally:
                if pubsub is not None:
                    with contextlib.suppress(Exception):
                        await pubsub.aclose()
            if started and time.monotonic() - started >= _STABLE_CONNECTION_SECONDS:
                backoff = self._initial_backoff
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, self._max_backoff)

    @staticmethod
    def _disable_silent_reconnect(pubsub: Any) -> None:
        """关闭 redis-py 在 Pub/Sub 连接上的内部重试与静默重连。

        ``supported_errors=()`` 确保 ``call_with_retry`` 不会在抛错前先调用
        ``PubSub._reconnect`` 静默重连，所有断线一律直接上抛以触发“重连后清空 L1”。
        """
        connection = getattr(pubsub, "connection", None)
        if connection is not None:
            connection.retry = Retry(NoBackoff(), 0, supported_errors=())

    async def _wait_subscribed(self, pubsub: Any) -> None:
        deadline = time.monotonic() + SUBSCRIBE_ACK_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            message = await pubsub.get_message(ignore_subscribe_messages=False, timeout=1.0)
            if message is None:
                continue
            if message.get("type") == "subscribe":
                return
            if message.get("type") == "message":
                self.handle_message(message.get("data"))
        raise ConnectionError("timed out waiting for subscribe confirmation")

    async def _consume(self, pubsub: Any) -> None:
        last_ping = time.monotonic()
        while True:
            message = await pubsub.get_message(
                ignore_subscribe_messages=True, timeout=self._poll_timeout
            )
            if message is None:
                if time.monotonic() - last_ping >= self._ping_interval:
                    await pubsub.ping()  # 探测半开连接
                    last_ping = time.monotonic()
                continue
            if message.get("type") == "message":
                self.handle_message(message.get("data"))


__all__ = [
    "INITIAL_BACKOFF_SECONDS",
    "MAX_BACKOFF_SECONDS",
    "Invalidation",
    "InvalidationListener",
    "parse_invalidation_message",
]
