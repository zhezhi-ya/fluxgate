"""鉴权多级缓存：L1 TTLCache + L2 Redis + Singleflight + Redis 锁 + 墓碑防回填（DEV_SPEC 6.9.1）。

缓存的是**事实**（``KeyFact`` / ``TenantFact``），不是“是否放行”的结论；
``expires_at`` 由调用方每次对当前时间判断。

读路径::

    L1(TTLCache, 进程内)
      -> Singleflight(同进程同键只有一个回源协程)
        -> L2(Redis JSON / __NULL__ 哨兵)
          -> Redis 短租约锁 auth:lock:{id}（未抢到者每 20ms 轮询 L2，至多约 1s，随后直查）
            -> t0 = Redis TIME（**先于**读 MySQL）-> MySQL
              -> auth_cache_fill.lua（墓碑校验）-> L2 / L1

线程模型：``TTLCache`` 不是线程安全的；``AuthCache`` 的全部 L1 访问都发生在**单个事件循环**内
（同步方法、中间没有 ``await``），因此无需加锁。切勿在线程池里调用本模块的同步方法。

一致性：L1 的 TTL（``auth_l1_ttl_seconds``）从写入 L1 时起算，是“吊销最坏 N 秒内全实例
生效”的兜底上界；Pub/Sub 只加速；墓碑保证“读到旧行的回源协程”无法把旧值写回 L2，
且被拒绝的回填也不会进 L1。

降级：Redis 任何异常 -> 计数 ``redis_degraded``、限频告警、短时间内跳过 Redis，
仅 L1 + 直查 MySQL，**不抛给调用方**。
"""

import asyncio
import json
import logging
import math
import random
import time
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, fields
from functools import partial
from typing import Any

from cachetools import TTLCache

from fluxgate.config import Settings
from fluxgate.storage.redis.lua_registry import acquire_lock, get_lua_registry, release_lock

logger = logging.getLogger(__name__)

AUTH_APIKEY_CACHE_KEY_PREFIX = "auth:apikey:"
AUTH_TENANT_CACHE_KEY_PREFIX = "auth:tenant:"
AUTH_LOCK_KEY_PREFIX = "auth:lock:"
AUTH_TOMBSTONE_KEY_PREFIX = "auth:inval:"
AUTH_TENANT_TOMBSTONE_KEY_PREFIX = "auth:inval:tenant:"
CACHE_INVALIDATE_CHANNEL = "channel:cache_invalidate"
NULL_SENTINEL = "__NULL__"

AUTH_CACHE_FILL_SCRIPT = "auth_cache_fill.lua"
AUTH_INVALIDATE_SCRIPT = "auth_invalidate.lua"

LOCK_POLL_INTERVAL_SECONDS = 0.02
LOCK_MAX_WAIT_SECONDS = 1.0
REDIS_RETRY_BACKOFF_SECONDS = 1.0
_DEGRADED_WARN_INTERVAL_SECONDS = 30.0
_MARK_TTL_SECONDS = 60.0


# ---------------------------------------------------------------- 事实模型与序列化


@dataclass(slots=True, frozen=True)
class KeyFact:
    """API Key 事实（不含明文与哈希）；``expires_at`` 为 UTC epoch 秒或 ``None``。"""

    key_id: int
    tenant_id: int
    rpm_limit: int
    tpm_limit: int
    expires_at: float | None
    is_active: bool


@dataclass(slots=True, frozen=True)
class TenantFact:
    """租户事实。"""

    status: str
    concurrency_limit: int


def _strict_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("expected int")
    return value


def encode_key_fact(fact: KeyFact) -> str:
    return json.dumps(
        {
            "key_id": fact.key_id,
            "tenant_id": fact.tenant_id,
            "rpm_limit": fact.rpm_limit,
            "tpm_limit": fact.tpm_limit,
            "expires_at": fact.expires_at,
            "is_active": fact.is_active,
        },
        separators=(",", ":"),
        allow_nan=False,
    )


def decode_key_fact(raw: str) -> KeyFact:
    """解析 L2 JSON；任何结构/类型问题抛 ``ValueError``（调用方按 miss 处理）。"""
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("key fact must be an object")
    expires_at = data["expires_at"]
    if expires_at is not None:
        if (
            isinstance(expires_at, bool)
            or not isinstance(expires_at, (int, float))
            or not math.isfinite(expires_at)
        ):
            raise ValueError("bad expires_at")
        expires_at = float(expires_at)
    is_active = data["is_active"]
    if not isinstance(is_active, bool):
        raise ValueError("bad is_active")
    return KeyFact(
        key_id=_strict_int(data["key_id"]),
        tenant_id=_strict_int(data["tenant_id"]),
        rpm_limit=_strict_int(data["rpm_limit"]),
        tpm_limit=_strict_int(data["tpm_limit"]),
        expires_at=expires_at,
        is_active=is_active,
    )


def encode_tenant_fact(fact: TenantFact) -> str:
    return json.dumps(
        {"status": fact.status, "concurrency_limit": fact.concurrency_limit},
        separators=(",", ":"),
        allow_nan=False,
    )


def decode_tenant_fact(raw: str) -> TenantFact:
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("tenant fact must be an object")
    status = data["status"]
    if not isinstance(status, str):
        raise ValueError("bad status")
    return TenantFact(status=status, concurrency_limit=_strict_int(data["concurrency_limit"]))


def compute_l2_ttl(base_seconds: int, jitter_seconds: int, rng: random.Random | None = None) -> int:
    """L2 TTL = ``base + random(0, jitter)``（含端点），防缓存雪崩。"""
    if jitter_seconds <= 0:
        return base_seconds
    generator = rng if rng is not None else random
    return base_seconds + generator.randint(0, jitter_seconds)


def tombstone_blocks_fill(tombstone_ms: int | None, t0_ms: int) -> bool:
    """墓碑逻辑的纯函数镜像（与 ``auth_cache_fill.lua`` 一致）：墓碑存在且 ts >= t0 即拒绝写入。"""
    return tombstone_ms is not None and tombstone_ms >= t0_ms


# ---------------------------------------------------------------- 失效（管理端调用）


def build_api_key_invalidation_payload(key_hash: str) -> str:
    return json.dumps({"type": "api_key", "key_hash": key_hash}, separators=(",", ":"))


def build_tenant_invalidation_payload(tenant_id: int) -> str:
    return json.dumps({"type": "tenant", "tenant_id": tenant_id}, separators=(",", ":"))


async def invalidate_api_key(redis: Any, key_hash: str, *, tombstone_ttl_seconds: int) -> int:
    """原子地 DEL ``auth:apikey:{h}`` + SET 墓碑 + PUBLISH；返回收到消息的订阅者数。失败抛异常。"""
    result: Any = await get_lua_registry(redis).run(
        AUTH_INVALIDATE_SCRIPT,
        keys=[
            f"{AUTH_APIKEY_CACHE_KEY_PREFIX}{key_hash}",
            f"{AUTH_TOMBSTONE_KEY_PREFIX}{key_hash}",
        ],
        args=[
            CACHE_INVALIDATE_CHANNEL,
            build_api_key_invalidation_payload(key_hash),
            tombstone_ttl_seconds,
        ],
    )
    return int(result)


async def invalidate_tenant(redis: Any, tenant_id: int, *, tombstone_ttl_seconds: int) -> int:
    """原子地 DEL ``auth:tenant:{id}`` + SET 墓碑 + PUBLISH；返回订阅者数。失败抛异常。"""
    result: Any = await get_lua_registry(redis).run(
        AUTH_INVALIDATE_SCRIPT,
        keys=[
            f"{AUTH_TENANT_CACHE_KEY_PREFIX}{tenant_id}",
            f"{AUTH_TENANT_TOMBSTONE_KEY_PREFIX}{tenant_id}",
        ],
        args=[
            CACHE_INVALIDATE_CHANNEL,
            build_tenant_invalidation_payload(tenant_id),
            tombstone_ttl_seconds,
        ],
    )
    return int(result)


# ---------------------------------------------------------------- Singleflight


class Singleflight[T]:
    """进程内按键合并并发回源（须在单事件循环内使用）。

    - 回源在**独立 Task** 里执行并用 ``asyncio.shield`` 等待：某个等待者被取消，
      不会取消回源，也不影响其他等待者。
    - 回源异常原样传给所有等待者。
    - 若回源 Task 本身被取消（如停机/外部取消）而等待者并未被取消，等待者**重新发起**
      一轮回源（最多 ``max_restarts`` 次，之后在自己的上下文里直接执行），既不会永远挂起，
      也不会收到别人的 ``CancelledError``。
    """

    def __init__(self, *, max_restarts: int = 3, on_join: Callable[[], None] | None = None) -> None:
        self._flights: dict[str, asyncio.Task[T]] = {}
        self._max_restarts = max_restarts
        self._on_join = on_join
        self.joined = 0
        self.started = 0

    def inflight(self) -> int:
        return len(self._flights)

    def _on_done(self, key: str, task: asyncio.Task[T]) -> None:
        if self._flights.get(key) is task:
            del self._flights[key]
        if not task.cancelled():
            task.exception()  # 标记已取回：全部等待者都被取消时避免 "never retrieved" 噪声

    async def do(self, key: str, factory: Callable[[], Coroutine[Any, Any, T]]) -> T:
        for _ in range(self._max_restarts + 1):
            task = self._flights.get(key)
            if task is None or task.done():
                task = asyncio.create_task(factory())
                self._flights[key] = task
                self.started += 1
                task.add_done_callback(partial(self._on_done, key))
            else:
                self.joined += 1
                if self._on_join is not None:
                    self._on_join()
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                current = asyncio.current_task()
                caller_cancelled = current is not None and current.cancelling() > 0
                if task.cancelled() and not caller_cancelled:
                    continue  # 共享的回源被取消、自己没被取消：重新发起
                raise
        return await factory()

    async def aclose(self) -> None:
        tasks = list(self._flights.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------- 计数


@dataclass(slots=True)
class AuthCacheStats:
    """进程内计数（供测试断言与未来 ``/metrics``）；``tenant_*`` 为租户事实空间的同名计数。"""

    l1_hit: int = 0
    l1_miss: int = 0
    l2_hit: int = 0
    l2_miss: int = 0
    null_hit: int = 0
    mysql_lookup: int = 0
    tenant_l1_hit: int = 0
    tenant_l1_miss: int = 0
    tenant_l2_hit: int = 0
    tenant_l2_miss: int = 0
    tenant_null_hit: int = 0
    tenant_mysql_lookup: int = 0
    fill_ok: int = 0
    fill_rejected_by_tombstone: int = 0
    lock_acquired: int = 0
    lock_wait_hit: int = 0
    lock_wait_fallback: int = 0
    singleflight_joined: int = 0
    redis_degraded: int = 0
    l2_corrupt: int = 0
    l1_invalidations: int = 0
    l1_cleared: int = 0
    l1_put_skipped_by_invalidation: int = 0

    def bump(self, name: str, amount: int = 1) -> None:
        setattr(self, name, getattr(self, name) + amount)

    def snapshot(self) -> dict[str, int]:
        return {f.name: int(getattr(self, f.name)) for f in fields(self)}


# ---------------------------------------------------------------- AuthCache

_MISS: Any = object()
_DEGRADED: Any = object()


@dataclass(slots=True)
class _Space[T]:
    """一类事实（Key / 租户）的 L1、Singleflight 与 L2 命名。"""

    prefix: str  # 计数前缀：'' 或 'tenant_'
    l1: Any  # TTLCache[str, T | None]（None = 已知不存在）
    marks: Any  # TTLCache[str, int]：本进程最近一次收到失效的序号，防回源协程把旧值写进 L1
    flight: Singleflight[T | None]
    cache_prefix: str
    tombstone_prefix: str
    lock_prefix: str
    encode: Callable[[T], str]
    decode: Callable[[str], T]


type Fetch[T] = Callable[[int | None, int], Coroutine[Any, Any, T | None]]


class AuthCache:
    """鉴权事实多级缓存。``redis`` 为 ``None`` 或不可用时自动降级为“仅 L1 + 直查 MySQL”。"""

    def __init__(
        self,
        settings: Settings,
        redis: Any | None,
        *,
        timer: Callable[[], float] = time.monotonic,
        poll_interval: float = LOCK_POLL_INTERVAL_SECONDS,
        lock_wait_seconds: float = LOCK_MAX_WAIT_SECONDS,
        redis_retry_backoff_seconds: float = REDIS_RETRY_BACKOFF_SECONDS,
        rng: random.Random | None = None,
    ) -> None:
        self._settings = settings
        self._redis = redis
        self._timer = timer
        self._poll_interval = poll_interval
        self._lock_wait_seconds = lock_wait_seconds
        self._backoff = redis_retry_backoff_seconds
        self._rng = rng
        self._redis_down_until = 0.0
        self._degraded = False
        self._probing = False
        self._last_degraded_warning = float("-inf")
        self._inval_seq = 0
        self._clear_seq = 0
        self.stats = AuthCacheStats()

        ttl = float(settings.auth_l1_ttl_seconds)
        size = settings.auth_l1_max_entries
        self._keys: _Space[KeyFact] = _Space(
            prefix="",
            l1=TTLCache(maxsize=size, ttl=ttl, timer=timer),
            marks=TTLCache(maxsize=size, ttl=_MARK_TTL_SECONDS, timer=timer),
            flight=Singleflight(on_join=self._count_join),
            cache_prefix=AUTH_APIKEY_CACHE_KEY_PREFIX,
            tombstone_prefix=AUTH_TOMBSTONE_KEY_PREFIX,
            lock_prefix=AUTH_LOCK_KEY_PREFIX,
            encode=encode_key_fact,
            decode=decode_key_fact,
        )
        self._tenants: _Space[TenantFact] = _Space(
            prefix="tenant_",
            l1=TTLCache(maxsize=size, ttl=ttl, timer=timer),
            marks=TTLCache(maxsize=size, ttl=_MARK_TTL_SECONDS, timer=timer),
            flight=Singleflight(on_join=self._count_join),
            cache_prefix=AUTH_TENANT_CACHE_KEY_PREFIX,
            tombstone_prefix=AUTH_TENANT_TOMBSTONE_KEY_PREFIX,
            lock_prefix=f"{AUTH_LOCK_KEY_PREFIX}tenant:",
            encode=encode_tenant_fact,
            decode=decode_tenant_fact,
        )

    def _count_join(self) -> None:
        self.stats.singleflight_joined += 1

    # -- 属性 ---------------------------------------------------------------

    @property
    def redis(self) -> Any | None:
        return self._redis

    @redis.setter
    def redis(self, client: Any | None) -> None:
        self._redis = client
        self._redis_down_until = 0.0
        self._degraded = False
        self._probing = False

    # -- L1 失效钩子（供 Pub/Sub 监听器与管理端本进程同步失效调用；同步、单循环） ------

    def invalidate_key_l1(self, key_hash: str) -> None:
        self._invalidate(self._keys, key_hash)

    def invalidate_tenant_l1(self, tenant_id: int) -> None:
        self._invalidate(self._tenants, str(tenant_id))

    def _invalidate(self, space: _Space[Any], ident: str) -> None:
        self._inval_seq += 1
        space.marks[ident] = self._inval_seq
        space.l1.pop(ident, None)
        self.stats.l1_invalidations += 1

    def clear_l1(self) -> None:
        """清空全部 L1（Pub/Sub 重连后调用）；同时让所有进行中的回源放弃写 L1。"""
        self._inval_seq += 1
        self._clear_seq = self._inval_seq
        self._keys.l1.clear()
        self._tenants.l1.clear()
        self.stats.l1_cleared += 1

    # -- 对外读取接口 ---------------------------------------------------------------

    async def get_key_fact(
        self,
        key_hash: str,
        loader: Callable[[], Coroutine[Any, Any, tuple[KeyFact | None, TenantFact | None]]],
    ) -> KeyFact | None:
        """取 Key 事实（``None`` = 不存在）。``loader`` 一次 JOIN 同时返回 Key 与租户事实。

        回源时顺带把租户事实（含租户缺失时的 ``None`` 哨兵）按同一个 ``t0`` 写入租户缓存
        （受租户墓碑保护），使冷启动只需一次 MySQL 查询。
        """

        async def fetch(t0: int | None, seq0: int) -> KeyFact | None:
            key_fact, tenant_fact = await loader()
            if key_fact is not None:
                await self._store(self._tenants, str(key_fact.tenant_id), tenant_fact, t0, seq0)
            return key_fact

        return await self._get(self._keys, key_hash, fetch)

    async def get_tenant_fact(
        self,
        tenant_id: int,
        loader: Callable[[], Coroutine[Any, Any, TenantFact | None]],
    ) -> TenantFact | None:
        async def fetch(_t0: int | None, _seq0: int) -> TenantFact | None:
            return await loader()

        return await self._get(self._tenants, str(tenant_id), fetch)

    async def aclose(self) -> None:
        await self._keys.flight.aclose()
        await self._tenants.flight.aclose()

    # -- 核心读路径 ---------------------------------------------------------------

    async def _get[T](self, space: _Space[T], ident: str, fetch: Fetch[T]) -> T | None:
        cached = space.l1.get(ident, _MISS)
        if cached is not _MISS:
            self.stats.bump(f"{space.prefix}l1_hit")
            if cached is None:
                self.stats.bump(f"{space.prefix}null_hit")
            return cached  # type: ignore[no-any-return]
        self.stats.bump(f"{space.prefix}l1_miss")

        return await space.flight.do(ident, partial(self._flight, space, ident, fetch))

    async def _flight[T](self, space: _Space[T], ident: str, fetch: Fetch[T]) -> T | None:
        seq0 = self._inval_seq
        l2 = await self._l2_get(space, ident)
        if l2 is _DEGRADED:
            return await self._load_and_fill(space, ident, fetch, seq0)
        if l2 is not _MISS:
            self._count_l2_hit(space, l2)
            self._l1_put(space, ident, l2, seq0)
            return l2  # type: ignore[no-any-return]
        self.stats.bump(f"{space.prefix}l2_miss")

        redis = self._usable_redis()
        if redis is None:
            return await self._load_and_fill(space, ident, fetch, seq0)

        lock_key = f"{space.lock_prefix}{ident}"
        owner = uuid.uuid4().hex
        ttl_ms = self._settings.auth_fill_lock_ttl_seconds * 1000
        deadline = self._timer() + self._lock_wait_seconds
        acquired = await self._try_lock(redis, lock_key, owner, ttl_ms)
        while acquired is False and self._timer() < deadline:
            await asyncio.sleep(self._poll_interval)
            l2 = await self._l2_get(space, ident)
            if l2 is _DEGRADED:
                return await self._load_and_fill(space, ident, fetch, seq0)
            if l2 is not _MISS:
                self.stats.lock_wait_hit += 1
                self._count_l2_hit(space, l2)
                self._l1_put(space, ident, l2, seq0)
                return l2  # type: ignore[no-any-return]
            acquired = await self._try_lock(redis, lock_key, owner, ttl_ms)

        if acquired is None:  # 加锁时 Redis 故障
            return await self._load_and_fill(space, ident, fetch, seq0)
        if acquired is False:
            # 等满约 1s 仍无结果（持锁者崩溃/慢/回填被墓碑拒绝）：禁止死等，直查 MySQL
            self.stats.lock_wait_fallback += 1
            return await self._load_and_fill(space, ident, fetch, seq0)

        self.stats.lock_acquired += 1
        try:
            # 双检：抢到锁之前可能已有人回填并释放
            l2 = await self._l2_get(space, ident)
            if l2 is not _MISS and l2 is not _DEGRADED:
                self._count_l2_hit(space, l2)
                self._l1_put(space, ident, l2, seq0)
                return l2  # type: ignore[no-any-return]
            return await self._load_and_fill(space, ident, fetch, seq0)
        finally:
            await self._unlock(redis, lock_key, owner)

    async def _load_and_fill[T](
        self, space: _Space[T], ident: str, fetch: Fetch[T], seq0: int
    ) -> T | None:
        """取 t0（Redis TIME，**先于** MySQL 读取）-> 读 MySQL -> 墓碑校验后写 L2/L1。"""
        t0 = await self._redis_time_ms()
        self.stats.bump(f"{space.prefix}mysql_lookup")
        value = await fetch(t0, seq0)
        await self._store(space, ident, value, t0, seq0)
        return value

    async def _store[T](
        self, space: _Space[T], ident: str, value: T | None, t0: int | None, seq0: int
    ) -> None:
        accepted = await self._l2_fill(space, ident, value, t0)
        if accepted is False:
            return  # 被墓碑拒绝：值可能已陈旧，连 L1 也不写（下次请求重新回源读到新状态）
        self._l1_put(space, ident, value, seq0)

    def _count_l2_hit(self, space: _Space[Any], value: object) -> None:
        self.stats.bump(f"{space.prefix}l2_hit")
        if value is None:
            self.stats.bump(f"{space.prefix}null_hit")

    def _l1_put[T](self, space: _Space[T], ident: str, value: T | None, seq0: int) -> None:
        if self._clear_seq > seq0 or space.marks.get(ident, 0) > seq0:
            # 回源期间本进程收到过该键的失效（或 L1 被清空）：结果可能陈旧，放弃写 L1
            self.stats.l1_put_skipped_by_invalidation += 1
            return
        space.l1[ident] = value

    # -- Redis 访问（全部降级安全，带半开单协程探测门闩） -----------------------------

    def _usable_redis(self) -> Any | None:
        if self._redis is None:
            return None
        if self._degraded and (self._probing or self._timer() < self._redis_down_until):
            return None
        return self._redis

    def _begin_redis_op(self) -> tuple[Any | None, bool]:
        """获取可用 Redis 客户端；退避到期恢复时仅放行单协程探测（``is_probe=True``）。"""
        if self._redis is None:
            return None, False
        if not self._degraded:
            return self._redis, False
        if self._probing or self._timer() < self._redis_down_until:
            return None, False
        self._probing = True
        return self._redis, True

    def _end_redis_ok(self, is_probe: bool) -> None:
        if is_probe or self._degraded:
            self._degraded = False
            self._redis_down_until = 0.0
            self._probing = False

    def _mark_degraded(self, operation: str, exc: BaseException) -> None:
        self.stats.redis_degraded += 1
        now = self._timer()
        self._degraded = True
        self._redis_down_until = now + self._backoff
        self._probing = False
        if now - self._last_degraded_warning >= _DEGRADED_WARN_INTERVAL_SECONDS:
            self._last_degraded_warning = now
            logger.warning(
                "auth cache: Redis unavailable, degrading to L1 + MySQL "
                "(operation=%s, error=%s: %s)",
                operation,
                type(exc).__name__,
                exc,
            )

    async def _redis_time_ms(self) -> int | None:
        redis, is_probe = self._begin_redis_op()
        if redis is None:
            return None
        try:
            seconds, microseconds = await redis.time()
        except Exception as exc:
            self._mark_degraded("time", exc)
            return None
        except BaseException:
            if is_probe:
                self._probing = False
            raise
        self._end_redis_ok(is_probe)
        return int(seconds) * 1000 + int(microseconds) // 1000

    async def _l2_get[T](self, space: _Space[T], ident: str) -> Any:
        """返回 ``_MISS`` / ``_DEGRADED`` / ``None``（哨兵）/ 事实对象。"""
        redis, is_probe = self._begin_redis_op()
        if redis is None:
            return _DEGRADED
        try:
            raw = await redis.get(f"{space.cache_prefix}{ident}")
        except Exception as exc:
            self._mark_degraded("get", exc)
            return _DEGRADED
        except BaseException:
            if is_probe:
                self._probing = False
            raise
        self._end_redis_ok(is_probe)
        if raw is None:
            return _MISS
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        if raw == NULL_SENTINEL:
            return None
        try:
            return space.decode(raw)
        except (ValueError, TypeError, KeyError):
            self.stats.l2_corrupt += 1
            logger.warning("auth cache: ignoring malformed L2 value (kind=%s)", space.cache_prefix)
            return _MISS

    async def _l2_fill[T](
        self, space: _Space[T], ident: str, value: T | None, t0: int | None
    ) -> bool | None:
        """经 ``auth_cache_fill.lua`` 写 L2：True=写入，False=被墓碑拒绝，None=未写。"""
        if t0 is None:
            return None
        redis, is_probe = self._begin_redis_op()
        if redis is None:
            return None
        if value is None:
            payload = NULL_SENTINEL
            ttl = self._settings.auth_null_ttl_seconds
        else:
            payload = space.encode(value)
            ttl = compute_l2_ttl(
                self._settings.auth_l2_ttl_seconds, self._settings.auth_l2_jitter_seconds, self._rng
            )
        try:
            result: Any = await get_lua_registry(redis).run(
                AUTH_CACHE_FILL_SCRIPT,
                keys=[f"{space.cache_prefix}{ident}", f"{space.tombstone_prefix}{ident}"],
                args=[payload, ttl, t0],
            )
        except Exception as exc:
            self._mark_degraded("fill", exc)
            return None
        except BaseException:
            if is_probe:
                self._probing = False
            raise
        self._end_redis_ok(is_probe)
        if int(result) == 1:
            self.stats.fill_ok += 1
            return True
        self.stats.fill_rejected_by_tombstone += 1
        return False

    async def _try_lock(self, redis: Any, key: str, owner: str, ttl_ms: int) -> bool | None:
        _, is_probe = self._begin_redis_op()
        if self._degraded and not is_probe:
            return None
        try:
            acquired = await acquire_lock(redis, key, owner, ttl_ms)
        except Exception as exc:
            self._mark_degraded("lock", exc)
            return None
        except BaseException:
            if is_probe:
                self._probing = False
            raise
        self._end_redis_ok(is_probe)
        return acquired

    async def _unlock(self, redis: Any, key: str, owner: str) -> None:
        if self._redis is None or self._degraded:
            return  # Redis 已处于降级态，避免在 finally 中二次阻塞或占用半开探测名额；锁靠 PX 自愈
        try:
            await release_lock(get_lua_registry(redis), key, owner)
        except Exception as exc:  # 释放失败无碍：锁带 TTL 会自行过期
            self._mark_degraded("unlock", exc)


__all__ = [
    "AUTH_APIKEY_CACHE_KEY_PREFIX",
    "AUTH_CACHE_FILL_SCRIPT",
    "AUTH_INVALIDATE_SCRIPT",
    "AUTH_LOCK_KEY_PREFIX",
    "AUTH_TENANT_CACHE_KEY_PREFIX",
    "AUTH_TENANT_TOMBSTONE_KEY_PREFIX",
    "AUTH_TOMBSTONE_KEY_PREFIX",
    "CACHE_INVALIDATE_CHANNEL",
    "NULL_SENTINEL",
    "AuthCache",
    "AuthCacheStats",
    "KeyFact",
    "Singleflight",
    "TenantFact",
    "build_api_key_invalidation_payload",
    "build_tenant_invalidation_payload",
    "compute_l2_ttl",
    "decode_key_fact",
    "decode_tenant_fact",
    "encode_key_fact",
    "encode_tenant_fact",
    "invalidate_api_key",
    "invalidate_tenant",
    "tombstone_blocks_fill",
]
