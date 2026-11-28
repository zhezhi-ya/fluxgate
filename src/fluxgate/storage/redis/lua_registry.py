"""Redis Lua 脚本统一加载、SHA1 缓存与 EVALSHA 执行器（对应 DEV_SPEC 6.9.3 / 第 9 章强约束 5）。

设计要点：
1. 脚本源码存放在 ``storage/redis/lua/*.lua``，首次访问时读取 UTF-8 文本并计算 SHA1 进程级缓存，
   严禁在请求热路径上重复读取磁盘或每次调用 ``redis.register_script``。
2. ``await registry.run(name, keys=[...], args=[...])`` 直接发送 ``EVALSHA``；若遇 ``NoScriptError``
   （如冷启动尚未预热、Redis 重启或执行过 ``SCRIPT FLUSH``），在按脚本粒度的协程互斥锁保护下自动执行
   一次 ``SCRIPT LOAD``（并发协程共享同一次加载，避免惊群重复加载），随后重试一次 ``EVALSHA``。
   其他异常（如 ``ResponseError``、连接超时等）一律原样向上抛出。
3. ``await registry.preload(names)`` 供 FastAPI ``lifespan`` 或 Worker 启动阶段预热脚本；当 Redis
   暂不可用时仅记录 ``WARNING`` 告警而不抛异常、不阻塞启动（未知脚本名仍立即抛错以便暴露拼写错误）。

返回值与编码约定（对齐 ``storage/redis/client.py`` 的 ``decode_responses=True``）：
- ``run()`` 原样返回 ``redis-py`` ``evalsha`` 的解析结果，不做二次包装：
  - Lua 整数 / 数字（如 ``return 1``）→ ``int``
  - Lua ``nil`` / ``false`` → ``None``
  - Lua ``true`` → ``int``（``1``）
  - Lua 字符串（如 ``return "ok"``）→ ``str``（当客户端 ``decode_responses=True`` 时；若调用方自建
    ``decode_responses=False`` 客户端则为 ``bytes``）
  - Lua 数组表（如 ``return {code, retry_after_ms}``）→ ``list[Any]``，元素递归遵循上述规则
"""

import asyncio
import hashlib
import logging
import threading
import weakref
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from redis.exceptions import NoScriptError

logger = logging.getLogger(__name__)

LUA_DIR: Path = Path(__file__).resolve().parent / "lua"
SAFE_UNLOCK_SCRIPT = "safe_unlock.lua"

type LuaArg = str | bytes | int | float


class LuaScriptNotFoundError(FileNotFoundError):
    """请求加载或执行的 Lua 脚本名非法或在 ``storage/redis/lua/`` 下不存在。"""


class RedisScriptClient(Protocol):
    """``LuaScriptRegistry`` 所需的最小异步 Redis 客户端协议（兼容真实 ``Redis`` 与单测桩）。"""

    def evalsha(self, sha: str, numkeys: int, *keys_and_args: LuaArg) -> Any: ...

    def script_load(self, script: str) -> Any: ...


class RedisLockClient(Protocol):
    """分布式互斥锁加锁所需的最小异步 Redis 客户端协议。"""

    def set(
        self,
        name: str,
        value: str,
        *,
        px: int | None = ...,
        nx: bool = ...,
    ) -> Any: ...


@dataclass(frozen=True, slots=True)
class LuaScriptInfo:
    """进程级缓存的不可变 Lua 脚本元数据。"""

    name: str
    source: str
    sha1: str


_SCRIPT_CACHE_LOCK = threading.Lock()
_SCRIPT_CACHE: dict[str, LuaScriptInfo] = {}

_REGISTRY_CACHE_LOCK = threading.Lock()
_REGISTRY_CACHE: weakref.WeakKeyDictionary[Any, "LuaScriptRegistry"] = weakref.WeakKeyDictionary()
# 兼容极少数不支持 weakref（如使用 __slots__ 且未声明 __weakref__）的单测桩对象，限制容量防泄漏
_FALLBACK_REGISTRY_MAX = 64
_FALLBACK_REGISTRIES: list[tuple[object, "LuaScriptRegistry"]] = []


def normalize_script_name(name: str) -> str:
    """将脚本名归一化为 ``<stem>.lua`` 文件名，并拒绝空串、隐藏文件与路径穿越。"""
    if not isinstance(name, str):
        raise LuaScriptNotFoundError(f"Invalid Lua script name type: {type(name).__name__}")
    cleaned = name.strip()
    if not cleaned or cleaned == ".lua" or cleaned.startswith("."):
        raise LuaScriptNotFoundError(f"Invalid or empty Lua script name: {name!r}")
    if "/" in cleaned or "\\" in cleaned or ".." in cleaned:
        raise LuaScriptNotFoundError(
            f"Invalid Lua script name {name!r}: path separators and '..' are forbidden"
        )
    filename = cleaned if cleaned.endswith(".lua") else f"{cleaned}.lua"
    stem = filename[:-4]
    if not stem or Path(filename).name != filename:
        raise LuaScriptNotFoundError(f"Invalid Lua script name: {name!r}")
    return filename


def get_lua_script_info(name: str) -> LuaScriptInfo:
    """读取并缓存 ``storage/redis/lua/`` 下指定脚本的源码与 SHA1（线程安全）。"""
    canonical = normalize_script_name(name)
    cached = _SCRIPT_CACHE.get(canonical)
    if cached is not None:
        return cached

    with _SCRIPT_CACHE_LOCK:
        cached = _SCRIPT_CACHE.get(canonical)
        if cached is not None:
            return cached

        script_path = (LUA_DIR / canonical).resolve()
        if script_path.parent != LUA_DIR or not script_path.is_file():
            raise LuaScriptNotFoundError(f"Lua script {canonical!r} not found under {LUA_DIR}")

        source = script_path.read_text(encoding="utf-8")
        sha1 = hashlib.sha1(source.encode("utf-8")).hexdigest()
        info = LuaScriptInfo(name=canonical, source=source, sha1=sha1)
        _SCRIPT_CACHE[canonical] = info
        return info


def load_lua_script(name: str) -> str:
    """读取指定 Lua 脚本的 UTF-8 源码（进程级缓存）。"""
    return get_lua_script_info(name).source


def list_available_lua_scripts() -> list[str]:
    """按字典序返回 ``storage/redis/lua/`` 目录下全部 ``.lua`` 脚本文件名。"""
    if not LUA_DIR.is_dir():
        return []
    return sorted(path.name for path in LUA_DIR.glob("*.lua") if path.is_file())


def clear_script_source_cache() -> None:
    """清空进程级脚本源码/SHA1 缓存（仅供测试验证冷加载并发行为使用）。"""
    with _SCRIPT_CACHE_LOCK:
        _SCRIPT_CACHE.clear()


class LuaScriptRegistry:
    """绑定单个异步 Redis 客户端的 Lua 脚本执行器。

    - 支持传入 ``"rate_limit"`` 或 ``"rate_limit.lua"`` 两种脚本名写法（内部统一归一化）。
    - 热路径 ``run()`` 直接走 ``EVALSHA``，无文件读取与重复哈希开销。
    - 遇 ``NoScriptError`` 时通过按脚本与事件循环隔离的 ``asyncio.Lock`` + 代数计数合并并发
      ``SCRIPT LOAD``，随后重试一次 ``EVALSHA``。
    """

    def __init__(self, redis: RedisScriptClient) -> None:
        self._redis = redis
        self._sha_overrides: dict[str, str] = {}
        self._load_epochs: dict[str, int] = {}
        self._locks_guard = threading.Lock()
        self._loop_locks: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, dict[str, asyncio.Lock]
        ] = weakref.WeakKeyDictionary()

    @property
    def redis(self) -> RedisScriptClient:
        """返回绑定的异步 Redis 客户端实例。"""
        return self._redis

    def get_sha(self, name: str) -> str:
        """获取指定脚本当前的 SHA1 摘要（首次访问时从磁盘读取源码并计算缓存）。"""
        info = get_lua_script_info(name)
        return self._sha_overrides.get(info.name, info.sha1)

    def _get_script_lock(self, canonical_name: str) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._locks_guard:
            per_loop = self._loop_locks.get(loop)
            if per_loop is None:
                per_loop = {}
                self._loop_locks[loop] = per_loop
            lock = per_loop.get(canonical_name)
            if lock is None:
                lock = asyncio.Lock()
                per_loop[canonical_name] = lock
            return lock

    async def _ensure_loaded(self, info: LuaScriptInfo, *, observed_epoch: int) -> str:
        """在协程互斥锁保护下执行 ``SCRIPT LOAD``；若同批次已有协程完成加载则直接复用。"""
        lock = self._get_script_lock(info.name)
        async with lock:
            current_epoch = self._load_epochs.get(info.name, 0)
            if current_epoch != observed_epoch:
                return self._sha_overrides.get(info.name, info.sha1)

            loaded_raw: object = await self._redis.script_load(info.source)
            if isinstance(loaded_raw, bytes):
                loaded_sha = loaded_raw.decode("ascii")
            elif isinstance(loaded_raw, str) and loaded_raw:
                loaded_sha = loaded_raw
            else:
                loaded_sha = info.sha1

            self._sha_overrides[info.name] = loaded_sha
            self._load_epochs[info.name] = current_epoch + 1
            return loaded_sha

    async def run(
        self,
        name: str,
        keys: Sequence[str] = (),
        args: Sequence[LuaArg] = (),
    ) -> Any:
        """通过 ``EVALSHA`` 执行指定 Lua 脚本；遇 ``NoScriptError`` 自动 ``SCRIPT LOAD`` 重试一次。

        参数：
            name: 脚本名（如 ``"safe_unlock"`` 或 ``"safe_unlock.lua"``）。
            keys: 传给 Lua ``KEYS`` 的键序列（不得直接传裸 ``str``/``bytes``）。
            args: 传给 Lua ``ARGV`` 的参数序列（元素支持 ``str | bytes | int | float``）。

        返回：
            ``redis-py`` 原始返回值（在 ``client.py`` 默认 ``decode_responses=True`` 下，
            Lua 字符串返回 ``str``，整数返回 ``int``，``nil``/``false`` 返回 ``None``，
            数组表返回 ``list``）。
        """
        if isinstance(keys, (str, bytes)):
            raise TypeError("keys must be a sequence of key strings, not str or bytes")
        if isinstance(args, (str, bytes)):
            raise TypeError("args must be a sequence of arguments, not str or bytes")

        info = get_lua_script_info(name)
        epoch_before = self._load_epochs.get(info.name, 0)
        sha = self._sha_overrides.get(info.name, info.sha1)
        numkeys = len(keys)

        try:
            return await self._redis.evalsha(sha, numkeys, *keys, *args)
        except NoScriptError:
            reloaded_sha = await self._ensure_loaded(info, observed_epoch=epoch_before)
            return await self._redis.evalsha(reloaded_sha, numkeys, *keys, *args)

    async def preload(self, names: Iterable[str] | None = None) -> dict[str, str]:
        """预热一组（或全部）Lua 脚本到 Redis ``SCRIPT LOAD`` 缓存。

        - ``names=None`` 时默认预热 ``storage/redis/lua/`` 下的全部 ``.lua`` 文件。
        - 若 ``names`` 中包含不存在的脚本名，立即抛出 ``LuaScriptNotFoundError``。
        - 若 Redis 连接或 ``SCRIPT LOAD`` 失败，仅记录 ``WARNING`` 日志而不抛出异常，
          保证网关/Worker 启动不被阻塞；后续请求热路径仍会在 Redis 恢复后自动加载。

        返回：成功预热到 Redis 的 ``{规范化脚本文件名: sha1}`` 映射。
        """
        target_names = list_available_lua_scripts() if names is None else list(names)
        infos = [get_lua_script_info(script_name) for script_name in target_names]

        loaded: dict[str, str] = {}
        for info in infos:
            epoch_before = self._load_epochs.get(info.name, 0)
            try:
                sha = await self._ensure_loaded(info, observed_epoch=epoch_before)
            except Exception:
                logger.warning(
                    "Failed to preload Lua script into Redis (non-fatal; will lazy-load on run): "
                    "script=%s",
                    info.name,
                    exc_info=True,
                )
            else:
                loaded[info.name] = sha
        return loaded


def get_lua_registry(redis: RedisScriptClient) -> LuaScriptRegistry:
    """获取与指定 Redis 客户端实例绑定的 ``LuaScriptRegistry``（按客户端实例缓存复用）。"""
    with _REGISTRY_CACHE_LOCK:
        try:
            existing = _REGISTRY_CACHE.get(redis)
            if existing is not None:
                return existing
            registry = LuaScriptRegistry(redis)
            _REGISTRY_CACHE[redis] = registry
            return registry
        except TypeError:
            # 兜底支持无法创建弱引用的轻量单测桩对象（如 slots=True dataclass）
            for obj, reg in _FALLBACK_REGISTRIES:
                if obj is redis:
                    return reg
            registry = LuaScriptRegistry(redis)
            if len(_FALLBACK_REGISTRIES) >= _FALLBACK_REGISTRY_MAX:
                _FALLBACK_REGISTRIES.pop(0)
            _FALLBACK_REGISTRIES.append((redis, registry))
            return registry


async def acquire_lock(redis: RedisLockClient, key: str, owner: str, ttl_ms: int) -> bool:
    """以 ``SET key owner NX PX ttl_ms`` 原子获取短租约分布式互斥锁。

    返回 ``True`` 表示成功抢到锁，``False`` 表示锁已被占用。
    """
    if not key:
        raise ValueError("lock key must not be empty")
    if not owner:
        raise ValueError("lock owner token must not be empty")
    if isinstance(ttl_ms, bool) or ttl_ms <= 0:
        raise ValueError("ttl_ms must be a positive integer")
    acquired: object = await redis.set(key, owner, nx=True, px=ttl_ms)
    return bool(acquired)


async def release_lock(registry: LuaScriptRegistry, key: str, owner: str) -> bool:
    """通过 ``safe_unlock.lua`` 校验 owner 后原子释放锁；仅当自身仍持有该锁时返回 ``True``。"""
    if not key:
        raise ValueError("lock key must not be empty")
    if not owner:
        raise ValueError("lock owner token must not be empty")
    deleted: Any = await registry.run(SAFE_UNLOCK_SCRIPT, keys=[key], args=[owner])
    return int(deleted) == 1


__all__ = [
    "LUA_DIR",
    "SAFE_UNLOCK_SCRIPT",
    "LuaArg",
    "LuaScriptInfo",
    "LuaScriptNotFoundError",
    "LuaScriptRegistry",
    "RedisLockClient",
    "RedisScriptClient",
    "acquire_lock",
    "clear_script_source_cache",
    "get_lua_registry",
    "get_lua_script_info",
    "list_available_lua_scripts",
    "load_lua_script",
    "normalize_script_name",
    "release_lock",
]
