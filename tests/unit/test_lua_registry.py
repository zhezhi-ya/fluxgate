"""LuaScriptRegistry 与分布式锁辅助函数单元测试（最小假 Redis 桩，不触碰外部 Redis）。"""

import asyncio
import hashlib
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import pytest
from redis.exceptions import NoScriptError, ResponseError

from fluxgate.storage.redis import locks as locks_module
from fluxgate.storage.redis.balance_sync import incr_balance_if_exists, quota_balance_key
from fluxgate.storage.redis.locks import SAFE_UNLOCK_SCRIPT
from fluxgate.storage.redis.lua_registry import (
    LUA_DIR,
    LuaArg,
    LuaScriptNotFoundError,
    LuaScriptRegistry,
    acquire_lock,
    clear_script_source_cache,
    get_lua_registry,
    get_lua_script_info,
    list_available_lua_scripts,
    release_lock,
)

pytestmark = pytest.mark.unit


class MinimalFakeRedis:
    """最小异步 Redis 桩：实现 ``evalsha``、``script_load`` 与 ``set``，模拟真实脚本缓存语义。"""

    def __init__(self) -> None:
        self.scripts: dict[str, str] = {}
        self.kv: dict[str, str] = {}
        self.evalsha_calls: list[tuple[str, int, tuple[LuaArg, ...]]] = []
        self.script_load_calls: list[str] = []
        self.set_calls: list[tuple[str, str, int | None, bool]] = []
        self.fail_evalsha_exc: Exception | None = None
        self.fail_script_load_exc: Exception | None = None
        self.always_noscript = False
        self.script_load_delay_s = 0.0

    async def script_load(self, script: str) -> str:
        self.script_load_calls.append(script)
        if self.script_load_delay_s > 0:
            await asyncio.sleep(self.script_load_delay_s)
        if self.fail_script_load_exc is not None:
            raise self.fail_script_load_exc
        sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
        if not self.always_noscript:
            self.scripts[sha] = script
        return sha

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: LuaArg) -> Any:
        self.evalsha_calls.append((sha, numkeys, keys_and_args))
        if self.fail_evalsha_exc is not None:
            raise self.fail_evalsha_exc
        if self.always_noscript or sha not in self.scripts:
            raise NoScriptError("NOSCRIPT No matching script. Please use EVAL.")

        keys = [str(k) for k in keys_and_args[:numkeys]]
        args = [str(a) for a in keys_and_args[numkeys:]]
        script = self.scripts[sha]
        # 最小桩按当前仓库内的两个基础脚本模拟返回值
        if "INCRBY" in script:
            target = keys[0]
            if target not in self.kv:
                return None
            new_val = int(self.kv[target]) + int(args[0])
            self.kv[target] = str(new_val)
            return new_val
        if "DEL" in script:
            target = keys[0]
            if self.kv.get(target) == args[0]:
                del self.kv[target]
                return 1
            return 0
        return "ok"

    async def set(
        self,
        name: str,
        value: str,
        *,
        px: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        self.set_calls.append((name, value, px, nx))
        if nx and name in self.kv:
            return None
        self.kv[name] = value
        return True

    def register_script(self, script: str) -> Any:  # pragma: no cover - 断言绝不被调用
        raise AssertionError("register_script is forbidden on hot paths (DEV_SPEC 6.9.3)")


@dataclass(slots=True)
class SlottedStubRedis:
    """无 ``__weakref__`` 槽的极简桩对象，验证 ``get_lua_registry`` 兜底缓存分支。"""

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: LuaArg) -> int:
        return 1

    async def script_load(self, script: str) -> str:
        return hashlib.sha1(script.encode("utf-8")).hexdigest()


async def test_evalsha_hit_without_script_load_and_name_normalization() -> None:
    fake = MinimalFakeRedis()
    expected_source = (LUA_DIR / SAFE_UNLOCK_SCRIPT).read_text(encoding="utf-8")
    expected_sha = hashlib.sha1(expected_source.encode("utf-8")).hexdigest()
    # 预先将脚本放入 Redis 脚本缓存，验证首次 run 直接走 EVALSHA 而不触发 SCRIPT LOAD
    fake.scripts[expected_sha] = expected_source
    fake.kv["auth:lock:k1"] = "owner-1"

    registry = LuaScriptRegistry(fake)
    assert registry.get_sha("safe_unlock") == expected_sha
    assert registry.get_sha("safe_unlock.lua") == expected_sha

    res = await registry.run("safe_unlock", keys=["auth:lock:k1"], args=["owner-1"])
    assert res == 1
    assert len(fake.script_load_calls) == 0
    assert fake.evalsha_calls == [(expected_sha, 1, ("auth:lock:k1", "owner-1"))]


async def test_noscript_triggers_single_script_load_and_retries_once() -> None:
    fake = MinimalFakeRedis()
    fake.kv["quota:balance:7"] = "100"
    registry = LuaScriptRegistry(fake)

    # 初始 fake.scripts 为空 -> 第一次 evalsha 抛 NoScriptError -> 自动 script_load + 重试一次
    res1 = await registry.run("incrby_if_exists", keys=["quota:balance:7"], args=[25])
    assert res1 == 125
    assert len(fake.script_load_calls) == 1
    assert len(fake.evalsha_calls) == 2

    # 模拟运行期 Redis 重启或执行了 SCRIPT FLUSH -> 再次自愈
    fake.scripts.clear()
    res2 = await registry.run("incrby_if_exists.lua", keys=["quota:balance:7"], args=[5])
    assert res2 == 130
    assert len(fake.script_load_calls) == 2
    assert len(fake.evalsha_calls) == 4


async def test_noscript_retries_at_most_once_when_second_evalsha_still_fails() -> None:
    fake = MinimalFakeRedis()
    fake.always_noscript = True
    registry = LuaScriptRegistry(fake)

    with pytest.raises(NoScriptError):
        await registry.run("safe_unlock", keys=["k"], args=["o"])

    assert len(fake.script_load_calls) == 1
    assert len(fake.evalsha_calls) == 2


@pytest.mark.parametrize(
    "exc",
    [
        ResponseError("WRONGTYPE Operation against a key holding the wrong kind of value"),
        TimeoutError("redis socket timeout"),
        RuntimeError("unexpected transport failure"),
    ],
)
async def test_non_noscript_errors_propagate_unchanged_without_retry(exc: Exception) -> None:
    fake = MinimalFakeRedis()
    fake.fail_evalsha_exc = exc
    registry = LuaScriptRegistry(fake)

    with pytest.raises(type(exc)) as caught:
        await registry.run("safe_unlock", keys=["k"], args=["o"])

    assert caught.value is exc
    assert len(fake.script_load_calls) == 0
    assert len(fake.evalsha_calls) == 1


@pytest.mark.parametrize(
    "bad_name",
    [
        "does_not_exist",
        "does_not_exist.lua",
        "",
        "   ",
        ".lua",
        ".gitkeep",
        "../pyproject.toml",
        "..\\pyproject.toml",
        "nested/safe_unlock.lua",
        "nested\\safe_unlock.lua",
    ],
)
async def test_unknown_or_invalid_script_name_raises_clear_error(bad_name: str) -> None:
    fake = MinimalFakeRedis()
    registry = LuaScriptRegistry(fake)

    with pytest.raises(LuaScriptNotFoundError) as exc_info:
        await registry.run(bad_name)

    assert isinstance(exc_info.value, FileNotFoundError)
    assert len(fake.evalsha_calls) == 0
    assert len(fake.script_load_calls) == 0


async def test_run_rejects_bare_string_or_bytes_as_keys_or_args() -> None:
    fake = MinimalFakeRedis()
    registry = LuaScriptRegistry(fake)

    with pytest.raises(TypeError, match="keys"):
        await registry.run("safe_unlock", keys="auth:lock:oops", args=["owner"])

    with pytest.raises(TypeError, match="args"):
        await registry.run("safe_unlock", keys=["auth:lock:ok"], args="owner")

    with pytest.raises(TypeError, match="args"):
        await registry.run("safe_unlock", keys=["auth:lock:ok"], args=b"owner")


async def test_concurrent_cold_load_coalesces_script_load_and_thread_safe_disk_cache() -> None:
    """50 个协程同时冷启动触发 NoScriptError 时，SCRIPT LOAD 仅执行一次且全部协程成功返回。"""
    clear_script_source_cache()

    # 先验证多线程同时读取进程级脚本缓存的线程安全性
    with ThreadPoolExecutor(max_workers=16) as pool:
        infos = list(pool.map(get_lua_script_info, ["safe_unlock"] * 32))
    assert len({id(item) for item in infos}) == 1

    fake = MinimalFakeRedis()
    fake.kv["quota:balance:99"] = "0"
    fake.script_load_delay_s = 0.02
    registry = LuaScriptRegistry(fake)

    results = await asyncio.gather(
        *(registry.run("incrby_if_exists", keys=["quota:balance:99"], args=[1]) for _ in range(50))
    )
    assert sorted(results) == list(range(1, 51))
    assert len(fake.script_load_calls) == 1, "并发首次加载必须合并为单次 SCRIPT LOAD"


async def test_preload_loads_scripts_and_warns_without_raising_when_redis_unavailable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake = MinimalFakeRedis()
    registry = LuaScriptRegistry(fake)

    available = list_available_lua_scripts()
    assert {"incrby_if_exists.lua", "safe_unlock.lua"} <= set(available)

    loaded = await registry.preload()
    assert set(loaded) == set(available)
    assert len(fake.script_load_calls) == len(available)

    # Redis 故障时 preload 仅记录 WARNING，不阻塞启动
    broken = MinimalFakeRedis()
    broken.fail_script_load_exc = ConnectionError("redis connection refused")
    broken_registry = LuaScriptRegistry(broken)
    caplog.set_level(logging.WARNING)

    partial = await broken_registry.preload(["safe_unlock"])
    assert partial == {}
    assert any("Failed to preload Lua script" in rec.getMessage() for rec in caplog.records)

    # 但传入不存在的脚本名仍立即抛 LuaScriptNotFoundError，避免静默吞掉拼写错误
    with pytest.raises(LuaScriptNotFoundError):
        await broken_registry.preload(["unknown_typo_script"])


def test_get_lua_registry_caches_per_redis_client_instance() -> None:
    r1 = MinimalFakeRedis()
    r2 = MinimalFakeRedis()
    reg1 = get_lua_registry(r1)
    assert get_lua_registry(r1) is reg1
    assert reg1.redis is r1

    reg2 = get_lua_registry(r2)
    assert reg2 is not reg1

    # 无 __weakref__ 的 slots 对象同样可缓存复用
    slotted = SlottedStubRedis()
    s_reg = get_lua_registry(slotted)
    assert get_lua_registry(slotted) is s_reg


async def test_acquire_and_release_lock_wrappers_and_balance_sync_uses_registry() -> None:
    assert locks_module.acquire_lock is acquire_lock
    assert locks_module.release_lock is release_lock

    fake = MinimalFakeRedis()
    registry = get_lua_registry(fake)

    assert await acquire_lock(fake, "auth:lock:abc", "token-1", 5000) is True
    assert fake.set_calls[-1] == ("auth:lock:abc", "token-1", 5000, True)
    assert await acquire_lock(fake, "auth:lock:abc", "token-2", 5000) is False

    assert await release_lock(registry, "auth:lock:abc", "token-2") is False
    assert await release_lock(registry, "auth:lock:abc", "token-1") is True
    assert await release_lock(registry, "auth:lock:abc", "token-1") is False

    for bad_ttl in (0, -10, True):
        with pytest.raises(ValueError, match="ttl_ms"):
            await acquire_lock(fake, "auth:lock:abc", "token-1", bad_ttl)
    with pytest.raises(ValueError, match="key"):
        await acquire_lock(fake, "", "token-1", 100)
    with pytest.raises(ValueError, match="owner"):
        await acquire_lock(fake, "auth:lock:abc", "", 100)
    with pytest.raises(ValueError, match="key"):
        await release_lock(registry, "", "token-1")
    with pytest.raises(ValueError, match="owner"):
        await release_lock(registry, "auth:lock:abc", "")

    # balance_sync 走 LuaScriptRegistry（EVALSHA），若触发 register_script 会被 fake 断言拦截
    assert await incr_balance_if_exists(fake, 88, 100) is None  # type: ignore[arg-type]
    fake.kv[quota_balance_key(88)] = "200"
    assert await incr_balance_if_exists(fake, 88, 50) == 250  # type: ignore[arg-type]
