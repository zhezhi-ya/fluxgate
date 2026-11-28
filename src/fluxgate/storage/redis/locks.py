"""Redis 短租约互斥锁封装（``SET NX PX`` + ``safe_unlock.lua``，见 DEV_SPEC 6.1 / 6.9.1）。

同时从 ``fluxgate.storage.redis.lua_registry`` 与本模块导出 ``acquire_lock`` / ``release_lock``，
便于下游鉴权缓存、对账等模块按习惯导入。
"""

from fluxgate.storage.redis.lua_registry import (
    SAFE_UNLOCK_SCRIPT,
    LuaScriptRegistry,
    RedisLockClient,
    acquire_lock,
    release_lock,
)

__all__ = [
    "SAFE_UNLOCK_SCRIPT",
    "LuaScriptRegistry",
    "RedisLockClient",
    "acquire_lock",
    "release_lock",
]
