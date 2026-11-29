"""Redis 7 异步连接池与客户端生命周期管理（对应 DEV_SPEC 第 7.2、8 章）。

编码策略约定（``decode_responses=True``）：
- FluxGate 所有 Redis Key（二级鉴权缓存 JSON、RPM/并发 ZSET、TPM/熔断/预冻结 Hash、
  额度计数 String、账务/日志 Stream、Pub/Sub 广播消息以及 Lua 脚本 SHA）均为 UTF-8 文本语义。
- 连接池统一启用 ``decode_responses=True``，客户端读写直接返回 ``str``，避免各业务模块重复解码。
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from redis.asyncio import BlockingConnectionPool, ConnectionPool, Redis

from fluxgate.config import Settings, get_settings

_redis_client: Redis | None = None
POOL_WAIT_TIMEOUT_CAP_SECONDS = 1.0


def create_redis_pool(
    settings: Settings | None = None,
    *,
    max_connections: int | None = None,
) -> ConnectionPool:
    """根据配置创建启用 UTF-8 字符串自动解码（decode_responses=True）的 Redis 连接池。

    使用 ``BlockingConnectionPool``（``ConnectionPool`` 子类）：连接池满时协程短暂排队等待归还连接
    （池等待上限收敛为 ``min(redis_socket_timeout, 1.0)`` 秒），既避免正常突发高并发立刻抛
    ``MaxConnectionsError``，又防止黑洞/挂起故障下排队雪崩叠加双倍超时。
    """
    cfg = settings if settings is not None else get_settings()
    effective_max = max_connections if max_connections is not None else cfg.redis_max_connections
    pool_timeout = min(cfg.redis_socket_timeout, POOL_WAIT_TIMEOUT_CAP_SECONDS)
    return BlockingConnectionPool.from_url(
        cfg.redis_url,
        max_connections=effective_max,
        timeout=pool_timeout,
        socket_timeout=cfg.redis_socket_timeout,
        socket_connect_timeout=cfg.redis_socket_connect_timeout,
        decode_responses=True,
    )


def create_redis_client(
    settings: Settings | None = None,
    *,
    pool: ConnectionPool | None = None,
    max_connections: int | None = None,
) -> Redis:
    """创建绑定异步连接池的 Redis 客户端实例。"""
    conn_pool = (
        pool if pool is not None else create_redis_pool(settings, max_connections=max_connections)
    )
    return Redis(connection_pool=conn_pool)


def init_redis(settings: Settings | None = None) -> Redis:
    """初始化进程级默认 Redis 客户端并返回（供 FastAPI lifespan 或 Worker 启动调用）。"""
    global _redis_client
    client = create_redis_client(settings)
    _redis_client = client
    return client


async def close_redis(client: Redis | None = None) -> None:
    """关闭指定的 Redis 客户端及其底层连接池；未传参时关闭进程级默认客户端。"""
    global _redis_client
    target = client if client is not None else _redis_client
    if target is not None:
        await target.aclose(close_connection_pool=True)
    if client is None or client is _redis_client:
        _redis_client = None


def get_redis_client(settings: Settings | None = None) -> Redis:
    """获取当前已初始化的进程级 Redis 客户端；未初始化时按配置懒创建。"""
    if _redis_client is None:
        init_redis(settings)
    assert _redis_client is not None
    return _redis_client


@asynccontextmanager
async def redis_lifespan(settings: Settings | None = None) -> AsyncIterator[Redis]:
    """管理 Redis 客户端与连接池生命周期的异步上下文管理器。"""
    client = init_redis(settings)
    try:
        yield client
    finally:
        await close_redis(client)
