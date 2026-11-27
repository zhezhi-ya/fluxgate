"""FastAPI 请求级依赖注入：数据库会话与 Redis 客户端（对应 DEV_SPEC 第 5、6.6.1 章）。

事务边界约定（``get_db_session``）：
1. 每个 HTTP 请求获取独立的 ``AsyncSession``（优先取自 ``app.state.mysql_sessionmaker``，
   若测试未启动 lifespan 则回退至 ``get_sessionmaker()``）。
2. **显式提交约定**：依赖函数本身**不自动执行** ``commit()``。
   - 只读接口直接使用 ``session`` 查询即可，请求结束自动归还连接。
   - 写操作接口（如开户、充值、签发/吊销密钥、替换渠道模型等）由调用方在完成全部修改后
     **显式调用 ``await session.commit()``**（若尚未触发 autobegin 亦可用
     ``async with session.begin():``，在先查后写的流程中统一推荐显式 ``commit()``）。
3. **异常自动回滚**：若路由处理或下游仓储抛出任何异常，``get_db_session`` 自动执行
   ``await session.rollback()`` 并原样向上抛出异常，交由统一异常处理器渲染响应。
"""

from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import Depends, Path, Query, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.errors import ServiceUnavailableError
from fluxgate.storage.mysql.session import get_sessionmaker


async def get_db_session(request: Request) -> AsyncGenerator[AsyncSession, None]:
    """注入请求级 MySQL 异步会话（异常自动回滚，写操作由调用方显式 commit）。"""
    session_factory: async_sessionmaker[AsyncSession] | None = getattr(
        request.app.state,
        "mysql_sessionmaker",
        None,
    )
    if session_factory is None:
        session_factory = get_sessionmaker()

    async with session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


def get_redis(request: Request) -> Redis:
    """注入 lifespan 初始化并挂载于 ``app.state.redis`` 的异步 Redis 客户端。"""
    redis_client: object = getattr(request.app.state, "redis", None)
    if not isinstance(redis_client, Redis):
        raise ServiceUnavailableError("Redis client is not initialized on app.state")
    return redis_client


DbSessionDep = Annotated[AsyncSession, Depends(get_db_session)]
RedisDep = Annotated[Redis, Depends(get_redis)]

# MySQL BIGINT 有符号上界：超界的路径 ID / cursor 一律 422，不穿透到数据库层
MAX_BIGINT = 2**63 - 1
PositiveBigIntPath = Annotated[int, Path(ge=1, le=MAX_BIGINT, description="主键 ID")]
CursorQuery = Annotated[
    int | None, Query(ge=1, le=MAX_BIGINT, description="上一页返回的 next_cursor")
]

__all__ = [
    "MAX_BIGINT",
    "CursorQuery",
    "DbSessionDep",
    "PositiveBigIntPath",
    "RedisDep",
    "get_db_session",
    "get_redis",
]
