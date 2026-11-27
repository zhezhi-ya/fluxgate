"""SQLAlchemy 2.0 异步引擎与会话工厂封装（asyncmy 驱动，对应 DEV_SPEC 第 7.1、8 章）。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from fluxgate.config import Settings, get_settings

_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None


def create_mysql_engine(settings: Settings | None = None) -> AsyncEngine:
    """根据配置创建开启 pool_pre_ping 的 SQLAlchemy 异步引擎。"""
    cfg = settings if settings is not None else get_settings()
    return create_async_engine(
        cfg.mysql_dsn,
        echo=cfg.mysql_echo,
        pool_pre_ping=True,
        pool_size=cfg.mysql_pool_size,
        max_overflow=cfg.mysql_max_overflow,
        pool_timeout=cfg.mysql_pool_timeout,
        pool_recycle=cfg.mysql_pool_recycle,
    )


def create_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """基于异步引擎创建会话工厂（禁用 expire_on_commit 防止异步延迟加载异常）。"""
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


def init_mysql(
    settings: Settings | None = None,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    """初始化进程级默认 MySQL 引擎与会话工厂并返回（供 FastAPI lifespan 或 Worker 启动调用）。"""
    global _engine, _sessionmaker
    engine = create_mysql_engine(settings)
    session_factory = create_sessionmaker(engine)
    _engine = engine
    _sessionmaker = session_factory
    return engine, session_factory


async def close_mysql(engine: AsyncEngine | None = None) -> None:
    """释放指定的异步引擎连接池；未传参时释放进程级默认引擎。"""
    global _engine, _sessionmaker
    target = engine if engine is not None else _engine
    if target is not None:
        await target.dispose()
    if engine is None or engine is _engine:
        _engine = None
        _sessionmaker = None


def get_engine(settings: Settings | None = None) -> AsyncEngine:
    """获取当前已初始化的异步引擎；若尚未初始化则按当前配置懒初始化。"""
    if _engine is None:
        init_mysql(settings)
    assert _engine is not None
    return _engine


def get_sessionmaker(settings: Settings | None = None) -> async_sessionmaker[AsyncSession]:
    """获取当前已初始化的异步会话工厂；若尚未初始化则按当前配置懒初始化。"""
    if _sessionmaker is None:
        init_mysql(settings)
    assert _sessionmaker is not None
    return _sessionmaker


@asynccontextmanager
async def mysql_lifespan(
    settings: Settings | None = None,
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession]]]:
    """管理 MySQL 引擎与会话工厂生命周期的异步上下文管理器。"""
    engine, session_factory = init_mysql(settings)
    try:
        yield engine, session_factory
    finally:
        await close_mysql(engine)
