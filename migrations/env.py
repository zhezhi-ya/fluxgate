"""Alembic 异步迁移运行环境，从 Settings 读取 MySQL DSN（对应 DEV_SPEC 第 7.1、8 章）。"""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from fluxgate.config import get_settings

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# TODO(M1): 导入 ORM Base 并赋值 target_metadata = Base.metadata
target_metadata = None


def run_migrations_offline() -> None:
    """以离线模式生成迁移 SQL（无需建立数据库连接）。"""
    settings = get_settings()
    context.configure(
        url=settings.mysql_dsn,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """在同步连接桥接上下文中执行迁移。"""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
    )

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """创建 SQLAlchemy 异步引擎并执行在线迁移。"""
    settings = get_settings()
    connectable = create_async_engine(
        settings.mysql_dsn,
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """以在线模式运行异步数据库迁移。"""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
