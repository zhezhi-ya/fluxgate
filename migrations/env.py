"""Alembic 异步迁移运行环境，从 Settings 或 Config 读取 DSN（见 DEV_SPEC 第 7.1、8 章）。"""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from fluxgate.config import get_settings
from fluxgate.storage.mysql.models import Base

config = context.config

if config.config_file_name is not None:
    # disable_existing_loggers=False：进程内调用 Alembic API 时不得静默关闭已导入模块的 Logger
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = Base.metadata


def _resolve_mysql_dsn() -> str:
    configured_url = config.get_main_option("sqlalchemy.url")
    if configured_url:
        return configured_url
    return get_settings().mysql_dsn


def run_migrations_offline() -> None:
    """以离线模式生成迁移 SQL（无需建立数据库连接）。"""
    context.configure(
        url=_resolve_mysql_dsn(),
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
    connectable = create_async_engine(
        _resolve_mysql_dsn(),
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """以在线模式运行数据库迁移（支持外部注入已有 Connection 或自动启动事件循环）。"""
    provided_connection = config.attributes.get("connection")
    if isinstance(provided_connection, Connection):
        do_run_migrations(provided_connection)
        return

    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
