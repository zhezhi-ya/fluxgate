"""集成测试共享工具：Alembic 子进程封装、业务表/Redis 前缀清理。

约定（避免顺序依赖与污染开发库）：
- 业务集成测试始终运行在 ``alembic upgrade head`` 之上，**绝不**在 teardown 里 ``downgrade base``；
  只有 ``test_storage_and_migrations.py`` 的专项迁移测试可以回退，且结束后必须恢复到 head。
- 用例间只按表 ``DELETE`` 业务数据，Redis 只清理测试使用的 Key 前缀（不执行 ``flushdb``）。
"""

import subprocess
import sys

from redis.asyncio import Redis
from sqlalchemy import text

from fluxgate.config import Settings
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine

# 无外键约束，按“从属表在前”顺序清理即可
BUSINESS_TABLES: tuple[str, ...] = (
    "request_logs",
    "quota_ledgers",
    "channel_models",
    "upstream_channels",
    "api_keys",
    "model_pricings",
    "tenants",
)

# 集成测试会写入的 Redis Key 前缀（见 DEV_SPEC 6.9 / 6.11 / 7.2）
REDIS_TEST_PREFIXES: tuple[str, ...] = (
    "auth:",
    "rl:",
    "conc:",
    "quota:",
    "cb:",
    "metrics:",
    "stream:",
    "channel:",
    "test:",
)


def run_alembic(*args: str) -> subprocess.CompletedProcess[str]:
    """以子进程执行 ``python -m alembic ...``，失败时抛出带完整输出的 AssertionError。"""
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"alembic {' '.join(args)} failed (code={result.returncode}):\n"
            f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result


async def clear_redis_test_keys(redis_client: Redis) -> None:
    """仅删除测试所用前缀的 Key（不使用 flushdb，避免误伤同库其他数据）。"""
    for prefix in REDIS_TEST_PREFIXES:
        keys = [key async for key in redis_client.scan_iter(match=f"{prefix}*", count=500)]
        if keys:
            await redis_client.delete(*keys)


async def reset_state() -> None:
    """清空全部业务表数据（保持表结构在 head）与测试 Redis Key。"""
    settings = Settings()
    engine = create_mysql_engine(settings)
    redis_client: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        async with engine.begin() as conn:
            for table in BUSINESS_TABLES:
                await conn.execute(text(f"DELETE FROM {table}"))
        await clear_redis_test_keys(redis_client)
    finally:
        await redis_client.aclose()
        await close_mysql(engine)
