"""Pytest 全局夹具与基础测试配置。"""

from collections.abc import AsyncIterator, Iterator

import httpx
import pytest

from fluxgate.config import get_settings
from fluxgate.main import create_app
from itest_support import reset_state, run_alembic


@pytest.fixture(autouse=True)
def _clear_settings_cache() -> Iterator[None]:
    """每个用例前后清理 Settings 单例缓存，防止环境变量污染跨用例传播。"""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(scope="session")
def _schema() -> None:
    """保证数据库处于 ``alembic upgrade head``（幂等；teardown 不回退，避免清空开发库）。"""
    run_alembic("upgrade", "head")


@pytest.fixture(autouse=True)
async def _clean_integration_state(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """集成用例（``@pytest.mark.integration``）开始前保证 head 迁移并按表清理业务数据。

    只清理业务表与测试使用的 Redis Key 前缀；单元测试不会触碰任何外部存储。
    """
    if request.node.get_closest_marker("integration") is not None:
        request.getfixturevalue("_schema")
        await reset_state()
    yield


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    """构造直连 FastAPI ASGI 应用的异步测试客户端。"""
    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as async_client:
        yield async_client
