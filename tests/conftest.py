"""Pytest 全局夹具与基础测试配置。"""

from collections.abc import AsyncIterator, Iterator

import httpx
import pytest

from fluxgate.config import get_settings
from fluxgate.main import create_app


@pytest.fixture(autouse=True)
def _clear_settings_cache() -> Iterator[None]:
    """每个用例前后清理 Settings 单例缓存，防止环境变量污染跨用例传播。"""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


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
