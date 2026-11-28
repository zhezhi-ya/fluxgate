"""数据面 OpenAI 兼容接口层 ``/v1/*``（对应 DEV_SPEC 第 2、4、6.8 章）。

路由只使用 API Key 鉴权，**不得**挂管理员鉴权。
"""

from fastapi import APIRouter

from fluxgate.api.v1 import chat, models

router = APIRouter(prefix="/v1")
router.include_router(chat.router)
router.include_router(models.router)

__all__ = ["router"]
