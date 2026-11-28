"""``GET /v1/models``（DEV_SPEC 6.8）。

需 Key 鉴权，仅列出存在启用渠道映射的逻辑模型（名称升序）。
"""

from typing import Any

from fastapi import APIRouter
from sqlalchemy.exc import SQLAlchemyError

from fluxgate.api.deps import AuthContextDep, SessionFactoryDep
from fluxgate.core.router import list_available_models
from fluxgate.errors import ServiceUnavailableError

router = APIRouter(tags=["models"])


@router.get("/models")
async def list_models(
    _auth: AuthContextDep,
    session_factory: SessionFactoryDep,
) -> dict[str, Any]:
    """OpenAI 格式的模型列表。"""
    try:
        async with session_factory() as session:
            models = await list_available_models(session)
    except SQLAlchemyError:
        raise ServiceUnavailableError("Routing backend is unavailable") from None
    return {
        "object": "list",
        "data": [
            {"id": name, "object": "model", "created": created, "owned_by": "fluxgate"}
            for name, created in models
        ],
    }


__all__ = ["router"]
