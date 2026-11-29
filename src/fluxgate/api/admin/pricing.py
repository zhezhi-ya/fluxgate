"""控制面模型计费单价管理子路由（对应 DEV_SPEC 第 6.3、6.6.1、7.1 章）。

路由约定：
- 本模块自身**不带** ``/admin`` 前缀，由 ``fluxgate.api.admin`` 聚合器统一附加
  ``prefix="/admin"`` 与鉴权依赖。
- ``PUT /pricings/{model_name:path}`` 底层采用 MySQL ``INSERT ... ON DUPLICATE KEY UPDATE``
  原子 upsert。
"""

from typing import Annotated

from fastapi import APIRouter, Path, Query, Request

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.cache_invalidation import best_effort_invalidate_pricing
from fluxgate.api.admin.schemas.pricing import (
    PricingListResponse,
    PricingResponse,
    PricingUpsertRequest,
    validate_pricing_model_name,
)
from fluxgate.api.deps import CursorQuery, DbSessionDep
from fluxgate.errors import NotFoundError
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT
from fluxgate.storage.mysql.repositories.pricings import PricingRepository

router = APIRouter(tags=["admin-pricing"], route_class=AdminAPIRoute)


@router.put(
    "/pricings/{model_name:path}",
    response_model=PricingResponse,
)
async def upsert_pricing(
    model_name: Annotated[str, Path(min_length=1)],
    payload: PricingUpsertRequest,
    session: DbSessionDep,
    request: Request,
) -> PricingResponse:
    """创建或更新指定模型的计费单价（每百万 Token 微元数）与默认最大输出 Token 数。"""
    clean_model_name = validate_pricing_model_name(model_name)
    repo = PricingRepository(session)
    pricing = await repo.upsert(
        model_name=clean_model_name,
        input_micros_per_1m=payload.input_micros_per_1m,
        output_micros_per_1m=payload.output_micros_per_1m,
        default_max_tokens=payload.default_max_tokens,
    )
    await session.commit()
    await best_effort_invalidate_pricing(request, model_name=clean_model_name)
    return PricingResponse.from_orm_model(pricing)


# 注意：静态路由 ``GET /pricings`` 必须先于
# ``/pricings/{model_name:path}`` 注册，避免被 path 参数吞掉。
@router.get(
    "/pricings",
    response_model=PricingListResponse,
)
async def list_pricings(
    session: DbSessionDep,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> PricingListResponse:
    """游标分页查询全部模型计费单价配置。"""
    repo = PricingRepository(session)
    page = await repo.list_by_cursor(limit=limit, cursor=cursor)
    return PricingListResponse(
        items=[PricingResponse.from_orm_model(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/pricings/{model_name:path}",
    response_model=PricingResponse,
)
async def get_pricing(
    model_name: Annotated[str, Path(min_length=1)],
    session: DbSessionDep,
) -> PricingResponse:
    """按模型名查询计费单价；模型不存在时返回 404。"""
    clean_model_name = validate_pricing_model_name(model_name)
    repo = PricingRepository(session)
    pricing = await repo.get_by_model_name(clean_model_name)
    if pricing is None:
        raise NotFoundError(f"Pricing for model '{clean_model_name}' does not exist")
    return PricingResponse.from_orm_model(pricing)


__all__ = ["router"]
