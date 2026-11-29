"""控制面账单流水游标分页查询接口（对应 DEV_SPEC 6.6、6.10.4、7.1）。

路由约定：
- 本模块不带 ``/admin`` 前缀，由 ``fluxgate.api.admin`` 聚合器统一附加 ``prefix="/admin"``
  与管理员鉴权依赖，并使用 ``AdminAPIRoute`` 支持路由匹配后填充 ``tenant_id`` 审计字段。
- 查询统一走 ``WHERE id < cursor ORDER BY id DESC LIMIT limit + 1``（命中 ``idx_tenant_id_id``）。
"""

from typing import Annotated

from fastapi import APIRouter, Query

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.schemas.analytics import LedgerListOut, LedgerOut
from fluxgate.api.deps import MAX_BIGINT, CursorQuery, DbSessionDep, PositiveBigIntPath
from fluxgate.errors import ErrorResponse, NotFoundError
from fluxgate.storage.mysql.models import LedgerChangeType
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.tenants import TenantRepository

router = APIRouter(tags=["admin-analytics"], route_class=AdminAPIRoute)

_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    401: {"model": ErrorResponse, "description": "管理员鉴权失败"},
    404: {"model": ErrorResponse, "description": "租户不存在"},
}


@router.get(
    "/tenants/{tenant_id}/ledgers",
    response_model=LedgerListOut,
    summary="指定租户资金流水游标分页查询",
    responses=_ERROR_RESPONSES,
)
async def list_tenant_ledgers(
    tenant_id: PositiveBigIntPath,
    session: DbSessionDep,
    change_type: Annotated[
        LedgerChangeType | None,
        Query(description="按资金变动类型过滤（RECHARGE / CONSUME / ADJUST）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> LedgerListOut:
    """查询指定租户的账单流水（租户不存在时返回 404）。"""
    tenant = await TenantRepository(session).get(tenant_id)
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")

    page = await LedgerRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        change_type=change_type,
    )
    return LedgerListOut(
        items=[LedgerOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/ledgers",
    response_model=LedgerListOut,
    summary="全局资金流水游标分页查询",
    responses={401: _ERROR_RESPONSES[401]},
)
async def list_ledgers(
    session: DbSessionDep,
    tenant_id: Annotated[
        int | None,
        Query(ge=1, le=MAX_BIGINT, description="按租户 ID 过滤"),
    ] = None,
    change_type: Annotated[
        LedgerChangeType | None,
        Query(description="按资金变动类型过滤（RECHARGE / CONSUME / ADJUST）"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> LedgerListOut:
    """全局游标分页查询资金变动流水（支持可选 ``tenant_id`` 与 ``change_type`` 过滤）。"""
    page = await LedgerRepository(session).list_page(
        limit=limit,
        cursor=cursor,
        tenant_id=tenant_id,
        change_type=change_type,
    )
    return LedgerListOut(
        items=[LedgerOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


__all__ = ["router"]
