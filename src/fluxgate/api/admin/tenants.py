"""租户管理与充值接口（对应 DEV_SPEC 6.6.1、6.9.1；路径不含 /admin 前缀，由聚合器统一添加）。"""

import logging
from typing import Annotated

from fastapi import APIRouter, Header, Path, Query, Request, Response
from redis.asyncio import Redis

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.cache_invalidation import best_effort_invalidate_tenant
from fluxgate.api.admin.schemas.tenants import (
    IDEMPOTENCY_KEY_PATTERN,
    MAX_IDEMPOTENCY_KEY_LEN,
    RechargeOut,
    RechargeRequest,
    TenantCreate,
    TenantListOut,
    TenantOut,
    TenantUpdate,
)
from fluxgate.api.deps import DbSessionDep
from fluxgate.errors import ConflictError, ErrorResponse, NotFoundError
from fluxgate.storage.mysql.models import TenantStatus
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT
from fluxgate.storage.mysql.repositories.ledgers import LedgerRepository
from fluxgate.storage.mysql.repositories.tenants import TenantRepository
from fluxgate.storage.redis.balance_sync import sync_recharge_to_redis

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/tenants", tags=["admin-tenants"], route_class=AdminAPIRoute)

_MAX_BIGINT = 2**63 - 1
TenantIdPath = Annotated[int, Path(ge=1, le=_MAX_BIGINT, description="租户 ID")]
IdempotencyKeyHeader = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=MAX_IDEMPOTENCY_KEY_LEN,
        pattern=IDEMPOTENCY_KEY_PATTERN,
        description="充值幂等键（必填，1~128 位，字符集 [A-Za-z0-9_-:.]）",
    ),
]

_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    401: {"model": ErrorResponse, "description": "管理员鉴权失败"},
    404: {"model": ErrorResponse, "description": "租户不存在"},
    409: {"model": ErrorResponse, "description": "版本冲突 / 幂等冲突"},
}


def _optional_redis(request: Request) -> Redis | None:
    """取 app.state.redis；未初始化时返回 None（充值不得因 Redis 缺失而失败）。"""
    client: object = getattr(request.app.state, "redis", None)
    return client if isinstance(client, Redis) else None


@router.post(
    "",
    status_code=201,
    response_model=TenantOut,
    summary="开户（初始余额恒为 0）",
    responses={401: _ERROR_RESPONSES[401]},
)
async def create_tenant(
    body: TenantCreate,
    session: DbSessionDep,
    response: Response,
) -> TenantOut:
    repo = TenantRepository(session)
    tenant = await repo.create(name=body.name, concurrency_limit=body.concurrency_limit)
    await session.commit()
    response.headers["Location"] = f"/admin/tenants/{tenant.id}"
    return TenantOut.model_validate(tenant)


@router.get(
    "",
    response_model=TenantListOut,
    summary="租户列表（游标分页）",
    responses={401: _ERROR_RESPONSES[401]},
)
async def list_tenants(
    session: DbSessionDep,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: Annotated[
        int | None, Query(ge=1, le=_MAX_BIGINT, description="上一页 next_cursor")
    ] = None,
    status: Annotated[TenantStatus | None, Query(description="按状态过滤")] = None,
) -> TenantListOut:
    page = await TenantRepository(session).list_page(limit=limit, cursor=cursor, status=status)
    return TenantListOut(
        items=[TenantOut.model_validate(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/{tenant_id}",
    response_model=TenantOut,
    summary="租户详情",
    responses={401: _ERROR_RESPONSES[401], 404: _ERROR_RESPONSES[404]},
)
async def get_tenant(tenant_id: TenantIdPath, session: DbSessionDep) -> TenantOut:
    tenant = await TenantRepository(session).get(tenant_id)
    if tenant is None:
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")
    return TenantOut.model_validate(tenant)


@router.patch(
    "/{tenant_id}",
    response_model=TenantOut,
    summary="修改租户资料（乐观锁：body 必须带 version）",
    responses=_ERROR_RESPONSES,
)
async def update_tenant(
    tenant_id: TenantIdPath,
    body: TenantUpdate,
    session: DbSessionDep,
    request: Request,
) -> TenantOut:
    repo = TenantRepository(session)
    updated = await repo.update_with_version(
        tenant_id,
        expected_version=body.version,
        changes=body.changes(),
    )
    if not updated:
        exists = await repo.get(tenant_id)
        await session.rollback()
        if exists is None:
            raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")
        raise ConflictError(
            "Tenant was modified by someone else; reload and retry with the latest version",
            code="version_conflict",
            param="version",
        )
    tenant = await repo.get(tenant_id)
    await session.commit()
    if tenant is None:  # pragma: no cover - 行刚被本事务更新，不可能消失
        raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")
    # 已 commit（连接已归还）：此时再失效租户缓存（status/concurrency_limit/name）；失败仅告警
    await best_effort_invalidate_tenant(request, tenant_id=tenant_id)
    return TenantOut.model_validate(tenant)


@router.post(
    "/{tenant_id}/recharges",
    status_code=201,
    response_model=RechargeOut,
    summary="充值（Idempotency-Key 必填；首次 201，同键同金额重放 200）",
    responses={
        200: {"model": RechargeOut, "description": "同键同金额重放（不重复入账）"},
        **_ERROR_RESPONSES,
    },
)
async def recharge_tenant(
    tenant_id: TenantIdPath,
    body: RechargeRequest,
    idempotency_key: IdempotencyKeyHeader,
    session: DbSessionDep,
    request: Request,
    response: Response,
) -> RechargeOut:
    result = await LedgerRepository(session).recharge(
        tenant_id=tenant_id,
        amount_micros=body.amount_micros,
        idempotency_key=idempotency_key,
    )

    if result.replayed:
        # 重放：绝不再次 INCRBY（余额只在首次入账时同步给 Redis）
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    else:
        # MySQL 事务已提交；Redis 同步为尽力而为（异常仅告警，由 M4 对账补偿）
        await sync_recharge_to_redis(_optional_redis(request), tenant_id, result.amount_micros)

    return RechargeOut(
        ledger_id=result.ledger_id,
        tenant_id=result.tenant_id,
        request_id=result.request_id,
        amount_micros=result.amount_micros,
        balance_after_micros=result.balance_after_micros,
        created_at=result.created_at,
    )
