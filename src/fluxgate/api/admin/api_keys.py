"""控制面 API Key 管理子路由（对应 DEV_SPEC 第 6.1、6.6.1、6.9.1、7.2 章）。

路由前缀与鉴权说明：
- 本模块自身**不带** ``/admin`` 前缀，亦不直接挂载 ``require_admin``；
  由 ``fluxgate.api.admin`` 聚合器统一附加 ``prefix="/admin"`` 与管理员鉴权依赖。

L1/L2 缓存失效协议（M3：``core/auth/auth_cache.py`` + ``invalidation_listener.py``）：
0. 失效由 ``auth_invalidate.lua`` 在**一次原子调用**内完成：DEL 缓存 Key + SET 墓碑
   ``auth:inval:{key_hash}`` + PUBLISH（见 ``api/admin/cache_invalidation.py``）；顺序固定为
   “先提交 MySQL，再失效 Redis”，Redis 失败仅告警。
1. L2 Redis Key：``auth:apikey:{key_hash}``（64 位小写 SHA-256 hex）。
2. Pub/Sub 频道：``channel:cache_invalidate``。
3. Pub/Sub 消息载荷格式：紧凑 UTF-8 JSON 字符串
   ``{"type":"api_key","key_hash":"<64位小写hex>"}``。
   M3 订阅方收到消息后，若 ``type == "api_key"``，按 ``key_hash`` 删除本进程 L1 ``TTLCache``
   对应键；若 Pub/Sub 偶发丢消息，L1 的 5s TTL 保证吊销最坏 5s 内全实例生效。
"""

import logging
from typing import Annotated

from fastapi import APIRouter, Query, Request, status

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.cache_invalidation import (
    best_effort_invalidate_api_key,
    invalidate_local_api_key_l1,
)
from fluxgate.api.admin.schemas.api_keys import (
    ApiKeyCreatedResponse,
    ApiKeyCreateRequest,
    ApiKeyListResponse,
    ApiKeyResponse,
    ApiKeyUpdateRequest,
)
from fluxgate.api.deps import CursorQuery, DbSessionDep, PositiveBigIntPath
from fluxgate.core.auth.auth_cache import (
    AUTH_APIKEY_CACHE_KEY_PREFIX,
    CACHE_INVALIDATE_CHANNEL,
    build_api_key_invalidation_payload,
)
from fluxgate.core.auth.key_hasher import generate_api_key
from fluxgate.errors import NotFoundError
from fluxgate.storage.mysql.repositories.api_keys import ApiKeyRepository
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT

logger = logging.getLogger(__name__)


router = APIRouter(tags=["admin-api-keys"], route_class=AdminAPIRoute)


def build_apikey_cache_key(key_hash: str) -> str:
    """构造鉴权二级缓存 Redis Key：``auth:apikey:{key_hash}``。"""
    return f"{AUTH_APIKEY_CACHE_KEY_PREFIX}{key_hash}"


def build_apikey_invalidate_message(key_hash: str) -> str:
    """构造 ``channel:cache_invalidate`` 频道的 JSON 失效广播载荷。

    固定格式：``{"type":"api_key","key_hash":"<64位小写hex>"}``。
    """
    return build_api_key_invalidation_payload(key_hash)


@router.post(
    "/tenants/{tenant_id}/api-keys",
    response_model=ApiKeyCreatedResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_tenant_api_key(
    tenant_id: PositiveBigIntPath,
    payload: ApiKeyCreateRequest,
    session: DbSessionDep,
) -> ApiKeyCreatedResponse:
    """为指定租户签发 API Key（明文仅在本次响应返回一次，库内仅存前缀与 SHA-256 哈希）。"""
    repo = ApiKeyRepository(session)
    if not await repo.tenant_exists(tenant_id):
        raise NotFoundError(f"Tenant {tenant_id} does not exist")

    raw_key, key_prefix, key_hash = generate_api_key()
    api_key = await repo.create_key(
        tenant_id=tenant_id,
        name=payload.name,
        key_prefix=key_prefix,
        key_hash=key_hash,
        rpm_limit=payload.rpm_limit,
        tpm_limit=payload.tpm_limit,
        expires_at=payload.expires_at,
    )
    # expire_on_commit=False：提交后属性仍可用，绝不能再 refresh（会重新借出连接并开启悬空事务）
    await session.commit()
    return ApiKeyCreatedResponse.from_created(api_key, raw_key=raw_key)


@router.get(
    "/tenants/{tenant_id}/api-keys",
    response_model=ApiKeyListResponse,
)
async def list_tenant_api_keys(
    tenant_id: PositiveBigIntPath,
    session: DbSessionDep,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: CursorQuery = None,
) -> ApiKeyListResponse:
    """游标分页查询指定租户的 API Key 列表（永不返回明文或哈希）。"""
    repo = ApiKeyRepository(session)
    if not await repo.tenant_exists(tenant_id):
        raise NotFoundError(f"Tenant {tenant_id} does not exist")

    page = await repo.list_by_tenant(tenant_id, limit=limit, cursor=cursor)
    return ApiKeyListResponse(
        items=[ApiKeyResponse.from_orm_model(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.patch(
    "/api-keys/{key_id}",
    response_model=ApiKeyResponse,
)
async def update_api_key(
    key_id: PositiveBigIntPath,
    payload: ApiKeyUpdateRequest,
    request: Request,
    session: DbSessionDep,
) -> ApiKeyResponse:
    """修改指定 API Key 的名称、限流阈值（RPM/TPM）或过期时间。"""
    repo = ApiKeyRepository(session)
    api_key = await repo.get_by_id(key_id)
    if api_key is None:
        raise NotFoundError(f"API key {key_id} does not exist")

    await repo.update_key(
        api_key,
        name=payload.name if "name" in payload.model_fields_set else None,
        rpm_limit=payload.rpm_limit if "rpm_limit" in payload.model_fields_set else None,
        tpm_limit=payload.tpm_limit if "tpm_limit" in payload.model_fields_set else None,
        expires_at=payload.expires_at,
        update_expires_at="expires_at" in payload.model_fields_set,
    )
    # commit 后连接已归还连接池且不再 refresh：下面的 Redis 网络 I/O 不占用任何 MySQL 连接
    await session.commit()

    await best_effort_invalidate_api_key(
        request,
        api_key_id=api_key.id,
        key_hash=api_key.key_hash,
    )
    return ApiKeyResponse.from_orm_model(api_key)


@router.post(
    "/api-keys/{key_id}/revoke",
    response_model=ApiKeyResponse,
    status_code=status.HTTP_200_OK,
)
async def revoke_api_key(
    key_id: PositiveBigIntPath,
    request: Request,
    session: DbSessionDep,
) -> ApiKeyResponse:
    """幂等吊销指定 API Key（``is_active=false``），随后 best-effort 清理二级鉴权缓存。"""
    repo = ApiKeyRepository(session)
    api_key = await repo.get_by_id(key_id)
    if api_key is None:
        raise NotFoundError(f"API key {key_id} does not exist")

    was_active = api_key.is_active
    await repo.revoke(api_key)
    # commit 后连接已归还连接池且不再 refresh：下面的 Redis 网络 I/O 不占用任何 MySQL 连接
    await session.commit()

    if was_active:
        await best_effort_invalidate_api_key(
            request,
            api_key_id=api_key.id,
            key_hash=api_key.key_hash,
        )
    else:
        # 已停用 Key 重复吊销：仅同步淘汰本进程 L1，跳过冗余的 Redis 墓碑广播以保留 L2 负向缓存
        invalidate_local_api_key_l1(request, key_hash=api_key.key_hash)
    return ApiKeyResponse.from_orm_model(api_key)


__all__ = [
    "AUTH_APIKEY_CACHE_KEY_PREFIX",
    "CACHE_INVALIDATE_CHANNEL",
    "build_apikey_cache_key",
    "build_apikey_invalidate_message",
    "router",
]
