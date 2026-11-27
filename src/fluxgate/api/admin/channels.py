"""控制面上游渠道与模型映射管理子路由（对应 DEV_SPEC 第 6.1、6.4、6.6.1 章）。

安全与路由约定：
- 本模块自身**不带** ``/admin`` 前缀，由 ``fluxgate.api.admin`` 聚合器统一挂载并附加管理员鉴权。
- 渠道上游 ``api_key`` 入库前经 ``encrypt_secret``（Fernet）加密为 ``api_key_enc``；
  主密钥缺失或非法时直接返回 503 ``service_unavailable``，严禁明文落库。
- 所有响应仅包含脱敏后的 ``api_key_masked``，永不返回明文或密文。
- 读取/列表/不改密钥的 PATCH **不需要明文**：密文无法解密（主密钥轮换、脏数据、主密钥缺失）时
  降级为 ``api_key_masked="****(unreadable)"`` 并记录 WARNING（不含密文），不得整页 503，
  更不得出现“库已提交却返回 503”。仅在确实需要明文/加密的路径（新建渠道、轮换 ``api_key``，
  以及 M2 转发）才返回 503；响应在 ``commit`` 之前构造，保证库状态与 HTTP 结果一致。
- 不提供物理删除端点，下线渠道通过 ``PATCH /channels/{id}`` 设置 ``is_enabled=false`` 完成。
"""

import logging
from typing import Annotated

from fastapi import APIRouter, Body, Path, Query, status

from fluxgate.api.admin.auth import AdminAPIRoute
from fluxgate.api.admin.schemas.channels import (
    MAX_CHANNEL_MODELS_BATCH,
    ChannelCreateRequest,
    ChannelListResponse,
    ChannelModelItemRequest,
    ChannelModelResponse,
    ChannelResponse,
    ChannelUpdateRequest,
)
from fluxgate.api.deps import DbSessionDep
from fluxgate.core.crypto import (
    CryptoConfigurationError,
    CryptoDecryptionError,
    decrypt_secret,
    encrypt_secret,
    mask_secret,
)
from fluxgate.errors import NotFoundError, ValidationFailedError
from fluxgate.storage.mysql.models import UpstreamChannel
from fluxgate.storage.mysql.repositories.base import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT
from fluxgate.storage.mysql.repositories.channels import ChannelModelMapping, ChannelRepository

logger = logging.getLogger(__name__)

router = APIRouter(tags=["admin-channels"], route_class=AdminAPIRoute)

UNREADABLE_API_KEY_MASK = "****(unreadable)"


def _to_channel_response(
    channel: UpstreamChannel, *, api_key_masked: str | None = None
) -> ChannelResponse:
    """转换为仅含脱敏 ``api_key_masked`` 的响应对象。

    已知明文（刚创建/轮换）时直接使用传入的脱敏值；否则解密库内密文生成脱敏值，
    密文损坏/主密钥不匹配/主密钥缺失时降级为 ``****(unreadable)`` 并告警（日志不含密文）。
    """
    if api_key_masked is None:
        try:
            api_key_masked = mask_secret(decrypt_secret(channel.api_key_enc))
        except (CryptoDecryptionError, CryptoConfigurationError) as exc:
            logger.warning(
                "Channel api_key is unreadable (master key rotated, corrupt ciphertext or "
                "FERNET_KEY unset); returning degraded mask: channel_id=%s reason=%s",
                channel.id,
                type(exc).__name__,
            )
            api_key_masked = UNREADABLE_API_KEY_MASK
    return ChannelResponse.from_orm_model(channel, api_key_masked=api_key_masked)


@router.post(
    "/channels",
    response_model=ChannelResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_channel(
    payload: ChannelCreateRequest,
    session: DbSessionDep,
) -> ChannelResponse:
    """创建上游渠道（Fernet 加密保存 ``api_key_enc``，响应仅返回脱敏 ``api_key_masked``）。"""
    encrypted_key = encrypt_secret(payload.api_key)
    repo = ChannelRepository(session)
    channel = await repo.create_channel(
        name=payload.name,
        provider_type=payload.provider_type.value,
        base_url=payload.base_url,
        api_key_enc=encrypted_key,
        priority=payload.priority,
        weight=payload.weight,
        is_enabled=payload.is_enabled,
        timeout_ms=payload.timeout_ms,
    )
    # 先构造响应再提交：库状态与 HTTP 结果保持一致（明文已知，无需再解密）
    response = _to_channel_response(channel, api_key_masked=mask_secret(payload.api_key))
    await session.commit()
    return response


@router.get(
    "/channels",
    response_model=ChannelListResponse,
)
async def list_channels(
    session: DbSessionDep,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_LIMIT)] = DEFAULT_PAGE_LIMIT,
    cursor: Annotated[int | None, Query(ge=1)] = None,
) -> ChannelListResponse:
    """游标分页查询上游渠道列表。"""
    repo = ChannelRepository(session)
    page = await repo.list_by_cursor(limit=limit, cursor=cursor)
    return ChannelListResponse(
        items=[_to_channel_response(item) for item in page.items],
        next_cursor=page.next_cursor,
        has_more=page.has_more,
    )


@router.get(
    "/channels/{channel_id}",
    response_model=ChannelResponse,
)
async def get_channel(
    channel_id: Annotated[int, Path(ge=1)],
    session: DbSessionDep,
) -> ChannelResponse:
    """按主键查询单个上游渠道详情。"""
    repo = ChannelRepository(session)
    channel = await repo.get_by_id(channel_id)
    if channel is None:
        raise NotFoundError(f"Channel {channel_id} does not exist")
    return _to_channel_response(channel)


@router.patch(
    "/channels/{channel_id}",
    response_model=ChannelResponse,
)
async def update_channel(
    channel_id: Annotated[int, Path(ge=1)],
    payload: ChannelUpdateRequest,
    session: DbSessionDep,
) -> ChannelResponse:
    """部分更新渠道配置（支持软禁用 ``is_enabled=false`` 与轮换 ``api_key``）。"""
    repo = ChannelRepository(session)
    channel = await repo.get_by_id(channel_id)
    if channel is None:
        raise NotFoundError(f"Channel {channel_id} does not exist")

    fields_set = payload.model_fields_set
    encrypted_key: str | None = None
    new_mask: str | None = None
    if "api_key" in fields_set and payload.api_key is not None:
        encrypted_key = encrypt_secret(payload.api_key)  # 主密钥缺失 -> 503，此时库尚未修改
        new_mask = mask_secret(payload.api_key)

    await repo.update_channel(
        channel,
        name=payload.name if "name" in fields_set else None,
        provider_type=(
            payload.provider_type.value
            if "provider_type" in fields_set and payload.provider_type is not None
            else None
        ),
        base_url=payload.base_url if "base_url" in fields_set else None,
        api_key_enc=encrypted_key,
        priority=payload.priority if "priority" in fields_set else None,
        weight=payload.weight if "weight" in fields_set else None,
        is_enabled=payload.is_enabled if "is_enabled" in fields_set else None,
        timeout_ms=payload.timeout_ms if "timeout_ms" in fields_set else None,
    )
    # 先构造响应（读取降级不会抛 503）再提交，避免“已提交却返回错误”的状态分裂
    response = _to_channel_response(channel, api_key_masked=new_mask)
    await session.commit()
    return response


@router.put(
    "/channels/{channel_id}/models",
    response_model=list[ChannelModelResponse],
)
async def replace_channel_models(
    channel_id: Annotated[int, Path(ge=1)],
    items: Annotated[list[ChannelModelItemRequest], Body(max_length=MAX_CHANNEL_MODELS_BATCH)],
    session: DbSessionDep,
) -> list[ChannelModelResponse]:
    """在同一事务内整体替换指定渠道的模型映射（请求内 ``logical_model`` 重复返回 422）。"""
    seen_logical: set[str] = set()
    mappings: list[ChannelModelMapping] = []
    for item in items:
        # logical_model 列为 utf8mb4_bin（大小写敏感，0002 迁移），按原值精确判重即可
        if item.logical_model in seen_logical:
            raise ValidationFailedError(
                f"Duplicate logical_model '{item.logical_model}' in request body",
                param="logical_model",
            )
        seen_logical.add(item.logical_model)
        mappings.append(
            ChannelModelMapping(
                logical_model=item.logical_model,
                upstream_model=item.upstream_model,
            )
        )

    repo = ChannelRepository(session)
    replaced = await repo.replace_models(channel_id, mappings)
    await session.commit()
    return [ChannelModelResponse.from_orm_model(row) for row in replaced]


__all__ = ["router"]
