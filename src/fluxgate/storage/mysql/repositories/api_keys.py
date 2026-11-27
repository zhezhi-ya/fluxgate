"""API Key 异步数据仓储（对应 DEV_SPEC 第 6.1、6.6.1、7.1 章）。"""

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.storage.mysql.models import ApiKey, Tenant, utcnow
from fluxgate.storage.mysql.repositories.base import (
    DEFAULT_PAGE_LIMIT,
    MAX_PAGE_LIMIT,
    BaseRepository,
    CursorPage,
)


class ApiKeyRepository(BaseRepository[ApiKey]):
    """封装 ``api_keys`` 表的查询、签发、属性更新与软吊销操作。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, ApiKey)

    async def tenant_exists(self, tenant_id: int) -> bool:
        """检查目标租户是否存在（避免直接依赖并行任务 2 的 TenantRepository）。"""
        stmt = select(Tenant.id).where(Tenant.id == tenant_id)
        return (await self.session.scalar(stmt)) is not None

    async def get_by_hash(self, key_hash: str) -> ApiKey | None:
        """按 64 位 SHA-256 哈希精确查询 API Key。"""
        stmt = select(ApiKey).where(ApiKey.key_hash == key_hash)
        return await self.session.scalar(stmt)

    async def create_key(
        self,
        *,
        tenant_id: int,
        name: str,
        key_prefix: str,
        key_hash: str,
        rpm_limit: int,
        tpm_limit: int,
        expires_at: datetime | None = None,
    ) -> ApiKey:
        """创建并 flush 新 API Key 记录（仅落库前缀与哈希，不自动 commit）。"""
        instance = ApiKey(
            tenant_id=tenant_id,
            name=name,
            key_prefix=key_prefix,
            key_hash=key_hash,
            rpm_limit=rpm_limit,
            tpm_limit=tpm_limit,
            expires_at=expires_at,
            is_active=True,
        )
        return await self.add(instance, flush=True)

    async def list_by_tenant(
        self,
        tenant_id: int,
        *,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: int | None = None,
        max_limit: int = MAX_PAGE_LIMIT,
    ) -> CursorPage[ApiKey]:
        """按租户 ID 过滤并按主键降序游标分页查询 API Key 列表。"""
        stmt = select(ApiKey).where(ApiKey.tenant_id == tenant_id)
        return await self.list_by_cursor(
            limit=limit,
            cursor=cursor,
            stmt=stmt,
            max_limit=max_limit,
        )

    async def update_key(
        self,
        api_key: ApiKey,
        *,
        name: str | None = None,
        rpm_limit: int | None = None,
        tpm_limit: int | None = None,
        expires_at: datetime | None = None,
        update_expires_at: bool = False,
    ) -> ApiKey:
        """更新 API Key 的可变元数据与限流阈值并 flush。"""
        changed = False
        if name is not None:
            api_key.name = name
            changed = True
        if rpm_limit is not None:
            api_key.rpm_limit = rpm_limit
            changed = True
        if tpm_limit is not None:
            api_key.tpm_limit = tpm_limit
            changed = True
        if update_expires_at:
            api_key.expires_at = expires_at
            changed = True

        if changed:
            api_key.updated_at = utcnow()
            await self.session.flush()
        return api_key

    async def revoke(self, api_key: ApiKey) -> ApiKey:
        """幂等吊销 API Key（设置 ``is_active=False``）；已吊销时保持幂等不报错。"""
        if api_key.is_active:
            api_key.is_active = False
            api_key.updated_at = utcnow()
            await self.session.flush()
        return api_key


__all__ = ["ApiKeyRepository"]
