"""租户仓储（对应 DEV_SPEC 6.6.1 / 7.1）。

资金字段（``balance_micros`` / ``total_recharged_micros``）只允许通过原子增量 SQL 修改；
``version`` 乐观锁仅用于管理端修改租户资料（name/status/concurrency_limit）。
"""

from typing import Any, cast

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.storage.mysql.models import Tenant, TenantStatus
from fluxgate.storage.mysql.repositories.base import BaseRepository, CursorPage

DEFAULT_CONCURRENCY_LIMIT = 10


class TenantRepository(BaseRepository[Tenant]):
    """租户 CRUD 与充值原子增量。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, Tenant)

    async def create(self, *, name: str, concurrency_limit: int | None = None) -> Tenant:
        """开户：初始余额恒为 0（不提交事务，由调用方 commit）。"""
        tenant = Tenant(
            name=name,
            balance_micros=0,
            total_recharged_micros=0,
            concurrency_limit=(
                concurrency_limit if concurrency_limit is not None else DEFAULT_CONCURRENCY_LIMIT
            ),
            status=TenantStatus.ACTIVE.value,
            version=1,
        )
        return await self.add(tenant, flush=True)

    async def get(self, tenant_id: int) -> Tenant | None:
        """按主键读取最新行（绕过 identity map 缓存）。"""
        stmt = (
            select(Tenant).where(Tenant.id == tenant_id).execution_options(populate_existing=True)
        )
        return (await self.session.scalars(stmt)).one_or_none()

    async def list_page(
        self,
        *,
        limit: int,
        cursor: int | None,
        status: TenantStatus | None = None,
    ) -> CursorPage[Tenant]:
        """游标分页（``WHERE id < cursor ORDER BY id DESC LIMIT n+1``）。"""
        stmt = select(Tenant)
        if status is not None:
            stmt = stmt.where(Tenant.status == status.value)
        return await self.list_by_cursor(limit=limit, cursor=cursor, stmt=stmt)

    async def update_with_version(
        self,
        tenant_id: int,
        *,
        expected_version: int,
        changes: dict[str, Any],
    ) -> bool:
        """``UPDATE ... SET <changes>, version = version + 1 WHERE id=? AND version=?``。

        返回 True 表示命中并更新；False 表示不存在或 version 不匹配（由调用方区分 404/409）。
        """
        stmt = (
            update(Tenant)
            .where(Tenant.id == tenant_id, Tenant.version == expected_version)
            .values(**changes, version=Tenant.version + 1)
            .execution_options(synchronize_session=False)
        )
        result = cast(CursorResult[Any], await self.session.execute(stmt))
        return result.rowcount == 1

    async def add_recharge(self, tenant_id: int, amount_micros: int) -> int | None:
        """原子增量充值并返回充值后的余额；租户不存在返回 None。

        ``UPDATE`` 会对租户行加排他锁并持有到事务结束 —— 这正是同租户充值被串行化的机制。
        同一事务内随后的 ``SELECT`` 一定能读到本事务自己写入的余额。
        """
        stmt = (
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(
                balance_micros=Tenant.balance_micros + amount_micros,
                total_recharged_micros=Tenant.total_recharged_micros + amount_micros,
            )
            .execution_options(synchronize_session=False)
        )
        result = cast(CursorResult[Any], await self.session.execute(stmt))
        if result.rowcount == 0:
            return None
        balance = await self.session.scalar(
            select(Tenant.balance_micros).where(Tenant.id == tenant_id)
        )
        if balance is None:  # pragma: no cover - 行锁持有期间不可能消失
            return None
        return int(balance)
