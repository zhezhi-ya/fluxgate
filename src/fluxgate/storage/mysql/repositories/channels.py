"""上游渠道与渠道模型映射异步数据仓储（对应 DEV_SPEC 第 6.4、6.6.1、7.1 章）。"""

from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.errors import NotFoundError
from fluxgate.storage.mysql.models import ChannelModel, UpstreamChannel, utcnow
from fluxgate.storage.mysql.repositories.base import BaseRepository


@dataclass(slots=True, frozen=True)
class ChannelModelMapping:
    """渠道逻辑模型到上游模型名的单个映射项。"""

    logical_model: str
    upstream_model: str


class ChannelRepository(BaseRepository[UpstreamChannel]):
    """封装 ``upstream_channels`` 与 ``channel_models`` 表的持久化操作。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, UpstreamChannel)

    async def create_channel(
        self,
        *,
        name: str,
        provider_type: str,
        base_url: str,
        api_key_enc: str,
        priority: int = 0,
        weight: int = 100,
        is_enabled: bool = True,
        timeout_ms: int = 30_000,
    ) -> UpstreamChannel:
        """创建上游渠道记录并 flush（仅接收已加密的 ``api_key_enc``，不自动 commit）。"""
        channel = UpstreamChannel(
            name=name,
            provider_type=provider_type,
            base_url=base_url,
            api_key_enc=api_key_enc,
            priority=priority,
            weight=weight,
            is_enabled=is_enabled,
            timeout_ms=timeout_ms,
        )
        return await self.add(channel, flush=True)

    async def update_channel(
        self,
        channel: UpstreamChannel,
        *,
        name: str | None = None,
        provider_type: str | None = None,
        base_url: str | None = None,
        api_key_enc: str | None = None,
        priority: int | None = None,
        weight: int | None = None,
        is_enabled: bool | None = None,
        timeout_ms: int | None = None,
    ) -> UpstreamChannel:
        """部分更新上游渠道配置并 flush（支持软禁用 ``is_enabled=False`` 与轮换密钥）。"""
        changed = False
        if name is not None:
            channel.name = name
            changed = True
        if provider_type is not None:
            channel.provider_type = provider_type
            changed = True
        if base_url is not None:
            channel.base_url = base_url
            changed = True
        if api_key_enc is not None:
            channel.api_key_enc = api_key_enc
            changed = True
        if priority is not None:
            channel.priority = priority
            changed = True
        if weight is not None:
            channel.weight = weight
            changed = True
        if is_enabled is not None:
            channel.is_enabled = is_enabled
            changed = True
        if timeout_ms is not None:
            channel.timeout_ms = timeout_ms
            changed = True

        if changed:
            channel.updated_at = utcnow()
            await self.session.flush()
        return channel

    async def get_for_update(self, channel_id: int) -> UpstreamChannel | None:
        """以排他行锁（``SELECT ... FOR UPDATE``）读取渠道记录，串行化并发模型替换。"""
        stmt = select(UpstreamChannel).where(UpstreamChannel.id == channel_id).with_for_update()
        return await self.session.scalar(stmt)

    async def list_models(self, channel_id: int) -> list[ChannelModel]:
        """按主键升序查询指定渠道下的全部模型映射记录。"""
        stmt = (
            select(ChannelModel)
            .where(ChannelModel.channel_id == channel_id)
            .order_by(ChannelModel.id.asc())
        )
        return list((await self.session.scalars(stmt)).all())

    async def replace_models(
        self,
        channel_id: int,
        mappings: Sequence[ChannelModelMapping],
    ) -> list[ChannelModel]:
        """在同一事务内整体替换指定渠道的 ``channel_models`` 映射（先锁父行，再删后插）。

        若渠道不存在则抛出 ``NotFoundError``；若插入中途出现任何异常，调用方或会话依赖回滚后
        原映射记录保持完整不丢失。

        SQL 条数为常数（锁行 / 删除 / 一次 executemany 批量插入 / 一次回读），不随映射条数增长：
        MySQL 无 INSERT RETURNING，逐行 ``session.add`` + flush 会产生 N 条 INSERT，故用 Core
        批量插入，再在同一事务内回读带主键与时间戳的行（返回顺序与入参一致）。
        """
        channel = await self.get_for_update(channel_id)
        if channel is None:
            raise NotFoundError(f"Channel {channel_id} does not exist")

        await self.session.execute(
            delete(ChannelModel).where(ChannelModel.channel_id == channel_id)
        )
        await self.session.flush()

        if not mappings:
            return []

        now = utcnow()
        await self.session.execute(
            insert(ChannelModel),
            [
                {
                    "channel_id": channel_id,
                    "logical_model": item.logical_model,
                    "upstream_model": item.upstream_model,
                    "created_at": now,
                    "updated_at": now,
                }
                for item in mappings
            ],
        )
        stmt = (
            select(ChannelModel)
            .where(ChannelModel.channel_id == channel_id)
            .execution_options(populate_existing=True)
        )
        by_logical = {row.logical_model: row for row in (await self.session.scalars(stmt)).all()}
        return [by_logical[item.logical_model] for item in mappings]


__all__ = ["ChannelModelMapping", "ChannelRepository"]
