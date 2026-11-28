"""渠道选择（DEV_SPEC 6.4、6.8；M2 最小实现，M5 替换为带熔断/故障转移的完整路由）。

规则：取 ``is_enabled`` 且存在 ``(channel_id, logical_model)`` 映射的渠道；``priority`` 数值越小
优先级越高，取最小 priority 组，组内按 ``weight`` 加权随机；无可用渠道 → 404 ``model_not_found``。

一次 JOIN 查询取回全部候选（无 N+1）。随机源可注入（任何带 ``random() -> float`` 的对象），
便于测试复现。``logical_model`` 比较依赖 ``channel_models.logical_model`` 的 ``utf8mb4_bin``
排序规则（大小写敏感，迁移 0002）。
"""

import random
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.errors import NotFoundError
from fluxgate.storage.mysql.models import ChannelModel, UpstreamChannel


class RandomSource(Protocol):
    """可注入的随机源：``random()`` 返回 ``[0, 1)`` 浮点数（``random.Random`` 满足该协议）。"""

    def random(self) -> float: ...


@dataclass(slots=True, frozen=True)
class ChannelSelection:
    """选中的渠道及其对应的上游模型名。"""

    channel: UpstreamChannel
    upstream_model: str


@dataclass(slots=True, frozen=True)
class Candidate:
    """候选渠道（纯数据，便于对选择算法做不依赖数据库的单测）。"""

    channel: UpstreamChannel
    upstream_model: str


def pick_candidate(candidates: Sequence[Candidate], rng: RandomSource) -> Candidate:
    """在候选中先取最小 priority 组，再按 weight 加权随机；候选为空抛 ``ValueError``。"""
    if not candidates:
        raise ValueError("no candidates")
    best_priority = min(item.channel.priority for item in candidates)
    group = sorted(
        (item for item in candidates if item.channel.priority == best_priority),
        key=lambda item: item.channel.id,
    )
    weights = [max(item.channel.weight, 0) for item in group]
    total = sum(weights)
    if total <= 0:
        # 防御：库内 weight 理论上 >= 1；全 0 时退化为等概率
        weights = [1] * len(group)
        total = len(group)
    point = rng.random() * total
    cumulative = 0
    for item, weight in zip(group, weights, strict=True):
        cumulative += weight
        if point < cumulative:
            return item
    return group[-1]


async def select_channel(
    session: AsyncSession,
    logical_model: str,
    *,
    rng: RandomSource | None = None,
) -> ChannelSelection:
    """为逻辑模型选择一个上游渠道；无可用渠道抛 404 ``model_not_found``。"""
    rows = (
        await session.execute(
            select(UpstreamChannel, ChannelModel.upstream_model)
            .join(ChannelModel, ChannelModel.channel_id == UpstreamChannel.id)
            .where(
                UpstreamChannel.is_enabled.is_(True),
                ChannelModel.logical_model == logical_model,
            )
            .order_by(UpstreamChannel.priority.asc(), UpstreamChannel.id.asc())
        )
    ).all()
    if not rows:
        raise NotFoundError(
            f"The model '{logical_model}' does not exist or is not available",
            code="model_not_found",
            param="model",
        )

    if rng is None:
        rng = random.Random()  # noqa: S311 - 负载均衡，非安全用途
    chosen = pick_candidate([Candidate(channel, upstream) for channel, upstream in rows], rng)
    return ChannelSelection(channel=chosen.channel, upstream_model=chosen.upstream_model)


async def list_available_models(session: AsyncSession) -> list[tuple[str, int]]:
    """返回存在启用渠道映射的逻辑模型 ``[(name, created_ts)]``，按名称（二进制序）升序。"""
    rows = (
        await session.execute(
            select(ChannelModel.logical_model, func.min(ChannelModel.created_at))
            .join(UpstreamChannel, UpstreamChannel.id == ChannelModel.channel_id)
            .where(UpstreamChannel.is_enabled.is_(True))
            .group_by(ChannelModel.logical_model)
            .order_by(ChannelModel.logical_model.asc())
        )
    ).all()
    return [(name, int(created.timestamp())) for name, created in rows]


__all__ = [
    "Candidate",
    "ChannelSelection",
    "RandomSource",
    "list_available_models",
    "pick_candidate",
    "select_channel",
]
