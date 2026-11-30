"""高可用加权优先级负载均衡器（对应 DEV_SPEC 第 6.4、6.11.1 章）。

规则：
1. ``load_candidates(session, logical_model)`` 通过单次 JOIN 查询取出全部 ``is_enabled=True``
   且配置了 ``(channel_id, logical_model)`` 映射的候选渠道（无 N+1），选路查询完成后调用方立即关闭
   短会话，重试与流式响应期间零 DB 连接占用。
2. ``iter_weighted_priority(candidates, rng)`` 先按 ``priority ASC`` 分组（数值越小优先级越高），
   每个优先级组内先按 ``channel.id ASC`` 规整顺序以消除输入顺序影响，再按 ``max(weight, 0)``
   （当剩余候选权重全为 0 时自动退化为等权）执行**无放回加权随机抽样**，惰性产出完整候选序列。
"""

import random
from collections.abc import Iterator, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.core.router.channel_selector import Candidate, RandomSource
from fluxgate.storage.mysql.models import ChannelModel, UpstreamChannel


async def load_candidates(
    session: AsyncSession,
    logical_model: str,
) -> list[Candidate]:
    """单次 JOIN 查询逻辑模型的全部已启用候选渠道（无可用渠道时返回空列表 ``[]``）。"""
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
    return [
        Candidate(channel=channel, upstream_model=upstream_model)
        for channel, upstream_model in rows
    ]


def iter_weighted_priority(
    candidates: Sequence[Candidate],
    rng: RandomSource | None = None,
) -> Iterator[Candidate]:
    """按 ``priority ASC`` 分组、组内按权重无放回随机迭代候选序列（可注入 ``RandomSource``）。"""
    if not candidates:
        return
    if rng is None:
        rng = random.Random()  # noqa: S311 - 流量负载均衡抽样，非密码学安全用途

    groups: dict[int, list[Candidate]] = {}
    for item in candidates:
        groups.setdefault(item.channel.priority, []).append(item)

    for priority in sorted(groups):
        pool = sorted(groups[priority], key=lambda item: item.channel.id)
        while pool:
            if len(pool) == 1:
                yield pool.pop()
                break

            weights = [max(item.channel.weight, 0) for item in pool]
            total = sum(weights)
            if total <= 0:
                weights = [1] * len(pool)
                total = len(pool)

            point = rng.random() * total
            cumulative = 0
            chosen_idx = len(pool) - 1
            for idx, weight in enumerate(weights):
                cumulative += weight
                if point < cumulative:
                    chosen_idx = idx
                    break
            yield pool.pop(chosen_idx)


def order_candidates(
    candidates: Sequence[Candidate],
    rng: RandomSource | None = None,
) -> list[Candidate]:
    """将 ``iter_weighted_priority`` 物化为候选渠道列表。"""
    return list(iter_weighted_priority(candidates, rng=rng))


__all__ = [
    "Candidate",
    "RandomSource",
    "iter_weighted_priority",
    "load_candidates",
    "order_candidates",
]
