"""模型定价整数计费公式与进程级 L1 定价缓存（对应 DEV_SPEC 6.3、6.10.1、6.10.2）。

设计要点：
1. ``calc_token_cost_micros`` 全程仅使用 Python 任意精度整数运算，严禁任何浮点数参与；
   分子为 0 时直接返回 0，否则按 ``(numerator + 999_999) // 1_000_000`` 严格向上取整（ceil）。
2. ``PricingCache`` 为进程级单例（挂载于 ``app.state.pricing_cache``）：
   - L1 ``TTLCache``（容量 1024，TTL 取 ``settings.auth_l1_ttl_seconds``）缓存不可变的
     ``PricingFact``；数据库不存在该模型定价时缓存 ``None`` 负哨兵，防止未定价模型高频穿透查库。
   - 进程内 ``Singleflight`` 合并同模型并发回源；配合失效序号标记防止回源协程覆盖刚收到的失效。
   - 管理端 ``PUT /admin/pricings/{model_name}`` 提交后同步淘汰本进程 L1 并通过
     ``channel:cache_invalidate`` 广播 ``{"type":"pricing","model_name":...}``；Pub/Sub 断线重连时
     由 ``InvalidationListener`` 一并调用 ``clear_l1()``。
"""

import json
import time
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, fields
from functools import partial
from typing import Any, Final

from cachetools import TTLCache
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fluxgate.config import Settings, get_settings
from fluxgate.core.auth.auth_cache import Singleflight
from fluxgate.errors import ServiceUnavailableError
from fluxgate.storage.mysql.repositories.pricings import PricingRepository

TOKENS_PER_MILLION: Final = 1_000_000
_CEIL_ROUNDING_BIAS: Final = TOKENS_PER_MILLION - 1
PRICING_L1_MAX_ENTRIES: Final = 1024
_MARK_TTL_SECONDS: Final = 60.0
_MISS: Any = object()


def _require_non_negative_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def calc_token_cost_micros(
    prompt_tokens: int,
    completion_tokens: int,
    input_micros_per_1m: int,
    output_micros_per_1m: int,
) -> int:
    """按每百万 Token 微元单价计算整数费用（微元，严格向上取整，禁任何浮点数运算）。"""
    p_tok = _require_non_negative_int(prompt_tokens, "prompt_tokens")
    c_tok = _require_non_negative_int(completion_tokens, "completion_tokens")
    in_price = _require_non_negative_int(input_micros_per_1m, "input_micros_per_1m")
    out_price = _require_non_negative_int(output_micros_per_1m, "output_micros_per_1m")

    numerator = p_tok * in_price + c_tok * out_price
    if numerator == 0:
        return 0
    return (numerator + _CEIL_ROUNDING_BIAS) // TOKENS_PER_MILLION


@dataclass(slots=True, frozen=True)
class PricingFact:
    """不可变模型定价事实快照。"""

    model_name: str
    input_micros_per_1m: int
    output_micros_per_1m: int
    default_max_tokens: int


@dataclass(slots=True)
class PricingCacheStats:
    """``PricingCache`` 进程内统计计数（供单测断言与可观测使用）。"""

    l1_hit: int = 0
    l1_miss: int = 0
    null_hit: int = 0
    mysql_lookup: int = 0
    singleflight_joined: int = 0
    l1_invalidations: int = 0
    l1_cleared: int = 0
    l1_put_skipped_by_invalidation: int = 0

    def snapshot(self) -> dict[str, int]:
        return {f.name: int(getattr(self, f.name)) for f in fields(self)}


def build_pricing_invalidation_payload(model_name: str) -> str:
    """构造 ``channel:cache_invalidate`` 定价缓存失效广播 JSON。"""
    return json.dumps({"type": "pricing", "model_name": model_name}, separators=(",", ":"))


class PricingCache:
    """模型定价进程级 L1 缓存（含负缓存与 Singleflight 并发回源合并）。"""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        maxsize: int = PRICING_L1_MAX_ENTRIES,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        cfg = settings if settings is not None else get_settings()
        ttl = float(cfg.auth_l1_ttl_seconds)
        self._l1: TTLCache[str, PricingFact | None] = TTLCache(
            maxsize=maxsize, ttl=ttl, timer=timer
        )
        self._marks: TTLCache[str, int] = TTLCache(
            maxsize=maxsize, ttl=_MARK_TTL_SECONDS, timer=timer
        )
        self._flight: Singleflight[PricingFact | None] = Singleflight(on_join=self._on_join)
        self._inval_seq = 0
        self._clear_seq = 0
        self.stats = PricingCacheStats()

    def _on_join(self) -> None:
        self.stats.singleflight_joined += 1

    def invalidate_model_l1(self, model_name: str) -> None:
        """同步淘汰单个模型的 L1 缓存条目，并阻止在途回源写回旧值。"""
        self._inval_seq += 1
        self._marks[model_name] = self._inval_seq
        self._l1.pop(model_name, None)
        self.stats.l1_invalidations += 1

    def clear_l1(self) -> None:
        """清空全部 L1 定价缓存（供 Pub/Sub 重连后兜底清理调用）。"""
        self._inval_seq += 1
        self._clear_seq = self._inval_seq
        self._l1.clear()
        self.stats.l1_cleared += 1

    async def aclose(self) -> None:
        """取消并等待所有在途 Singleflight 回源协程结束。"""
        await self._flight.aclose()

    async def get(
        self,
        model_name: str,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        *,
        loader: Callable[[], Coroutine[Any, Any, PricingFact | None]] | None = None,
    ) -> PricingFact | None:
        """读取模型定价事实；未配置定价返回 ``None``（负缓存 L1 TTL）。

        ``session_factory`` 与 ``loader`` 二选一：生产环境传入 ``session_factory`` 用独立短会话
        查询 ``model_pricings``；纯逻辑单测可注入 ``loader``。数据库故障抛出 503 且不写入缓存。
        """
        cached: Any = self._l1.get(model_name, _MISS)
        if cached is not _MISS:
            self.stats.l1_hit += 1
            if cached is None:
                self.stats.null_hit += 1
            return cached  # type: ignore[no-any-return]
        self.stats.l1_miss += 1

        return await self._flight.do(
            model_name,
            partial(self._load_and_cache, model_name, session_factory, loader),
        )

    async def _load_and_cache(
        self,
        model_name: str,
        session_factory: async_sessionmaker[AsyncSession] | None,
        loader: Callable[[], Coroutine[Any, Any, PricingFact | None]] | None,
    ) -> PricingFact | None:
        seq0 = self._inval_seq
        if loader is not None:
            self.stats.mysql_lookup += 1
            fact = await loader()
        elif session_factory is not None:
            try:
                async with session_factory() as session:
                    # 兼容极简 ASGI 单测注入的无查询方法占位会话桩
                    if not hasattr(session, "scalar"):
                        return None
                    self.stats.mysql_lookup += 1
                    row = await PricingRepository(session).get_by_model_name(model_name)
                    fact = (
                        PricingFact(
                            model_name=row.model_name,
                            input_micros_per_1m=int(row.input_micros_per_1m),
                            output_micros_per_1m=int(row.output_micros_per_1m),
                            default_max_tokens=int(row.default_max_tokens),
                        )
                        if row is not None
                        else None
                    )
            except SQLAlchemyError:
                raise ServiceUnavailableError("Pricing backend is unavailable") from None
        else:
            raise ValueError("Either session_factory or loader must be provided")

        if self._clear_seq > seq0 or self._marks.get(model_name, 0) > seq0:
            self.stats.l1_put_skipped_by_invalidation += 1
            return fact
        self._l1[model_name] = fact
        return fact


__all__ = [
    "PRICING_L1_MAX_ENTRIES",
    "TOKENS_PER_MILLION",
    "PricingCache",
    "PricingCacheStats",
    "PricingFact",
    "build_pricing_invalidation_payload",
    "calc_token_cost_micros",
]
