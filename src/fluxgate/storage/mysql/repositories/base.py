"""通用异步仓储基类与游标分页辅助函数（对应 DEV_SPEC 第 6.6、6.6.1 章）。

游标分页约定：
- 查询形态统一为 ``WHERE id < cursor ORDER BY id DESC LIMIT limit + 1``。
- 若返回结果数为 ``limit + 1``，截取前 ``limit`` 条作为当前页 ``items``，
  并以最后一条记录的 ``id`` 作为 ``next_cursor``；否则 ``next_cursor = None``。
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy import ColumnElement, Select, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from fluxgate.errors import ValidationFailedError
from fluxgate.storage.mysql.models import Base

DEFAULT_PAGE_LIMIT = 20
MAX_PAGE_LIMIT = 100


@dataclass(slots=True, frozen=True)
class CursorPage[T]:
    """游标分页结果容器。"""

    items: list[T]
    next_cursor: int | None
    has_more: bool


def _validate_pagination_params(
    *,
    limit: int,
    cursor: int | None,
    max_limit: int = MAX_PAGE_LIMIT,
) -> None:
    if limit < 1 or limit > max_limit:
        raise ValidationFailedError(
            f"limit must be between 1 and {max_limit}",
            param="limit",
        )
    if cursor is not None and cursor < 1:
        raise ValidationFailedError(
            "cursor must be a positive integer",
            param="cursor",
        )


def apply_cursor_pagination[RowT](
    stmt: Select[RowT],
    id_column: InstrumentedAttribute[int] | ColumnElement[int],
    *,
    limit: int = DEFAULT_PAGE_LIMIT,
    cursor: int | None = None,
    max_limit: int = MAX_PAGE_LIMIT,
) -> Select[RowT]:
    """为 SELECT 语句附加 ``WHERE id < cursor ORDER BY id DESC LIMIT limit + 1`` 子句。"""
    _validate_pagination_params(limit=limit, cursor=cursor, max_limit=max_limit)
    if cursor is not None:
        stmt = stmt.where(id_column < cursor)
    return stmt.order_by(id_column.desc()).limit(limit + 1)


def build_cursor_page[T](
    rows: Sequence[T],
    *,
    limit: int = DEFAULT_PAGE_LIMIT,
    get_id: Callable[[T], int] | None = None,
    max_limit: int = MAX_PAGE_LIMIT,
) -> CursorPage[T]:
    """根据 ``LIMIT limit + 1`` 查询得到的记录序列切片并计算 ``next_cursor``。"""
    _validate_pagination_params(limit=limit, cursor=None, max_limit=max_limit)
    id_getter: Callable[[T], int] = (
        get_id if get_id is not None else lambda item: int(cast(Any, item).id)
    )
    has_more = len(rows) > limit
    page_items = list(rows[:limit]) if has_more else list(rows)
    next_cursor = id_getter(page_items[-1]) if has_more and page_items else None
    return CursorPage(items=page_items, next_cursor=next_cursor, has_more=has_more)


async def paginate_by_cursor[ModelT](
    session: AsyncSession,
    stmt: Select[ModelT],
    id_column: InstrumentedAttribute[int] | ColumnElement[int],
    *,
    limit: int = DEFAULT_PAGE_LIMIT,
    cursor: int | None = None,
    get_id: Callable[[ModelT], int] | None = None,
    max_limit: int = MAX_PAGE_LIMIT,
) -> CursorPage[ModelT]:
    """在异步会话上执行游标分页查询并返回 CursorPage。"""
    paginated_stmt = apply_cursor_pagination(
        stmt,
        id_column,
        limit=limit,
        cursor=cursor,
        max_limit=max_limit,
    )
    rows = (await session.scalars(paginated_stmt)).all()
    return build_cursor_page(rows, limit=limit, get_id=get_id, max_limit=max_limit)


class BaseRepository[ModelT: Base]:
    """通用 ORM 异步仓储基类，封装按主键查询、写入与游标分页。"""

    def __init__(self, session: AsyncSession, model: type[ModelT]) -> None:
        self.session = session
        self.model = model

    async def get_by_id(self, entity_id: int) -> ModelT | None:
        """按整型主键查询单条记录。"""
        return await self.session.get(self.model, entity_id)

    async def add(self, instance: ModelT, *, flush: bool = True) -> ModelT:
        """将实体加入当前会话；默认执行 flush 以获取自增主键但不自动 commit。"""
        self.session.add(instance)
        if flush:
            await self.session.flush()
        return instance

    async def list_by_cursor(
        self,
        *,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: int | None = None,
        stmt: Select[ModelT] | None = None,
        max_limit: int = MAX_PAGE_LIMIT,
    ) -> CursorPage[ModelT]:
        """按模型 ``id`` 降序执行游标分页。"""
        base_stmt: Select[ModelT] = stmt if stmt is not None else select(self.model)
        id_col = cast(InstrumentedAttribute[int], cast(Any, self.model).id)
        return await paginate_by_cursor(
            self.session,
            base_stmt,
            id_col,
            limit=limit,
            cursor=cursor,
            max_limit=max_limit,
        )
