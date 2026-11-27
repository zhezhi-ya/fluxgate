"""游标分页辅助函数与依赖注入异常回滚单元测试。"""

from dataclasses import dataclass
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import mysql

from fluxgate.api.deps import get_db_session
from fluxgate.errors import ValidationFailedError
from fluxgate.storage.mysql.models import Tenant
from fluxgate.storage.mysql.repositories.base import (
    CursorPage,
    apply_cursor_pagination,
    build_cursor_page,
)

pytestmark = pytest.mark.unit


@dataclass
class _DummyItem:
    id: int
    label: str


def test_apply_cursor_pagination_sql_without_and_with_cursor() -> None:
    """验证生成 SQL 包含 WHERE id < cursor、ORDER BY id DESC 与 LIMIT n+1。"""
    base_stmt = select(Tenant)

    first_page_stmt = apply_cursor_pagination(base_stmt, Tenant.id, limit=5, cursor=None)
    compiled_first = str(
        first_page_stmt.compile(
            dialect=mysql.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    )
    assert "WHERE" not in compiled_first
    assert "ORDER BY tenants.id DESC" in compiled_first
    assert "LIMIT 6" in compiled_first

    next_page_stmt = apply_cursor_pagination(base_stmt, Tenant.id, limit=5, cursor=100)
    compiled_next = str(
        next_page_stmt.compile(
            dialect=mysql.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    )
    assert "WHERE tenants.id < 100" in compiled_next
    assert "ORDER BY tenants.id DESC" in compiled_next
    assert "LIMIT 6" in compiled_next


def test_build_cursor_page_slicing_and_next_cursor() -> None:
    """返回 n+1 条时截取前 n 条并取末尾 id 为 next_cursor；不足时为 None。"""
    rows_has_more = [
        _DummyItem(id=50, label="a"),
        _DummyItem(id=45, label="b"),
        _DummyItem(id=40, label="c"),
        _DummyItem(id=35, label="d"),
    ]
    page1 = build_cursor_page(rows_has_more, limit=3)
    assert [item.id for item in page1.items] == [50, 45, 40]
    assert page1.has_more is True
    assert page1.next_cursor == 40

    rows_exact = [
        _DummyItem(id=35, label="d"),
        _DummyItem(id=30, label="e"),
        _DummyItem(id=20, label="f"),
    ]
    page2 = build_cursor_page(rows_exact, limit=3)
    assert [item.id for item in page2.items] == [35, 30, 20]
    assert page2.has_more is False
    assert page2.next_cursor is None

    empty_page: CursorPage[_DummyItem] = build_cursor_page([], limit=3)
    assert empty_page.items == []
    assert empty_page.has_more is False
    assert empty_page.next_cursor is None


@pytest.mark.parametrize(
    ("limit", "cursor", "expected_param"),
    [
        (0, None, "limit"),
        (-1, None, "limit"),
        (101, None, "limit"),
        (10, 0, "cursor"),
        (10, -5, "cursor"),
    ],
)
def test_cursor_pagination_rejects_invalid_limit_or_cursor(
    limit: int,
    cursor: int | None,
    expected_param: str,
) -> None:
    """非法 limit 或非正整数 cursor 应抛出 ValidationFailedError。"""
    with pytest.raises(ValidationFailedError) as exc_info:
        apply_cursor_pagination(select(Tenant), Tenant.id, limit=limit, cursor=cursor)
    assert exc_info.value.param == expected_param


async def test_get_db_session_rolls_back_on_exception() -> None:
    """请求处理过程抛出异常时，get_db_session 必须执行 rollback 并继续向上抛出异常。"""
    mock_session = AsyncMock()
    session_cm = AsyncMock()
    session_cm.__aenter__.return_value = mock_session
    session_cm.__aexit__.return_value = False

    fake_sessionmaker = MagicMock(return_value=session_cm)
    fake_request = MagicMock()
    fake_request.app.state.mysql_sessionmaker = fake_sessionmaker

    gen = get_db_session(fake_request)
    yielded = await anext(gen)
    assert yielded is mock_session

    with pytest.raises(ValueError, match="simulated failure"):
        await gen.athrow(ValueError("simulated failure"))

    mock_session.rollback.assert_awaited_once()
