"""资金流水仓储与充值幂等事务（对应 DEV_SPEC 6.3 第 8 条 / 6.6.1 / 7.1）。

充值幂等设计（并发下绝不重复入账）::

    request_id = recharge:{tenant_id}:{Idempotency-Key}      # quota_ledgers.uk_request_id 唯一键

    BEGIN
      [可选快速路径] SELECT ledger WHERE request_id=?  → 已存在则直接重放/冲突，不碰租户行
      UPDATE tenants SET balance += a, total_recharged += a WHERE id=?
                                        -- 排他行锁，串行化同租户充值
      SELECT balance                    -- 读到自己写入的新余额
      INSERT quota_ledgers(RECHARGE, a, balance_after, request_id)
                                        -- 唯一键兜底
    COMMIT

    若 INSERT 触发 uk_request_id 冲突（并发同键，已有别的事务先提交）：
      整个事务 ROLLBACK（撤销本次 UPDATE，余额不被重复增加）
      → 在【新事务】中重新查询已存在的 ledger（同一 RR 快照可能看不到对方刚提交的行，必须新事务）
      → 金额相同：重放（同一 ledger id 与首次 balance_after）；金额不同：409 idempotency_conflict

正确性只依赖 MySQL 唯一键 + 事务回滚；“快速路径”仅是优化，竞态下即便未命中也安全。
"""

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from sqlalchemy import insert, select
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.errors import (
    ConflictError,
    NotFoundError,
    ServiceUnavailableError,
    ValidationFailedError,
)
from fluxgate.storage.mysql.models import LedgerChangeType, QuotaLedger, utcnow
from fluxgate.storage.mysql.repositories.base import (
    DEFAULT_PAGE_LIMIT,
    BaseRepository,
    CursorPage,
)
from fluxgate.storage.mysql.repositories.tenants import TenantRepository

logger = logging.getLogger(__name__)

_MYSQL_ER_DUP_ENTRY = 1062
# 1690: BIGINT value is out of range（asyncmy 将其报告为 OperationalError）；1264: 列值越界
_MYSQL_OUT_OF_RANGE_CODES = frozenset({1690, 1264})
_MAX_RECHARGE_ATTEMPTS = 3
IDEMPOTENCY_CONFLICT_CODE = "idempotency_conflict"


def build_recharge_request_id(tenant_id: int, idempotency_key: str) -> str:
    """充值流水的幂等 request_id：``recharge:{tenant_id}:{Idempotency-Key}``。"""
    return f"recharge:{tenant_id}:{idempotency_key}"


@dataclass(frozen=True, slots=True)
class RechargeResult:
    """充值结果（首次入账与重放返回完全相同的数据，仅 ``replayed`` 不同）。"""

    ledger_id: int
    tenant_id: int
    request_id: str
    amount_micros: int
    balance_after_micros: int
    created_at: datetime
    replayed: bool


class _DuplicateRequestIdError(Exception):
    """INSERT quota_ledgers 触发 uk_request_id 唯一键冲突（事务已回滚）。"""


def _mysql_error_code(exc: DBAPIError) -> object:
    args = getattr(exc.orig, "args", ())
    return args[0] if args else None


def _is_duplicate_request_id(exc: IntegrityError) -> bool:
    return _mysql_error_code(exc) == _MYSQL_ER_DUP_ENTRY and "uk_request_id" in str(exc.orig)


def _to_result(ledger: QuotaLedger, *, replayed: bool) -> RechargeResult:
    return RechargeResult(
        ledger_id=ledger.id,
        tenant_id=ledger.tenant_id,
        request_id=ledger.request_id,
        amount_micros=ledger.amount_micros,
        balance_after_micros=ledger.balance_after_micros,
        created_at=ledger.created_at,
        replayed=replayed,
    )


class LedgerRepository(BaseRepository[QuotaLedger]):
    """``quota_ledgers`` 仓储（只追加，支持充值幂等写入与游标分页查询）。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, QuotaLedger)
        self.tenants = TenantRepository(session)

    async def list_page(
        self,
        *,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: int | None = None,
        tenant_id: int | None = None,
        change_type: LedgerChangeType | None = None,
    ) -> CursorPage[QuotaLedger]:
        """按 ``id`` 降序游标分页查询流水（``WHERE id < cursor ORDER BY id DESC LIMIT n+1``）。"""
        stmt = select(QuotaLedger)
        if tenant_id is not None:
            stmt = stmt.where(QuotaLedger.tenant_id == tenant_id)
        if change_type is not None:
            stmt = stmt.where(QuotaLedger.change_type == change_type.value)
        return await self.list_by_cursor(limit=limit, cursor=cursor, stmt=stmt)

    async def get_by_request_id(self, request_id: str) -> QuotaLedger | None:
        """按幂等 request_id 读取流水（绕过 identity map）。"""
        stmt = (
            select(QuotaLedger)
            .where(QuotaLedger.request_id == request_id)
            .execution_options(populate_existing=True)
        )
        return (await self.session.scalars(stmt)).one_or_none()

    async def _insert_recharge_ledger(
        self,
        *,
        request_id: str,
        tenant_id: int,
        amount_micros: int,
        balance_after_micros: int,
        created_at: datetime,
    ) -> int:
        stmt = insert(QuotaLedger).values(
            request_id=request_id,
            tenant_id=tenant_id,
            change_type=LedgerChangeType.RECHARGE.value,
            amount_micros=amount_micros,
            balance_after_micros=balance_after_micros,
            created_at=created_at,
        )
        result = cast(CursorResult[Any], await self.session.execute(stmt))
        primary_key = result.inserted_primary_key
        if primary_key is None:  # pragma: no cover - INSERT 一定返回自增主键
            raise RuntimeError("quota_ledgers INSERT returned no primary key")
        return int(primary_key[0])

    @staticmethod
    def _resolve_existing(
        existing: QuotaLedger,
        *,
        tenant_id: int,
        amount_micros: int,
    ) -> RechargeResult:
        """已存在同键流水：金额相同 → 重放；金额不同 → 409 idempotency_conflict。"""
        if (
            existing.tenant_id != tenant_id
            or existing.change_type != LedgerChangeType.RECHARGE.value
            or existing.amount_micros != amount_micros
        ):
            raise ConflictError(
                "Idempotency-Key was already used with a different request",
                code=IDEMPOTENCY_CONFLICT_CODE,
                param="Idempotency-Key",
            )
        return _to_result(existing, replayed=True)

    async def _recharge_once(
        self,
        *,
        tenant_id: int,
        amount_micros: int,
        request_id: str,
    ) -> RechargeResult:
        """单次充值事务尝试；唯一键冲突时回滚整个事务并抛 ``_DuplicateRequestIdError``。"""
        try:
            new_balance = await self.tenants.add_recharge(tenant_id, amount_micros)
        except (DataError, OperationalError) as exc:
            if _mysql_error_code(exc) not in _MYSQL_OUT_OF_RANGE_CODES:
                raise
            await self.session.rollback()
            raise ValidationFailedError(
                "Recharge would overflow the tenant balance",
                code="balance_overflow",
                param="amount_micros",
            ) from exc
        if new_balance is None:
            await self.session.rollback()
            raise NotFoundError(f"Tenant {tenant_id} not found", param="tenant_id")

        created_at = utcnow()
        try:
            ledger_id = await self._insert_recharge_ledger(
                request_id=request_id,
                tenant_id=tenant_id,
                amount_micros=amount_micros,
                balance_after_micros=new_balance,
                created_at=created_at,
            )
        except IntegrityError as exc:
            # 回滚整个事务（含上面的 UPDATE），确保重复请求不会让余额二次增加
            await self.session.rollback()
            if _is_duplicate_request_id(exc):
                raise _DuplicateRequestIdError from exc
            raise

        await self.session.commit()
        return RechargeResult(
            ledger_id=ledger_id,
            tenant_id=tenant_id,
            request_id=request_id,
            amount_micros=amount_micros,
            balance_after_micros=new_balance,
            created_at=created_at,
            replayed=False,
        )

    async def recharge(
        self,
        *,
        tenant_id: int,
        amount_micros: int,
        idempotency_key: str,
    ) -> RechargeResult:
        """幂等充值。返回 ``replayed=False`` 表示本次是首次入账（调用方才可同步 Redis）。

        Raises:
            NotFoundError: 租户不存在（404，事务已回滚，无任何写入）。
            ConflictError: 同键但金额不同（409 ``idempotency_conflict``）。
        """
        request_id = build_recharge_request_id(tenant_id, idempotency_key)

        for _attempt in range(_MAX_RECHARGE_ATTEMPTS):
            # 快速路径（纯优化）：已有同键流水则无需触碰租户行锁
            existing = await self.get_by_request_id(request_id)
            if existing is not None:
                # 先提取为纯值对象再回滚：rollback 会使 ORM 实例过期，之后访问属性会触发
                # 异步环境下非法的同步懒加载（MissingGreenlet）。
                try:
                    return self._resolve_existing(
                        existing,
                        tenant_id=tenant_id,
                        amount_micros=amount_micros,
                    )
                finally:
                    await self.session.rollback()  # 结束只读事务，释放快照
            try:
                return await self._recharge_once(
                    tenant_id=tenant_id,
                    amount_micros=amount_micros,
                    request_id=request_id,
                )
            except _DuplicateRequestIdError:
                # 事务已回滚；下一轮循环在全新事务中读取对方已提交的流水并重放/冲突
                logger.info("Recharge lost idempotency race; replaying: tenant_id=%s", tenant_id)
                continue

        raise ServiceUnavailableError("Recharge could not be completed, please retry")
