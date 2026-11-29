"""异步账务消费落库与对账一致性读快照仓储（对应 DEV_SPEC 6.10.4 / 7.1 / 第 9 章强约束 2）。

加锁顺序与幂等设计（严格对齐 M1 充值事务，杜绝 InnoDB 死锁）：
1. 只读快速路径查询 ``quota_ledgers.uk_request_id``：若已存在则立即 ``ROLLBACK`` 释放快照并返回
   ``already_processed=True``，绝不触碰 ``tenants`` 行锁。
2. ``UPDATE tenants SET balance_micros = balance_micros - :amount WHERE id = :tid``：
   获取租户主键排他行锁（与 M1 充值锁序完全一致，同租户并发充值与消费串行化无死锁）；
   ``rowcount == 0`` 时立即 ``ROLLBACK`` 并抛 ``TenantNotFoundForBillingError``。
3. 同一事务内读取扣减后的 ``tenants.balance_micros``。
4. ``INSERT quota_ledgers(..., change_type='CONSUME', ...)``：
   若撞击 ``uk_request_id`` 唯一键（MySQL 1062），立即完整 ``ROLLBACK`` 撤销步骤 2 的 ``UPDATE``，
   返回 ``already_processed=True``；否则 ``COMMIT``。
"""

import contextlib
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from sqlalchemy import func, insert, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.storage.mysql.models import (
    LedgerChangeType,
    QuotaLedger,
    Tenant,
    TenantStatus,
    utcnow,
)

MYSQL_BIGINT_MAX = (1 << 63) - 1
MYSQL_BIGINT_MIN = -(1 << 63)
CONSUME_REQUEST_ID_PREFIX = "consume:"
MAX_LEDGER_REQUEST_ID_LEN = 191

_MYSQL_ER_DUP_ENTRY = 1062
_MYSQL_OUT_OF_RANGE_CODES = frozenset({1690, 1264})
_IN_QUERY_CHUNK_SIZE = 500


class UnrecoverableBillingError(Exception):
    """不可通过重试恢复的账务处理异常基类（消费者捕获后直接路由至 DLQ 并 XACK）。"""

    reason_code: str = "unrecoverable_billing_error"

    def __init__(self, message: str, *, reason_code: str | None = None) -> None:
        super().__init__(message)
        if reason_code is not None:
            self.reason_code = reason_code


class TenantNotFoundForBillingError(UnrecoverableBillingError):
    """账务消息指向的租户在 MySQL ``tenants`` 表中不存在。"""

    reason_code = "tenant_not_found"

    def __init__(self, *, tenant_id: int, request_id: str) -> None:
        self.tenant_id = tenant_id
        self.request_id = request_id
        super().__init__(f"Tenant {tenant_id} not found for billing request_id={request_id!r}")


class BillingOutOfRangeError(UnrecoverableBillingError):
    """账务字段非法或扣减后触发 MySQL BIGINT 越界（1690 / 1264）。"""

    reason_code = "billing_out_of_range"


@dataclass(frozen=True, slots=True)
class ConsumeSinkResult:
    """单笔消费账务落库结果。"""

    request_id: str
    tenant_id: int
    amount_micros: int
    already_processed: bool
    ledger_id: int | None = None
    balance_after_micros: int | None = None


@dataclass(frozen=True, slots=True)
class TenantReconcileSnapshot:
    """单次 ``REPEATABLE READ`` 只读事务采集的租户对账真相源快照。"""

    tenant_id: int
    mysql_balance_micros: int
    max_recharge_id: int
    persisted_request_ids: frozenset[str]


def _mysql_error_code(exc: DBAPIError) -> object:
    args = getattr(exc.orig, "args", ())
    return args[0] if args else None


def _is_duplicate_request_id(exc: IntegrityError) -> bool:
    return _mysql_error_code(exc) == _MYSQL_ER_DUP_ENTRY and "uk_request_id" in str(exc.orig)


def _validate_consume_inputs(*, request_id: str, tenant_id: int, amount_micros: int) -> None:
    if (
        not isinstance(request_id, str)
        or not request_id.startswith(CONSUME_REQUEST_ID_PREFIX)
        or len(request_id) <= len(CONSUME_REQUEST_ID_PREFIX)
        or len(request_id) > MAX_LEDGER_REQUEST_ID_LEN
        or "\x00" in request_id
    ):
        raise BillingOutOfRangeError(
            f"Invalid consume request_id: {request_id!r}",
            reason_code="invalid_request_id",
        )
    if isinstance(tenant_id, bool) or tenant_id <= 0 or tenant_id > MYSQL_BIGINT_MAX:
        raise BillingOutOfRangeError(
            f"tenant_id out of valid BIGINT range: {tenant_id!r}",
            reason_code="invalid_tenant_id",
        )
    if isinstance(amount_micros, bool) or amount_micros <= 0 or amount_micros > MYSQL_BIGINT_MAX:
        raise BillingOutOfRangeError(
            f"amount_micros out of valid positive BIGINT range: {amount_micros!r}",
            reason_code="invalid_amount_micros",
        )


class BillingSinkRepository:
    """异步账务消费幂等落库与对账 ``REPEATABLE READ`` 快照仓储。"""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def _safe_rollback(self) -> None:
        if self.session.in_transaction():
            with contextlib.suppress(Exception):
                await self.session.rollback()

    async def apply_consume(
        self,
        *,
        request_id: str,
        tenant_id: int,
        amount_micros: int,
        created_at: datetime | None = None,
    ) -> ConsumeSinkResult:
        """幂等执行单笔消费扣款与 ``CONSUME`` 流水落库（强约束 2 锁序）。"""
        _validate_consume_inputs(
            request_id=request_id,
            tenant_id=tenant_id,
            amount_micros=amount_micros,
        )

        try:
            # 1) 快速只读路径：已存在同 request_id 流水则立即释放只读快照并返回已处理
            existing_id = await self.session.scalar(
                select(QuotaLedger.id).where(QuotaLedger.request_id == request_id)
            )
            if existing_id is not None:
                await self.session.rollback()
                return ConsumeSinkResult(
                    request_id=request_id,
                    tenant_id=tenant_id,
                    amount_micros=amount_micros,
                    already_processed=True,
                    ledger_id=int(existing_id),
                )

            # 2) 原子增量扣减 tenants.balance_micros（排他行锁，与 M1 充值加锁顺序一致）
            upd_stmt = (
                update(Tenant)
                .where(Tenant.id == tenant_id)
                .values(balance_micros=Tenant.balance_micros - amount_micros)
                .execution_options(synchronize_session=False)
            )
            try:
                upd_result = cast(CursorResult[Any], await self.session.execute(upd_stmt))
            except (DataError, OperationalError) as exc:
                await self.session.rollback()
                if _mysql_error_code(exc) in _MYSQL_OUT_OF_RANGE_CODES:
                    raise BillingOutOfRangeError(
                        f"Tenant {tenant_id} balance deduction triggered BIGINT overflow/underflow"
                    ) from exc
                raise

            if upd_result.rowcount == 0:
                await self.session.rollback()
                raise TenantNotFoundForBillingError(tenant_id=tenant_id, request_id=request_id)

            # 3) 同事务读取扣减后的余额（行锁持有期间一定可读到本事务写入的最新值）
            new_balance_raw = await self.session.scalar(
                select(Tenant.balance_micros).where(Tenant.id == tenant_id)
            )
            if new_balance_raw is None:  # pragma: no cover
                await self.session.rollback()
                raise TenantNotFoundForBillingError(tenant_id=tenant_id, request_id=request_id)
            new_balance = int(new_balance_raw)

            # 4) 写入 CONSUME 流水；5) 若撞 uk_request_id 则立即完整回滚撤销刚才的 UPDATE
            ledger_ts = created_at if created_at is not None else utcnow()
            ins_stmt = insert(QuotaLedger).values(
                request_id=request_id,
                tenant_id=tenant_id,
                change_type=LedgerChangeType.CONSUME.value,
                amount_micros=amount_micros,
                balance_after_micros=new_balance,
                created_at=ledger_ts,
            )
            try:
                ins_result = cast(CursorResult[Any], await self.session.execute(ins_stmt))
            except IntegrityError as exc:
                await self.session.rollback()
                if _is_duplicate_request_id(exc):
                    return ConsumeSinkResult(
                        request_id=request_id,
                        tenant_id=tenant_id,
                        amount_micros=amount_micros,
                        already_processed=True,
                    )
                raise
            except (DataError, OperationalError) as exc:
                await self.session.rollback()
                if _mysql_error_code(exc) in _MYSQL_OUT_OF_RANGE_CODES:
                    raise BillingOutOfRangeError(
                        f"QuotaLedger insert triggered BIGINT out of range for {request_id!r}"
                    ) from exc
                raise

            primary_key = ins_result.inserted_primary_key
            ledger_id = int(primary_key[0]) if primary_key else None
            await self.session.commit()
            return ConsumeSinkResult(
                request_id=request_id,
                tenant_id=tenant_id,
                amount_micros=amount_micros,
                already_processed=False,
                ledger_id=ledger_id,
                balance_after_micros=new_balance,
            )
        except BaseException:
            await self._safe_rollback()
            raise

    async def _query_persisted_request_ids(
        self,
        stream_request_ids: Collection[str],
    ) -> frozenset[str]:
        unique_ids = [rid for rid in dict.fromkeys(stream_request_ids) if rid]
        if not unique_ids:
            return frozenset()
        persisted: set[str] = set()
        for idx in range(0, len(unique_ids), _IN_QUERY_CHUNK_SIZE):
            chunk = unique_ids[idx : idx + _IN_QUERY_CHUNK_SIZE]
            rows = (
                await self.session.scalars(
                    select(QuotaLedger.request_id).where(QuotaLedger.request_id.in_(chunk))
                )
            ).all()
            persisted.update(rows)
        return frozenset(persisted)

    async def fetch_tenant_reconcile_snapshot(
        self,
        tenant_id: int,
        stream_request_ids: Collection[str] = (),
    ) -> TenantReconcileSnapshot | None:
        """在单次 ``REPEATABLE READ`` 只读事务中读取指定租户余额、充值最大流水 ID 与已落库消费集合。

        查询结束立即 ``rollback()`` 释放一致性读视图与底层连接；租户不存在返回 ``None``。
        """
        await self._safe_rollback()
        await self.session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        try:
            balance_raw = await self.session.scalar(
                select(Tenant.balance_micros).where(Tenant.id == tenant_id)
            )
            if balance_raw is None:
                return None

            max_recharge_raw = await self.session.scalar(
                select(func.coalesce(func.max(QuotaLedger.id), 0)).where(
                    QuotaLedger.tenant_id == tenant_id,
                    QuotaLedger.change_type == LedgerChangeType.RECHARGE.value,
                )
            )
            persisted = await self._query_persisted_request_ids(stream_request_ids)
            return TenantReconcileSnapshot(
                tenant_id=tenant_id,
                mysql_balance_micros=int(balance_raw),
                max_recharge_id=int(max_recharge_raw or 0),
                persisted_request_ids=persisted,
            )
        finally:
            await self._safe_rollback()

    async def list_active_funded_tenant_ids(self) -> set[int]:
        """查询 MySQL 中处于启用状态且存在正余额或历史充值记录的活跃租户 ID 集合。"""
        await self._safe_rollback()
        try:
            rows = (
                await self.session.scalars(
                    select(Tenant.id).where(
                        Tenant.status == TenantStatus.ACTIVE.value,
                        (Tenant.balance_micros > 0) | (Tenant.total_recharged_micros > 0),
                    )
                )
            ).all()
            return {int(tid) for tid in rows if int(tid) > 0}
        finally:
            await self._safe_rollback()

    async def fetch_tenants_reconcile_snapshots(
        self,
        tenant_ids: Collection[int],
        stream_request_ids: Collection[str] = (),
        *,
        include_recharge_watermarks: bool = True,
        discover_funded_active_tenants: bool = False,
    ) -> dict[int, TenantReconcileSnapshot]:
        """在单次 ``REPEATABLE READ`` 只读事务中批量读取多租户对账快照，结束立即 ``rollback()``。

        - ``include_recharge_watermarks=False`` 时免去 ``MAX(id)`` 充值水位聚合查询，
          供 ``Reconciler`` 阶段 2 对健康租户快速初筛；仅漂移租户再单独读取精确水位。
        - ``discover_funded_active_tenants=True`` 时在同一快照内一并发现 MySQL 有正余额或
          充值历史的活跃租户（即使其 Redis 余额键已被驱逐且无在途/未裁剪 Stream）。
        """
        unique_tids = [tid for tid in dict.fromkeys(tenant_ids) if tid > 0]
        if not unique_tids and not discover_funded_active_tenants:
            return {}

        await self._safe_rollback()
        await self.session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        try:
            balances: dict[int, int] = {}
            if discover_funded_active_tenants:
                funded_rows = (
                    await self.session.execute(
                        select(Tenant.id, Tenant.balance_micros).where(
                            Tenant.status == TenantStatus.ACTIVE.value,
                            (Tenant.balance_micros > 0) | (Tenant.total_recharged_micros > 0),
                        )
                    )
                ).all()
                for tid, bal in funded_rows:
                    balances[int(tid)] = int(bal)

            missing_tids = [tid for tid in unique_tids if tid not in balances]
            for idx in range(0, len(missing_tids), _IN_QUERY_CHUNK_SIZE):
                chunk = missing_tids[idx : idx + _IN_QUERY_CHUNK_SIZE]
                tenant_rows = (
                    await self.session.execute(
                        select(Tenant.id, Tenant.balance_micros).where(Tenant.id.in_(chunk))
                    )
                ).all()
                for tid, bal in tenant_rows:
                    balances[int(tid)] = int(bal)

            if not balances:
                return {}

            recharge_watermarks: dict[int, int] = {}
            if include_recharge_watermarks:
                existing_tids = list(balances.keys())
                for idx in range(0, len(existing_tids), _IN_QUERY_CHUNK_SIZE):
                    chunk = existing_tids[idx : idx + _IN_QUERY_CHUNK_SIZE]
                    wm_rows = (
                        await self.session.execute(
                            select(
                                QuotaLedger.tenant_id,
                                func.coalesce(func.max(QuotaLedger.id), 0),
                            )
                            .where(
                                QuotaLedger.tenant_id.in_(chunk),
                                QuotaLedger.change_type == LedgerChangeType.RECHARGE.value,
                            )
                            .group_by(QuotaLedger.tenant_id)
                        )
                    ).all()
                    for tid, max_id in wm_rows:
                        recharge_watermarks[int(tid)] = int(max_id or 0)

            persisted = await self._query_persisted_request_ids(stream_request_ids)
            return {
                tid: TenantReconcileSnapshot(
                    tenant_id=tid,
                    mysql_balance_micros=bal,
                    max_recharge_id=recharge_watermarks.get(tid, 0),
                    persisted_request_ids=persisted,
                )
                for tid, bal in balances.items()
            }
        finally:
            await self._safe_rollback()


__all__ = [
    "CONSUME_REQUEST_ID_PREFIX",
    "MAX_LEDGER_REQUEST_ID_LEN",
    "MYSQL_BIGINT_MAX",
    "MYSQL_BIGINT_MIN",
    "BillingOutOfRangeError",
    "BillingSinkRepository",
    "ConsumeSinkResult",
    "TenantNotFoundForBillingError",
    "TenantReconcileSnapshot",
    "UnrecoverableBillingError",
]
