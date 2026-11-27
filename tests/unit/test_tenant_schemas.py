"""租户/充值 Schema 校验单元测试（金额类型与范围、状态枚举、名称、并发上限、幂等键）。"""

from typing import Any

import pytest
from pydantic import ValidationError

from fluxgate.api.admin.schemas.tenants import (
    IDEMPOTENCY_KEY_PATTERN,
    MAX_CONCURRENCY_LIMIT,
    MAX_RECHARGE_MICROS,
    RechargeRequest,
    TenantCreate,
    TenantUpdate,
)
from fluxgate.storage.mysql.models import TenantStatus

pytestmark = pytest.mark.unit


class TestRechargeRequest:
    @pytest.mark.parametrize("amount", [1, 5_000_000, MAX_RECHARGE_MICROS])
    def test_valid_amounts(self, amount: int) -> None:
        assert RechargeRequest.model_validate({"amount_micros": amount}).amount_micros == amount

    @pytest.mark.parametrize(
        "amount",
        [
            0,
            -1,
            MAX_RECHARGE_MICROS + 1,
            2**63,
            True,
            False,
            1.0,
            1.5,
            "100",
            "1e3",
            None,
            [1],
            {"v": 1},
        ],
        ids=repr,
    )
    def test_invalid_amounts(self, amount: Any) -> None:
        with pytest.raises(ValidationError):
            RechargeRequest.model_validate({"amount_micros": amount})

    def test_missing_amount_and_extra_fields_rejected(self) -> None:
        with pytest.raises(ValidationError):
            RechargeRequest.model_validate({})
        with pytest.raises(ValidationError):
            RechargeRequest.model_validate({"amount_micros": 1, "balance_micros": 9})

    def test_json_float_and_string_amounts_rejected_in_json_mode(self) -> None:
        for raw in ('{"amount_micros": 1.0}', '{"amount_micros": "5"}', '{"amount_micros": true}'):
            with pytest.raises(ValidationError):
                RechargeRequest.model_validate_json(raw)


class TestTenantCreate:
    def test_defaults(self) -> None:
        body = TenantCreate.model_validate({"name": "acme"})
        assert body.name == "acme"
        assert body.concurrency_limit is None

    def test_name_is_stripped_and_length_bounded(self) -> None:
        assert TenantCreate.model_validate({"name": "  acme  "}).name == "acme"
        assert TenantCreate.model_validate({"name": "a" * 128}).name == "a" * 128
        for bad in ("", "   ", "a" * 129):
            with pytest.raises(ValidationError):
                TenantCreate.model_validate({"name": bad})

    @pytest.mark.parametrize("name", [None, 123, True, ["a"]], ids=repr)
    def test_name_must_be_string(self, name: Any) -> None:
        with pytest.raises(ValidationError):
            TenantCreate.model_validate({"name": name})

    @pytest.mark.parametrize("limit", [1, 10, MAX_CONCURRENCY_LIMIT])
    def test_valid_concurrency_limit(self, limit: int) -> None:
        body = TenantCreate.model_validate({"name": "a", "concurrency_limit": limit})
        assert body.concurrency_limit == limit

    @pytest.mark.parametrize(
        "limit",
        [0, -1, MAX_CONCURRENCY_LIMIT + 1, True, 1.5, "10"],
        ids=repr,
    )
    def test_invalid_concurrency_limit(self, limit: Any) -> None:
        with pytest.raises(ValidationError):
            TenantCreate.model_validate({"name": "a", "concurrency_limit": limit})

    def test_initial_balance_cannot_be_supplied(self) -> None:
        for field in ("balance_micros", "total_recharged_micros", "status", "version", "id"):
            with pytest.raises(ValidationError):
                TenantCreate.model_validate({"name": "a", field: 1})


class TestTenantUpdate:
    def test_valid_partial_updates(self) -> None:
        body = TenantUpdate.model_validate({"version": 3, "status": "suspended"})
        assert body.status is TenantStatus.SUSPENDED
        assert body.changes() == {"status": "suspended"}

        full = TenantUpdate.model_validate(
            {"version": 1, "name": " n ", "status": "active", "concurrency_limit": 5}
        )
        assert full.changes() == {"name": "n", "status": "active", "concurrency_limit": 5}

    def test_version_is_required_and_positive_int(self) -> None:
        with pytest.raises(ValidationError):
            TenantUpdate.model_validate({"name": "x"})
        for bad in (0, -1, True, 1.0, "1", None):
            with pytest.raises(ValidationError):
                TenantUpdate.model_validate({"version": bad, "name": "x"})

    def test_requires_at_least_one_change(self) -> None:
        with pytest.raises(ValidationError):
            TenantUpdate.model_validate({"version": 1})

    @pytest.mark.parametrize("field", ["name", "status", "concurrency_limit"])
    def test_explicit_null_rejected(self, field: str) -> None:
        with pytest.raises(ValidationError):
            TenantUpdate.model_validate({"version": 1, field: None})

    @pytest.mark.parametrize("status", ["deleted", "ACTIVE ", "", "banned", 1, True])
    def test_status_enum_is_enforced(self, status: Any) -> None:
        with pytest.raises(ValidationError):
            TenantUpdate.model_validate({"version": 1, "status": status})

    def test_balance_cannot_be_patched(self) -> None:
        with pytest.raises(ValidationError):
            TenantUpdate.model_validate({"version": 1, "name": "x", "balance_micros": 1})


class TestIdempotencyKeyPattern:
    @pytest.mark.parametrize("key", ["a", "abc-123_DEF:1.2", "k" * 128, "550e8400-e29b-41d4-a716"])
    def test_valid(self, key: str) -> None:
        import re

        assert re.fullmatch(IDEMPOTENCY_KEY_PATTERN, key)

    @pytest.mark.parametrize("key", ["", "a b", "a/b", "a\nb", "中文", "a;b", "a'b", "a%20b"])
    def test_invalid(self, key: str) -> None:
        import re

        assert not re.fullmatch(IDEMPOTENCY_KEY_PATTERN, key)
