"""管理端 API Key / 渠道 / 定价 Schema 校验边界单元测试。"""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError

from fluxgate.api.admin.schemas.api_keys import (
    MAX_KEY_NAME_LENGTH,
    MAX_RPM_LIMIT,
    MAX_TPM_LIMIT,
    ApiKeyCreateRequest,
    ApiKeyUpdateRequest,
)
from fluxgate.api.admin.schemas.channels import (
    MAX_PRIORITY,
    MAX_TIMEOUT_MS,
    MAX_WEIGHT,
    ChannelCreateRequest,
    ChannelModelItemRequest,
    ChannelUpdateRequest,
    ProviderType,
)
from fluxgate.api.admin.schemas.pricing import (
    MAX_DEFAULT_MAX_TOKENS,
    MAX_MICROS_PER_1M,
    MAX_MODEL_NAME_LENGTH,
    PricingUpsertRequest,
    validate_pricing_model_name,
)
from fluxgate.errors import ValidationFailedError

pytestmark = pytest.mark.unit


# ============================================================================
# 1. API Key Schema 边界测试
# ============================================================================


def test_api_key_create_schema_valid_and_future_utc_normalization() -> None:
    """合法参数与带时区偏移的未来时间应归一化为 UTC。"""
    future_plus8 = (datetime.now(UTC) + timedelta(days=7)).isoformat().replace("+00:00", "+08:00")
    # 保证换算到 UTC 后仍在未来（+30 天稳妥大于 8 小时偏移）
    future_iso = (datetime.now(UTC) + timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%S+08:00")
    _ = future_plus8

    req = ApiKeyCreateRequest.model_validate(
        {
            "name": "  prod-service-key  ",
            "rpm_limit": 120,
            "tpm_limit": 500_000,
            "expires_at": future_iso,
        }
    )
    assert req.name == "prod-service-key"
    assert req.rpm_limit == 120
    assert req.tpm_limit == 500_000
    assert req.expires_at is not None
    assert req.expires_at.tzinfo == UTC


@pytest.mark.parametrize(
    "invalid_payload",
    [
        {"name": "", "rpm_limit": 10, "tpm_limit": 100},
        {"name": "   ", "rpm_limit": 10, "tpm_limit": 100},
        {"name": "x" * (MAX_KEY_NAME_LENGTH + 1), "rpm_limit": 10, "tpm_limit": 100},
        {"name": "k", "rpm_limit": 0, "tpm_limit": 100},
        {"name": "k", "rpm_limit": -5, "tpm_limit": 100},
        {"name": "k", "rpm_limit": MAX_RPM_LIMIT + 1, "tpm_limit": 100},
        {"name": "k", "rpm_limit": True, "tpm_limit": 100},
        {"name": "k", "rpm_limit": 10.5, "tpm_limit": 100},
        {"name": "k", "rpm_limit": 10, "tpm_limit": 0},
        {"name": "k", "rpm_limit": 10, "tpm_limit": MAX_TPM_LIMIT + 1},
        {"name": "k", "rpm_limit": 10, "tpm_limit": False},
        # 过去的 UTC 时间
        {
            "name": "k",
            "rpm_limit": 10,
            "tpm_limit": 100,
            "expires_at": (datetime.now(UTC) - timedelta(seconds=10)).isoformat(),
        },
        # 无时区 naive ISO 时间
        {
            "name": "k",
            "rpm_limit": 10,
            "tpm_limit": 100,
            "expires_at": "2099-01-01T00:00:00",
        },
        # 数字时间戳拒绝
        {
            "name": "k",
            "rpm_limit": 10,
            "tpm_limit": 100,
            "expires_at": 4102444800,
        },
        # 未知多余字段拒绝
        {"name": "k", "rpm_limit": 10, "tpm_limit": 100, "is_active": False},
    ],
)
def test_api_key_create_schema_rejects_invalid_boundaries(
    invalid_payload: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        ApiKeyCreateRequest.model_validate(invalid_payload)


def test_api_key_update_schema_allows_clearing_expires_at_and_rejects_empty_or_nulls() -> None:
    """PATCH 支持显式 expires_at=None 清除过期时间，但拒绝空对象或非空字段传 None。"""
    clear_exp = ApiKeyUpdateRequest.model_validate({"expires_at": None})
    assert "expires_at" in clear_exp.model_fields_set
    assert clear_exp.expires_at is None

    with pytest.raises(ValidationError):
        ApiKeyUpdateRequest.model_validate({})

    for bad_null_field in ("name", "rpm_limit", "tpm_limit"):
        with pytest.raises(ValidationError):
            ApiKeyUpdateRequest.model_validate({bad_null_field: None})


# ============================================================================
# 2. Channel & ChannelModel Schema 边界测试
# ============================================================================


@pytest.mark.parametrize(
    ("raw_url", "expected_url"),
    [
        ("https://api.openai.com/v1/", "https://api.openai.com/v1"),
        ("https://api.openai.com///", "https://api.openai.com"),
        ("HTTP://127.0.0.1:18001/v1///", "http://127.0.0.1:18001/v1"),
        ("http://mock_upstream:8001/", "http://mock_upstream:8001"),
    ],
)
def test_channel_create_normalizes_base_url_and_hides_api_key_in_repr(
    raw_url: str,
    expected_url: str,
) -> None:
    secret_val = "sk-super-secret-do-not-print-123456"
    req = ChannelCreateRequest(
        name="openai-main",
        provider_type=ProviderType.OPENAI_COMPAT,
        base_url=raw_url,
        api_key=secret_val,
        priority=0,
        weight=1,
        timeout_ms=15_000,
    )
    assert req.base_url == expected_url
    assert secret_val not in repr(req)


@pytest.mark.parametrize(
    "invalid_channel_payload",
    [
        # 非法 provider_type
        {
            "name": "c",
            "provider_type": "anthropic_raw",
            "base_url": "https://api.example.com",
            "api_key": "sk-12345678",
        },
        # 非 http/https URL 或含查询串/无主机
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "ftp://api.example.com",
            "api_key": "sk-12345678",
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "https://",
            "api_key": "sk-12345678",
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "https://api.example.com/v1?foo=bar",
            "api_key": "sk-12345678",
        },
        # weight < 1、负 priority、timeout_ms 越界、布尔冒充整数、空白 api_key
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "   ",
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "weight": 0,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "weight": MAX_WEIGHT + 1,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "priority": -1,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "priority": MAX_PRIORITY + 1,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "timeout_ms": 0,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "timeout_ms": MAX_TIMEOUT_MS + 1,
        },
        {
            "name": "c",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:8001",
            "api_key": "sk-12345678",
            "weight": True,
        },
    ],
)
def test_channel_create_rejects_invalid_inputs(
    invalid_channel_payload: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        ChannelCreateRequest.model_validate(invalid_channel_payload)


def test_channel_update_and_model_item_validation() -> None:
    patch = ChannelUpdateRequest.model_validate({"is_enabled": False})
    assert patch.is_enabled is False
    assert "api_key" not in patch.model_fields_set

    with pytest.raises(ValidationError):
        ChannelUpdateRequest.model_validate({})

    with pytest.raises(ValidationError):
        ChannelUpdateRequest.model_validate({"weight": None})

    valid_item = ChannelModelItemRequest(
        logical_model="gpt-4o",
        upstream_model="deepseek-ai/DeepSeek-V3",
    )
    assert valid_item.logical_model == "gpt-4o"

    with pytest.raises(ValidationError):
        ChannelModelItemRequest(logical_model="bad space", upstream_model="gpt-4o")


# ============================================================================
# 3. Pricing Schema 与 model_name 校验边界测试
# ============================================================================


@pytest.mark.parametrize(
    "valid_name",
    [
        "gpt-4o",
        "gpt-4.1-mini",
        "qwen_2.5:72b-instruct",
        "gpt/4o",
        "claude-3-5-sonnet@20241022",
        "a",
        "m" * MAX_MODEL_NAME_LENGTH,
    ],
)
def test_validate_pricing_model_name_accepts_valid_names(valid_name: str) -> None:
    assert validate_pricing_model_name(valid_name) == valid_name


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        ".",
        "..",
        "-leading-dash",
        "gpt 4o",
        "gpt//4o",
        "gpt/",
        "gpt/../4o",
        "gpt;drop",
        "模型中文名",
        "m" * (MAX_MODEL_NAME_LENGTH + 1),
    ],
)
def test_validate_pricing_model_name_rejects_invalid_names(bad_name: str) -> None:
    with pytest.raises(ValidationFailedError) as exc_info:
        validate_pricing_model_name(bad_name)
    assert exc_info.value.status_code == 422
    assert exc_info.value.param == "model_name"


def test_pricing_upsert_schema_accepts_valid_boundaries() -> None:
    zero_free = PricingUpsertRequest(
        input_micros_per_1m=0,
        output_micros_per_1m=0,
        default_max_tokens=1,
    )
    assert zero_free.input_micros_per_1m == 0
    assert zero_free.default_max_tokens == 1

    max_bound = PricingUpsertRequest(
        input_micros_per_1m=MAX_MICROS_PER_1M,
        output_micros_per_1m=MAX_MICROS_PER_1M,
        default_max_tokens=MAX_DEFAULT_MAX_TOKENS,
    )
    assert max_bound.output_micros_per_1m == MAX_MICROS_PER_1M
    assert max_bound.default_max_tokens == MAX_DEFAULT_MAX_TOKENS


@pytest.mark.parametrize(
    "bad_pricing_payload",
    [
        # 布尔与浮点（含 1.0）一律拒绝
        {"input_micros_per_1m": True, "output_micros_per_1m": 100, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100, "output_micros_per_1m": False, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100, "output_micros_per_1m": 200, "default_max_tokens": True},
        {"input_micros_per_1m": 100.0, "output_micros_per_1m": 200, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100.5, "output_micros_per_1m": 200, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100, "output_micros_per_1m": 200.0, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100, "output_micros_per_1m": 200, "default_max_tokens": 4096.0},
        {"input_micros_per_1m": "100", "output_micros_per_1m": 200, "default_max_tokens": 1024},
        # 负数或超上限
        {"input_micros_per_1m": -1, "output_micros_per_1m": 200, "default_max_tokens": 1024},
        {"input_micros_per_1m": 100, "output_micros_per_1m": -1, "default_max_tokens": 1024},
        {
            "input_micros_per_1m": MAX_MICROS_PER_1M + 1,
            "output_micros_per_1m": 200,
            "default_max_tokens": 1024,
        },
        {"input_micros_per_1m": 100, "output_micros_per_1m": 200, "default_max_tokens": 0},
        {
            "input_micros_per_1m": 100,
            "output_micros_per_1m": 200,
            "default_max_tokens": MAX_DEFAULT_MAX_TOKENS + 1,
        },
    ],
)
def test_pricing_upsert_schema_rejects_bool_float_str_and_out_of_range(
    bad_pricing_payload: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        PricingUpsertRequest.model_validate(bad_pricing_payload)
