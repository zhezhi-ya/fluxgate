"""统一模型名校验器与 channels/pricing 契约一致性测试（M1 评审【严重-2】）。"""

import pytest
from pydantic import ValidationError

from fluxgate.api.admin.schemas.channels import ChannelModelItemRequest
from fluxgate.api.admin.schemas.pricing import MODEL_NAME_PATTERN as PRICING_PATTERN
from fluxgate.api.admin.schemas.pricing import validate_pricing_model_name
from fluxgate.core.model_names import (
    MODEL_NAME_MAX_LENGTH,
    MODEL_NAME_PATTERN,
    is_valid_model_name,
    validate_model_name,
)
from fluxgate.errors import ValidationFailedError

pytestmark = pytest.mark.unit

VALID_NAMES = [
    "gpt-4o",
    "gpt-4.1-mini",
    "qwen_2.5:72b-instruct",
    "deepseek-ai/DeepSeek-V3",
    "Qwen/Qwen2.5-72B-Instruct",
    "claude-3-5-sonnet@20241022",
    "org/team/model-v1.2",
    "a",
    "A.b",
    "m" * MODEL_NAME_MAX_LENGTH,
]

INVALID_NAMES = [
    "",
    ".",
    "..",
    "-leading-dash",
    ".hidden",
    "/leading-slash",
    "trailing/",
    "double//slash",
    "a/./b",
    "a/../b",
    "a/..",
    "../a",
    "gpt 4o",
    "gpt;drop",
    "bad\nname",
    "name\n",
    "模型中文名",
    "O'Reilly",
    "m" * (MODEL_NAME_MAX_LENGTH + 1),
]


@pytest.mark.parametrize("name", VALID_NAMES)
def test_valid_names_accepted_by_shared_validator(name: str) -> None:
    assert validate_model_name(name) == name
    assert is_valid_model_name(name)


@pytest.mark.parametrize("name", INVALID_NAMES)
def test_invalid_names_rejected_by_shared_validator(name: str) -> None:
    with pytest.raises(ValueError):
        validate_model_name(name)
    assert not is_valid_model_name(name)


@pytest.mark.parametrize("name", VALID_NAMES)
def test_channels_and_pricing_accept_exactly_the_same_names(name: str) -> None:
    item = ChannelModelItemRequest(logical_model=name, upstream_model=name)
    assert (item.logical_model, item.upstream_model) == (name, name)
    assert validate_pricing_model_name(name) == name


@pytest.mark.parametrize("name", INVALID_NAMES)
def test_channels_and_pricing_reject_exactly_the_same_names(name: str) -> None:
    stripped_empty = not name.strip()
    if not stripped_empty:
        # ChannelModelItemRequest 会先 strip 首尾空白；仅在 strip 后仍非法时断言
        stripped = name.strip()
        if stripped == name:
            with pytest.raises(ValidationError):
                ChannelModelItemRequest(logical_model=name, upstream_model="ok")
            with pytest.raises(ValidationError):
                ChannelModelItemRequest(logical_model="ok", upstream_model=name)
    with pytest.raises(ValidationFailedError) as exc_info:
        validate_pricing_model_name(name)
    assert exc_info.value.status_code == 422 and exc_info.value.param == "model_name"


def test_pricing_module_reuses_shared_pattern() -> None:
    assert PRICING_PATTERN is MODEL_NAME_PATTERN
