"""Mock LLM 配置校验、环境变量解析、Token 计量与输出规划单元测试（无需外部服务）。"""

from typing import Any

import pytest
from pydantic import ValidationError

from mock_upstream.config import (
    MAX_DELAY_MS,
    MAX_OUTPUT_TEXT_CHARS,
    MAX_OUTPUT_TOKENS,
    MAX_TIMEOUT_HOLD_MS,
    MAX_TOKENS_PER_SECOND,
    MIN_POSITIVE_TOKENS_PER_SECOND,
    MockConfig,
    MockConfigValidationError,
    MockFaultConfig,
    load_config_from_env,
    merge_config_override,
    parse_server_host_port,
)
from mock_upstream.engine import (
    ChatCompletionRequest,
    ChatMessage,
    MockEngine,
    build_completion_payload,
    build_finish_chunk,
    build_role_chunk,
    build_token_chunk,
    build_usage_chunk,
    count_prompt_tokens,
    plan_output_tokens,
)
from mock_upstream.stats import mask_authorization_header, sanitize_headers

pytestmark = pytest.mark.unit


def test_mock_config_contract_defaults() -> None:
    """验证契约 6.7.1 定义的所有默认配置项。"""
    cfg = MockConfig()
    assert cfg.first_token_delay_ms == 50
    assert cfg.first_token_jitter_ms == 0
    assert cfg.tokens_per_second == 200
    assert cfg.output_tokens == 20
    assert cfg.output_text is None
    assert cfg.include_usage is True
    assert cfg.seed is None
    assert cfg.faults == MockFaultConfig(
        rate_limit_prob=0.0,
        server_error_prob=0.0,
        timeout_prob=0.0,
        midstream_abort_prob=0.0,
        abort_after_tokens=5,
        timeout_hold_ms=60_000,
    )


@pytest.mark.parametrize(
    "field_name",
    ["rate_limit_prob", "server_error_prob", "timeout_prob", "midstream_abort_prob"],
)
@pytest.mark.parametrize("bad_prob", [-0.01, 1.01, -1.0, 2.5, float("inf"), float("nan"), True])
def test_fault_probabilities_enforce_zero_to_one_and_reject_bool_inf_nan(
    field_name: str,
    bad_prob: Any,
) -> None:
    """故障概率必须在 [0, 1] 闭区间内，且拒绝布尔值与 NaN/Inf。"""
    with pytest.raises(ValidationError):
        MockFaultConfig.model_validate({field_name: bad_prob})


@pytest.mark.parametrize(
    "field_name",
    ["rate_limit_prob", "server_error_prob", "timeout_prob", "midstream_abort_prob"],
)
@pytest.mark.parametrize("valid_prob", [0.0, 0.25, 0.5, 1.0])
def test_fault_probabilities_accept_boundaries(field_name: str, valid_prob: float) -> None:
    # 四项概率互斥累加、总和须 <= 1：边界值逐项验证（总和约束见 test_mock_hardening.py）
    cfg = MockFaultConfig.model_validate({field_name: valid_prob})
    assert getattr(cfg, field_name) == valid_prob


@pytest.mark.parametrize(
    ("bad_payload"),
    [
        {"output_tokens": 0},
        {"output_tokens": -5},
        {"output_tokens": MAX_OUTPUT_TOKENS + 1},
        {"output_tokens": True},
        {"tokens_per_second": -1.0},
        {"tokens_per_second": MIN_POSITIVE_TOKENS_PER_SECOND / 2},
        {"tokens_per_second": MAX_TOKENS_PER_SECOND + 1.0},
        {"tokens_per_second": float("inf")},
        {"tokens_per_second": False},
        {"first_token_delay_ms": -1},
        {"first_token_delay_ms": MAX_DELAY_MS + 1},
        {"first_token_jitter_ms": -1},
        {"first_token_jitter_ms": MAX_DELAY_MS + 1},
        {"output_text": "x" * (MAX_OUTPUT_TEXT_CHARS + 1)},
        {"output_text": " ".join(["w"] * (MAX_OUTPUT_TOKENS + 1))},
        {"seed": True},
        {"unknown_field": 123},
        {"faults": {"abort_after_tokens": -1}},
        {"faults": {"abort_after_tokens": MAX_OUTPUT_TOKENS + 1}},
        {"faults": {"timeout_hold_ms": 0}},
        {"faults": {"timeout_hold_ms": MAX_TIMEOUT_HOLD_MS + 1}},
        {"faults": {"unknown_fault": 0.5}},
    ],
)
def test_mock_config_bounds_and_resource_exhaustion_guards(bad_payload: dict[str, Any]) -> None:
    """拒绝负数、布尔冒充数值、未知字段以及可能导致资源耗尽的极端参数。"""
    with pytest.raises(ValidationError):
        MockConfig.model_validate(bad_payload)


def test_tokens_per_second_zero_is_allowed_as_unlimited() -> None:
    """契约明确 tokens_per_second=0 表示不限速。"""
    cfg = MockConfig(tokens_per_second=0, faults=MockFaultConfig(abort_after_tokens=0))
    assert cfg.tokens_per_second == 0.0
    assert cfg.faults.abort_after_tokens == 0


def test_load_config_from_env_and_validation() -> None:
    env = {
        "MOCK_FIRST_TOKEN_DELAY_MS": "120",
        "MOCK_FIRST_TOKEN_JITTER_MS": "15",
        "MOCK_TOKENS_PER_SECOND": "500",
        "MOCK_OUTPUT_TOKENS": "12",
        "MOCK_OUTPUT_TEXT": "custom response tokens",
        "MOCK_INCLUDE_USAGE": "false",
        "MOCK_SEED": "777",
        "MOCK_RATE_LIMIT_PROB": "0.2",
        "MOCK_ABORT_AFTER_TOKENS": "3",
        "MOCK_TIMEOUT_HOLD_MS": "5000",
    }
    cfg = load_config_from_env(env)
    assert cfg.first_token_delay_ms == 120
    assert cfg.first_token_jitter_ms == 15
    assert cfg.tokens_per_second == 500.0
    assert cfg.output_tokens == 12
    assert cfg.output_text == "custom response tokens"
    assert cfg.include_usage is False
    assert cfg.seed == 777
    assert cfg.faults.rate_limit_prob == 0.2
    assert cfg.faults.abort_after_tokens == 3
    assert cfg.faults.timeout_hold_ms == 5000

    with pytest.raises(MockConfigValidationError):
        load_config_from_env({"MOCK_RATE_LIMIT_PROB": "1.5"})

    with pytest.raises(MockConfigValidationError):
        load_config_from_env({"MOCK_FAULTS": "{bad-json"})


def test_parse_server_host_port() -> None:
    assert parse_server_host_port({}) == ("0.0.0.0", 8001)
    assert parse_server_host_port({"MOCK_HOST": "127.0.0.1", "MOCK_PORT": "18011"}) == (
        "127.0.0.1",
        18011,
    )
    for bad_port in ("0", "65536", "-1", "not-a-port"):
        with pytest.raises(ValueError):
            parse_server_host_port({"MOCK_PORT": bad_port})


def test_merge_config_override_deep_merges_faults() -> None:
    base = MockConfig(
        first_token_delay_ms=10,
        output_tokens=15,
        faults=MockFaultConfig(abort_after_tokens=2, timeout_hold_ms=3000),
        seed=42,
    )
    merged, explicit_seed = merge_config_override(
        base,
        '{"output_tokens": 6, "faults": {"midstream_abort_prob": 1.0}}',
    )
    assert explicit_seed is False
    assert merged.first_token_delay_ms == 10
    assert merged.output_tokens == 6
    assert merged.faults.midstream_abort_prob == 1.0
    assert merged.faults.abort_after_tokens == 2
    assert merged.faults.timeout_hold_ms == 3000
    assert merged.seed == 42


def test_prompt_token_counting_rule() -> None:
    """验证 prompt_tokens = Σ(每条 message 的 content 按空白分词数 + 3)。"""
    messages = [
        ChatMessage(role="system", content="You are   helpful\nassistant"),  # 4 + 3 = 7
        ChatMessage(role="user", content="hello world"),  # 2 + 3 = 5
        ChatMessage(role="assistant", content=""),  # 0 + 3 = 3
        ChatMessage(role="assistant", content=None),  # 0 + 3 = 3
        ChatMessage(
            role="user",
            content=[{"type": "text", "text": "one two"}, {"type": "text", "text": "three"}],
        ),  # 3 + 3 = 6
    ]
    assert count_prompt_tokens(messages) == 7 + 5 + 3 + 3 + 6


def test_plan_output_tokens_and_truncation_finish_reason() -> None:
    cfg_default = MockConfig(output_tokens=4)
    tokens, reason = plan_output_tokens(cfg_default, request_max_tokens=None)
    assert tokens == ["tok0", " tok1", " tok2", " tok3"]
    assert "".join(tokens) == "tok0 tok1 tok2 tok3"
    assert reason == "stop"

    # max_tokens 小于 output_tokens -> 截断且 finish_reason="length"
    trunc_tokens, trunc_reason = plan_output_tokens(cfg_default, request_max_tokens=2)
    assert trunc_tokens == ["tok0", " tok1"]
    assert trunc_reason == "length"

    # max_tokens 大于等于 output_tokens -> 不截断，finish_reason="stop"
    same_tokens, same_reason = plan_output_tokens(cfg_default, request_max_tokens=4)
    assert len(same_tokens) == 4
    assert same_reason == "stop"

    # 自定义 output_text 保真与截断
    cfg_text = MockConfig(output_text="alpha  beta\ngamma delta")
    full_text_tokens, text_reason = plan_output_tokens(cfg_text, request_max_tokens=None)
    assert len(full_text_tokens) == 4
    assert "".join(full_text_tokens) == "alpha  beta\ngamma delta"
    assert text_reason == "stop"

    short_text_tokens, short_reason = plan_output_tokens(cfg_text, request_max_tokens=3)
    assert len(short_text_tokens) == 3
    assert short_reason == "length"


def test_chunk_and_completion_builders_match_openai_schema() -> None:
    role_raw = build_role_chunk("chatcmpl-mock-1", 1700000000, "gpt-4o-mini").decode("utf-8")
    assert role_raw.startswith("data: ") and role_raw.endswith("\n\n")

    tok_raw = build_token_chunk("chatcmpl-mock-1", 1700000000, "gpt-4o-mini", "tok0").decode(
        "utf-8"
    )
    assert '"content": "tok0"' in tok_raw

    fin_raw = build_finish_chunk("chatcmpl-mock-1", 1700000000, "gpt-4o-mini", "length").decode(
        "utf-8"
    )
    assert '"finish_reason": "length"' in fin_raw

    usage_raw = build_usage_chunk("chatcmpl-mock-1", 1700000000, "gpt-4o-mini", 8, 5).decode(
        "utf-8"
    )
    assert '"choices": []' in usage_raw
    assert '"total_tokens": 13' in usage_raw

    with_usage = build_completion_payload(
        completion_id="chatcmpl-mock-2",
        created=1700000000,
        model="deepseek-chat",
        content="tok0 tok1",
        finish_reason="stop",
        include_usage=True,
        prompt_tokens=5,
        completion_tokens=2,
    )
    assert with_usage["object"] == "chat.completion"
    assert with_usage["usage"] == {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}

    without_usage = build_completion_payload(
        completion_id="chatcmpl-mock-3",
        created=1700000000,
        model="deepseek-chat",
        content="tok0 tok1",
        finish_reason="stop",
        include_usage=False,
        prompt_tokens=5,
        completion_tokens=2,
    )
    assert "usage" not in without_usage


def test_authorization_masking_and_lowercase_headers() -> None:
    assert mask_authorization_header("Bearer sk-secret-key-9876") == "****9876"
    assert mask_authorization_header("sk-abcd") == "****abcd"
    assert mask_authorization_header("Bearer 1234") == "****"
    assert mask_authorization_header("xy") == "****"
    assert mask_authorization_header("") == "****"

    sanitized = sanitize_headers(
        {
            "Authorization": "Bearer fg-super-secret-token-4321",
            "X-Custom-Header": "KeepValue",
            "Content-Type": "application/json",
        }
    )
    assert sanitized == {
        "authorization": "****4321",
        "x-custom-header": "KeepValue",
        "content-type": "application/json",
    }
    assert "super-secret" not in sanitized["authorization"]


def test_engine_seed_reproducibility() -> None:
    req = ChatCompletionRequest(
        model="gpt-4o",
        messages=[ChatMessage(role="user", content="seed check")],
        stream=True,
    )
    cfg = MockConfig(
        first_token_delay_ms=50,
        first_token_jitter_ms=20,
        faults=MockFaultConfig(
            rate_limit_prob=0.25,
            server_error_prob=0.25,
            timeout_prob=0.15,
            midstream_abort_prob=0.15,
        ),
        seed=20261128,
    )
    engine = MockEngine(cfg)
    run1 = [
        (p.fault, round(p.first_token_delay_s, 6))
        for p in (engine.build_plan(req, None) for _ in range(30))
    ]

    engine.reseed()
    run2 = [
        (p.fault, round(p.first_token_delay_s, 6))
        for p in (engine.build_plan(req, None) for _ in range(30))
    ]
    assert run1 == run2
    assert len({fault for fault, _ in run1}) >= 3
