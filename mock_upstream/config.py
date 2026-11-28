"""Mock LLM 上游配置模型、边界校验、环境变量加载与单请求覆盖合并（对应 DEV_SPEC 6.7.1）。"""

import json
import os
import re
from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

# 防资源耗尽的合理数值上下限（对应契约与验收要求）
MAX_DELAY_MS = 300_000
MAX_TIMEOUT_HOLD_MS = 300_000
MAX_OUTPUT_TOKENS = 16_384
MAX_OUTPUT_TEXT_CHARS = 131_072
MIN_POSITIVE_TOKENS_PER_SECOND = 0.5
MAX_TOKENS_PER_SECOND = 100_000.0
MIN_SEED = -(2**63)
MAX_SEED = 2**63 - 1

_WORD_TOKEN_RE = re.compile(r"\s*\S+")


class MockConfigValidationError(Exception):
    """Mock 配置或请求头 X-Mock-Config 校验失败异常（映射为 HTTP 422）。"""

    def __init__(self, message: str, *, param: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.param = param


def _reject_bool_for_number(value: object) -> object:
    """在 Python 中 bool 是 int 子类；显式拒绝布尔值充当数值字段。"""
    if isinstance(value, bool):
        raise ValueError("Boolean value is not valid for numeric field")
    return value


def extract_validation_summary(
    exc: ValidationError,
    *,
    prefix: str | None = None,
) -> tuple[str, str | None]:
    """从 Pydantic ValidationError 提取可读错误信息与首个字段路径。"""
    errors = exc.errors()
    if not errors:
        return "Validation failed", prefix
    first = errors[0]
    raw_msg = str(first.get("msg", "Invalid value"))
    loc_parts = [
        str(part)
        for part in first.get("loc", ())
        if str(part) not in {"body", "query", "path", "header", "cookie"}
    ]
    if prefix:
        loc_parts = [prefix, *loc_parts]
    param = ".".join(loc_parts) if loc_parts else None
    message = (
        f"Invalid parameter '{param}': {raw_msg}" if param else f"Validation failed: {raw_msg}"
    )
    return message, param


def tokenize_output_text(text: str) -> list[str]:
    """按空白分词并保留原始空白字符，使得 ``''.join(tokens) == text`` 且词数与 ``split()`` 一致。"""
    matches = list(_WORD_TOKEN_RE.finditer(text))
    if not matches:
        return []
    tokens = [m.group(0) for m in matches]
    trailing = text[matches[-1].end() :]
    if trailing:
        tokens[-1] = f"{tokens[-1]}{trailing}"
    return tokens


class MockFaultConfig(BaseModel):
    """故障注入概率与参数配置。"""

    model_config = ConfigDict(extra="forbid")

    rate_limit_prob: float = Field(default=0.0, ge=0.0, le=1.0, allow_inf_nan=False)
    server_error_prob: float = Field(default=0.0, ge=0.0, le=1.0, allow_inf_nan=False)
    timeout_prob: float = Field(default=0.0, ge=0.0, le=1.0, allow_inf_nan=False)
    midstream_abort_prob: float = Field(default=0.0, ge=0.0, le=1.0, allow_inf_nan=False)
    abort_after_tokens: int = Field(default=5, ge=0, le=MAX_OUTPUT_TOKENS)
    timeout_hold_ms: int = Field(default=60_000, ge=1, le=MAX_TIMEOUT_HOLD_MS)

    @field_validator(
        "rate_limit_prob",
        "server_error_prob",
        "timeout_prob",
        "midstream_abort_prob",
        "abort_after_tokens",
        "timeout_hold_ms",
        mode="before",
    )
    @classmethod
    def _no_bool_numbers(cls, value: object) -> object:
        return _reject_bool_for_number(value)

    @model_validator(mode="after")
    def _validate_probability_sum(self) -> "MockFaultConfig":
        """四类故障按单个随机数的累加区间互斥选取：概率之和超过 1 会让靠后的故障静默失效。"""
        total = (
            self.rate_limit_prob
            + self.server_error_prob
            + self.timeout_prob
            + self.midstream_abort_prob
        )
        if total > 1.0 + 1e-9:
            raise ValueError(
                "rate_limit_prob + server_error_prob + timeout_prob + midstream_abort_prob "
                f"must be <= 1.0, got {total:.6g}"
            )
        return self


class MockConfig(BaseModel):
    """Mock LLM 运行期配置（对应 ``/mock/config`` 与 ``X-Mock-Config``）。"""

    model_config = ConfigDict(extra="forbid")

    first_token_delay_ms: int = Field(default=50, ge=0, le=MAX_DELAY_MS)
    first_token_jitter_ms: int = Field(default=0, ge=0, le=MAX_DELAY_MS)
    tokens_per_second: float = Field(
        default=200.0,
        ge=0.0,
        le=MAX_TOKENS_PER_SECOND,
        allow_inf_nan=False,
    )
    output_tokens: int = Field(default=20, ge=1, le=MAX_OUTPUT_TOKENS)
    output_text: str | None = Field(default=None, max_length=MAX_OUTPUT_TEXT_CHARS)
    include_usage: bool = Field(default=True)
    faults: MockFaultConfig = Field(default_factory=MockFaultConfig)
    seed: int | None = Field(default=None, ge=MIN_SEED, le=MAX_SEED)

    @field_validator(
        "first_token_delay_ms",
        "first_token_jitter_ms",
        "tokens_per_second",
        "output_tokens",
        mode="before",
    )
    @classmethod
    def _no_bool_numbers(cls, value: object) -> object:
        return _reject_bool_for_number(value)

    @field_validator("seed", mode="before")
    @classmethod
    def _validate_seed_not_bool(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Boolean value is not valid for seed")
        return value

    @field_validator("tokens_per_second")
    @classmethod
    def _validate_tokens_per_second_floor(cls, value: float) -> float:
        """0 表示不限速；正数须 >= MIN_POSITIVE_TOKENS_PER_SECOND 以防极小速率导致连接长期挂死。"""
        if 0.0 < value < MIN_POSITIVE_TOKENS_PER_SECOND:
            raise ValueError(
                f"tokens_per_second must be 0 (unlimited) or >= {MIN_POSITIVE_TOKENS_PER_SECOND}"
            )
        return value

    @model_validator(mode="after")
    def _validate_output_text_token_count(self) -> "MockConfig":
        if self.output_text is not None:
            token_count = len(self.output_text.split())
            if token_count > MAX_OUTPUT_TOKENS:
                raise ValueError(
                    f"output_text contains {token_count} tokens, exceeding max {MAX_OUTPUT_TOKENS}"
                )
        return self


def _parse_bool_env(raw: str, env_name: str) -> bool:
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise MockConfigValidationError(
        f"Invalid boolean value in environment variable '{env_name}'",
        param=env_name,
    )


def load_config_from_env(environ: Mapping[str, str] | None = None) -> MockConfig:
    """从 ``MOCK_*`` 环境变量读取启动默认配置；未设置的项保持契约默认值。"""
    env = environ if environ is not None else os.environ
    payload: dict[str, Any] = {}
    faults_payload: dict[str, Any] = {}

    raw_faults_json = env.get("MOCK_FAULTS")
    if raw_faults_json is not None and raw_faults_json.strip():
        try:
            parsed_faults = json.loads(raw_faults_json)
        except json.JSONDecodeError as exc:
            raise MockConfigValidationError(
                f"Invalid JSON in MOCK_FAULTS: {exc.msg}",
                param="MOCK_FAULTS",
            ) from exc
        if not isinstance(parsed_faults, dict):
            raise MockConfigValidationError(
                "MOCK_FAULTS must be a JSON object",
                param="MOCK_FAULTS",
            )
        faults_payload.update(parsed_faults)

    top_int_Or_float_map: tuple[tuple[str, str, type[int] | type[float]], ...] = (
        ("MOCK_FIRST_TOKEN_DELAY_MS", "first_token_delay_ms", int),
        ("MOCK_FIRST_TOKEN_JITTER_MS", "first_token_jitter_ms", int),
        ("MOCK_TOKENS_PER_SECOND", "tokens_per_second", float),
        ("MOCK_OUTPUT_TOKENS", "output_tokens", int),
    )
    for env_key, field_name, caster in top_int_Or_float_map:
        raw = env.get(env_key)
        if raw is not None and raw.strip() != "":
            try:
                payload[field_name] = caster(raw.strip())
            except ValueError as exc:
                raise MockConfigValidationError(
                    f"Invalid numeric value in {env_key}",
                    param=field_name,
                ) from exc

    raw_output_text = env.get("MOCK_OUTPUT_TEXT")
    if raw_output_text is not None:
        payload["output_text"] = raw_output_text

    raw_include_usage = env.get("MOCK_INCLUDE_USAGE")
    if raw_include_usage is not None and raw_include_usage.strip() != "":
        payload["include_usage"] = _parse_bool_env(raw_include_usage, "MOCK_INCLUDE_USAGE")

    raw_seed = env.get("MOCK_SEED")
    if raw_seed is not None and raw_seed.strip() != "":
        if raw_seed.strip().lower() == "null":
            payload["seed"] = None
        else:
            try:
                payload["seed"] = int(raw_seed.strip())
            except ValueError as exc:
                raise MockConfigValidationError(
                    "Invalid integer value in MOCK_SEED",
                    param="seed",
                ) from exc

    fault_env_map: tuple[tuple[tuple[str, ...], str, type[int] | type[float]], ...] = (
        (("MOCK_RATE_LIMIT_PROB", "MOCK_FAULTS__RATE_LIMIT_PROB"), "rate_limit_prob", float),
        (
            ("MOCK_SERVER_ERROR_PROB", "MOCK_FAULTS__SERVER_ERROR_PROB"),
            "server_error_prob",
            float,
        ),
        (("MOCK_TIMEOUT_PROB", "MOCK_FAULTS__TIMEOUT_PROB"), "timeout_prob", float),
        (
            ("MOCK_MIDSTREAM_ABORT_PROB", "MOCK_FAULTS__MIDSTREAM_ABORT_PROB"),
            "midstream_abort_prob",
            float,
        ),
        (
            ("MOCK_ABORT_AFTER_TOKENS", "MOCK_FAULTS__ABORT_AFTER_TOKENS"),
            "abort_after_tokens",
            int,
        ),
        (("MOCK_TIMEOUT_HOLD_MS", "MOCK_FAULTS__TIMEOUT_HOLD_MS"), "timeout_hold_ms", int),
    )
    for env_keys, fault_field, caster in fault_env_map:
        for env_key in env_keys:
            raw = env.get(env_key)
            if raw is not None and raw.strip() != "":
                try:
                    faults_payload[fault_field] = caster(raw.strip())
                except ValueError as exc:
                    raise MockConfigValidationError(
                        f"Invalid numeric value in {env_key}",
                        param=f"faults.{fault_field}",
                    ) from exc

    if faults_payload:
        payload["faults"] = faults_payload

    try:
        return MockConfig.model_validate(payload)
    except ValidationError as exc:
        msg, param = extract_validation_summary(exc)
        raise MockConfigValidationError(msg, param=param) from exc


def merge_config_override(base: MockConfig, raw_header: str) -> tuple[MockConfig, bool]:
    """将 ``X-Mock-Config`` 请求头深度合并到全局配置之上，返回 ``(cfg, explicit_seed)``。"""
    try:
        override_obj = json.loads(raw_header)
    except json.JSONDecodeError as exc:
        raise MockConfigValidationError(
            f"Invalid JSON in X-Mock-Config header: {exc.msg}",
            param="X-Mock-Config",
        ) from exc

    if not isinstance(override_obj, dict):
        raise MockConfigValidationError(
            "X-Mock-Config header must be a JSON object",
            param="X-Mock-Config",
        )

    merged = base.model_dump()
    if "faults" in override_obj:
        override_faults = override_obj["faults"]
        if not isinstance(override_faults, dict):
            raise MockConfigValidationError(
                "Invalid parameter 'X-Mock-Config.faults': Input should be a valid dictionary",
                param="X-Mock-Config.faults",
            )
        merged_faults = dict(merged["faults"])
        merged_faults.update(override_faults)
        merged.update({k: v for k, v in override_obj.items() if k != "faults"})
        merged["faults"] = merged_faults
    else:
        merged.update(override_obj)

    try:
        validated = MockConfig.model_validate(merged)
    except ValidationError as exc:
        msg, param = extract_validation_summary(exc, prefix="X-Mock-Config")
        raise MockConfigValidationError(msg, param=param) from exc

    explicit_seed = "seed" in override_obj
    return validated, explicit_seed


def parse_server_host_port(environ: Mapping[str, str] | None = None) -> tuple[str, int]:
    """读取 ``MOCK_HOST``（默认 ``0.0.0.0``）与 ``MOCK_PORT``（默认 ``8001``）。"""
    env = environ if environ is not None else os.environ
    host = env.get("MOCK_HOST", "0.0.0.0").strip() or "0.0.0.0"
    raw_port = env.get("MOCK_PORT", "8001").strip() or "8001"
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ValueError(f"MOCK_PORT must be an integer, got {raw_port!r}") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"MOCK_PORT must be between 1 and 65535, got {port}")
    return host, port
