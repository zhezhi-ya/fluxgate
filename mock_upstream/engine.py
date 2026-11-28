"""Mock LLM 核心执行引擎：Token 计量、确定性随机数/故障判定、输出规划与 OpenAI Chunk 构造。"""

import json
import random
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from mock_upstream.config import (
    MockConfig,
    merge_config_override,
    tokenize_output_text,
)
from mock_upstream.stats import FaultKind

FinishReason = Literal["stop", "length"]
DONE_SSE_BYTES = b"data: [DONE]\n\n"


class ChatMessage(BaseModel):
    """OpenAI 对话消息结构（兼容额外字段与多形态 content）。"""

    model_config = ConfigDict(extra="allow")

    role: str = Field(min_length=1)
    content: str | list[dict[str, Any]] | None = None


class StreamOptions(BaseModel):
    """OpenAI ``stream_options`` 参数结构。"""

    model_config = ConfigDict(extra="allow")

    include_usage: bool = False

    @field_validator("include_usage", mode="before")
    @classmethod
    def _strict_bool(cls, value: object) -> object:
        if not isinstance(value, bool):
            raise ValueError("include_usage must be a boolean")
        return value


class ChatCompletionRequest(BaseModel):
    """``POST /v1/chat/completions`` 请求体模型。"""

    model_config = ConfigDict(extra="allow")

    model: str = Field(min_length=1)
    messages: list[ChatMessage] = Field(min_length=1)
    stream: bool = False
    stream_options: StreamOptions | None = None
    max_tokens: int | None = Field(default=None, ge=1)

    @field_validator("stream", mode="before")
    @classmethod
    def _strict_stream_bool(cls, value: object) -> object:
        if not isinstance(value, bool):
            raise ValueError("stream must be a boolean")
        return value

    @field_validator("max_tokens", mode="before")
    @classmethod
    def _no_bool_max_tokens(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("max_tokens must be an integer, not boolean")
        return value


def _extract_content_text(content: str | list[dict[str, Any]] | None) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    parts: list[str] = []
    for item in content:
        if isinstance(item, dict):
            text_val = item.get("text")
            if isinstance(text_val, str):
                parts.append(text_val)
    return " ".join(parts)


def count_prompt_tokens(messages: Sequence[ChatMessage]) -> int:
    """按契约 6.7.1 计算 ``prompt_tokens = Σ(每条 message 的 content 按空白分词数 + 3)``。"""
    total = 0
    for message in messages:
        words = _extract_content_text(message.content).split()
        total += len(words) + 3
    return total


def generate_default_tokens(count: int) -> list[str]:
    """生成缺省 token 序列，拼接结果为 ``tok0 tok1 ...``，且每个元素对应 1 个输出 token。"""
    if count <= 0:
        return []
    tokens = ["tok0"]
    for idx in range(1, count):
        tokens.append(f" tok{idx}")
    return tokens


def plan_output_tokens(
    config: MockConfig,
    request_max_tokens: int | None,
) -> tuple[list[str], FinishReason]:
    """规划输出 token 列表及 ``finish_reason``（被 ``max_tokens`` 截断则为 ``length``）。"""
    if config.output_text is not None:
        natural_tokens = tokenize_output_text(config.output_text)
    else:
        natural_tokens = generate_default_tokens(config.output_tokens)

    if request_max_tokens is not None and request_max_tokens < len(natural_tokens):
        return natural_tokens[:request_max_tokens], "length"
    return natural_tokens, "stop"


@dataclass(frozen=True, slots=True)
class ExecutionPlan:
    """单次 ``/v1/chat/completions`` 请求的确定性执行计划。"""

    config: MockConfig
    fault: FaultKind | None
    first_token_delay_s: float
    prompt_tokens: int
    tokens: list[str]
    finish_reason: FinishReason
    emit_stream_usage: bool


def _sample_fault(rng: random.Random, config: MockConfig, *, is_stream: bool) -> FaultKind | None:
    """基于单次均匀采样 ``r in [0, 1)`` 判定是否注入故障（给定 seed 完全可复现）。"""
    faults = config.faults
    roll = rng.random()

    threshold = faults.rate_limit_prob
    if roll < threshold:
        return "rate_limit"

    threshold += faults.server_error_prob
    if roll < threshold:
        return "server_error"

    threshold += faults.timeout_prob
    if roll < threshold:
        return "timeout"

    if is_stream:
        threshold += faults.midstream_abort_prob
        if roll < threshold:
            return "midstream_abort"

    return None


def _compute_first_token_delay_s(rng: random.Random, config: MockConfig) -> float:
    base_ms = float(config.first_token_delay_ms)
    jitter_ms = float(config.first_token_jitter_ms)
    if jitter_ms > 0.0:
        delta = rng.uniform(-jitter_ms, jitter_ms) if base_ms > 0.0 else rng.uniform(0.0, jitter_ms)
        delay_ms = max(0.0, base_ms + delta)
    else:
        delay_ms = base_ms
    return delay_ms / 1000.0


class MockEngine:
    """管理全局 ``MockConfig`` 与确定性随机数生成器状态。"""

    def __init__(self, initial_config: MockConfig) -> None:
        self._lock = threading.Lock()
        self._config = initial_config
        self._rng = random.Random(initial_config.seed)

    def get_config(self) -> MockConfig:
        with self._lock:
            return self._config.model_copy(deep=True)

    def set_config(self, new_config: MockConfig) -> MockConfig:
        """整体替换全局配置，并按新配置的 ``seed`` 重置随机数发生器。"""
        with self._lock:
            self._config = new_config.model_copy(deep=True)
            self._rng = random.Random(self._config.seed)
            return self._config.model_copy(deep=True)

    def reseed(self) -> None:
        """在 ``POST /mock/reset`` 时按当前全局配置的 ``seed`` 重新初始化 RNG，保证序列可重复。"""
        with self._lock:
            self._rng = random.Random(self._config.seed)

    def build_plan(
        self,
        req: ChatCompletionRequest,
        override_header: str | None,
    ) -> ExecutionPlan:
        """合并单请求覆盖配置并在锁保护下生成确定性执行计划。"""
        with self._lock:
            base_cfg = self._config.model_copy(deep=True)
            if override_header is not None:
                effective_cfg, explicit_seed = merge_config_override(base_cfg, override_header)
            else:
                effective_cfg, explicit_seed = base_cfg, False

            active_rng = random.Random(effective_cfg.seed) if explicit_seed else self._rng
            fault = _sample_fault(active_rng, effective_cfg, is_stream=req.stream)
            first_token_delay_s = _compute_first_token_delay_s(active_rng, effective_cfg)

        prompt_tokens = count_prompt_tokens(req.messages)
        tokens, finish_reason = plan_output_tokens(effective_cfg, req.max_tokens)
        req_wants_usage = bool(req.stream_options and req.stream_options.include_usage)
        emit_stream_usage = req.stream and req_wants_usage and effective_cfg.include_usage

        return ExecutionPlan(
            config=effective_cfg,
            fault=fault,
            first_token_delay_s=first_token_delay_s,
            prompt_tokens=prompt_tokens,
            tokens=tokens,
            finish_reason=finish_reason,
            emit_stream_usage=emit_stream_usage,
        )


def _encode_sse_json(payload: dict[str, Any]) -> bytes:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n".encode()


def build_role_chunk(completion_id: str, created: int, model: str) -> bytes:
    """构造流式首块（role=assistant, content=''）。"""
    return _encode_sse_json(
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": "assistant", "content": ""},
                    "finish_reason": None,
                }
            ],
        }
    )


def build_token_chunk(completion_id: str, created: int, model: str, token_text: str) -> bytes:
    """构造单个输出 token 的流式增量块。"""
    return _encode_sse_json(
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": token_text},
                    "finish_reason": None,
                }
            ],
        }
    )


def build_finish_chunk(
    completion_id: str,
    created: int,
    model: str,
    finish_reason: FinishReason,
) -> bytes:
    """构造携带 ``finish_reason`` 的结束块。"""
    return _encode_sse_json(
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {},
                    "finish_reason": finish_reason,
                }
            ],
        }
    )


def build_usage_chunk(
    completion_id: str,
    created: int,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
) -> bytes:
    """构造 ``[DONE]`` 前的可选用量块（``choices=[]``）。"""
    return _encode_sse_json(
        {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }
    )


def build_completion_payload(
    *,
    completion_id: str,
    created: int,
    model: str,
    content: str,
    finish_reason: FinishReason,
    include_usage: bool,
    prompt_tokens: int,
    completion_tokens: int,
) -> dict[str, Any]:
    """构造非流式 ``chat.completion`` 响应 JSON（``include_usage=false`` 时省略 ``usage`` 键）。"""
    payload: dict[str, Any] = {
        "id": completion_id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": content,
                },
                "finish_reason": finish_reason,
            }
        ],
    }
    if include_usage:
        payload["usage"] = {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        }
    return payload
