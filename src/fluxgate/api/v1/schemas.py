"""数据面请求体 Pydantic 模型（DEV_SPEC 6.8 “上游请求构造”白名单）。

- 顶层未知字段**忽略且不转发**（``extra="ignore"``）：只有白名单字段会进入上游请求体；
- ``messages`` 元素允许携带额外键（``name`` / ``tool_calls`` / ``tool_call_id`` 等协议字段）；
- 数值范围校验，``bool`` 不被接受为数字；校验失败由统一处理器渲染为 OpenAI 兼容 422 错误体
  （错误体只含字段路径与规则说明，不回显请求内容）。
"""

from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    field_validator,
    model_validator,
)

from fluxgate.core.model_names import validate_model_name

MAX_MESSAGES = 2048
MAX_TOKENS_LIMIT = 1_000_000
MAX_N = 16
MAX_TOOLS = 128
MAX_STOP_SEQUENCES = 4
MAX_STOP_LENGTH = 256
MAX_USER_LENGTH = 256

Role = Literal["system", "user", "assistant", "tool", "developer", "function"]


def _reject_bool(value: object) -> object:
    if isinstance(value, bool):
        raise ValueError("must be a number, not a boolean")
    return value


Temperature = Annotated[float, BeforeValidator(_reject_bool), Field(ge=0.0, le=2.0)]
TopP = Annotated[float, BeforeValidator(_reject_bool), Field(ge=0.0, le=1.0)]
Penalty = Annotated[float, BeforeValidator(_reject_bool), Field(ge=-2.0, le=2.0)]
MaxTokens = Annotated[StrictInt, Field(ge=1, le=MAX_TOKENS_LIMIT)]
ChoiceCount = Annotated[StrictInt, Field(ge=1, le=MAX_N)]
Seed = Annotated[StrictInt, Field(ge=-(2**63), le=2**63 - 1)]


class ChatMessage(BaseModel):
    """单条对话消息；除 role/content 外的 OpenAI 协议字段原样保留并转发。"""

    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    role: Role
    content: str | list[dict[str, Any]] | None = None

    @model_validator(mode="after")
    def _check_content(self) -> Self:
        if self.content is None:
            extras = self.model_extra or {}
            if self.role == "assistant" and (
                extras.get("tool_calls") is not None or extras.get("function_call") is not None
            ):
                return self
            raise ValueError("content is required")
        return self


class ChatCompletionRequest(BaseModel):
    """``POST /v1/chat/completions`` 请求体（仅白名单字段会被转发）。"""

    model_config = ConfigDict(extra="ignore", hide_input_in_errors=True)

    model: str
    messages: list[ChatMessage] = Field(min_length=1, max_length=MAX_MESSAGES)
    stream: StrictBool = False
    stream_options: dict[str, Any] | None = None
    max_tokens: MaxTokens | None = None
    temperature: Temperature | None = None
    top_p: TopP | None = None
    stop: str | list[str] | None = None
    n: ChoiceCount | None = None
    presence_penalty: Penalty | None = None
    frequency_penalty: Penalty | None = None
    user: str | None = Field(default=None, max_length=MAX_USER_LENGTH)
    seed: Seed | None = None
    tools: list[dict[str, Any]] | None = Field(default=None, max_length=MAX_TOOLS)
    tool_choice: str | dict[str, Any] | None = None
    response_format: dict[str, Any] | None = None

    @field_validator("model")
    @classmethod
    def _validate_model(cls, value: str) -> str:
        return validate_model_name(value)

    @field_validator("stop")
    @classmethod
    def _validate_stop(cls, value: str | list[str] | None) -> str | list[str] | None:
        if value is None:
            return None
        items = [value] if isinstance(value, str) else value
        if len(items) > MAX_STOP_SEQUENCES:
            raise ValueError(f"at most {MAX_STOP_SEQUENCES} stop sequences are allowed")
        for item in items:
            if not item or len(item) > MAX_STOP_LENGTH:
                raise ValueError(f"each stop sequence must be 1-{MAX_STOP_LENGTH} characters")
        return value

    def to_payload(self) -> dict[str, Any]:
        """生成白名单化的上游负载：只含客户端显式提供且非 null 的白名单字段。"""
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [message.model_dump(exclude_unset=True) for message in self.messages],
            "stream": self.stream,
        }
        for name in (
            "stream_options",
            "max_tokens",
            "temperature",
            "top_p",
            "stop",
            "n",
            "presence_penalty",
            "frequency_penalty",
            "user",
            "seed",
            "tools",
            "tool_choice",
            "response_format",
        ):
            if name in self.model_fields_set:
                value = getattr(self, name)
                if value is not None:
                    payload[name] = value
        return payload


__all__ = [
    "MAX_MESSAGES",
    "MAX_N",
    "MAX_TOKENS_LIMIT",
    "ChatCompletionRequest",
    "ChatMessage",
]
