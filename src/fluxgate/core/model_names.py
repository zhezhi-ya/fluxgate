"""统一的公共模型名校验器（M1 评审【严重-2】）。

``channels``（``logical_model`` / ``upstream_model``）、``pricing``（``model_name``）以及 M2 的
``/v1/chat/completions`` 共用同一契约，避免“有路由映射却永远无法定价”的死模型：

- 字符集 ``[A-Za-z0-9._:/@-]``，首字符必须是 ASCII 字母或数字，长度 1~128；
- 允许命名空间/版本写法，如 ``deepseek-ai/DeepSeek-V3``、``claude-3-5-sonnet@20241022``；
- 禁止连续 ``//``、末尾 ``/``，以及 ``.`` / ``..`` 路径段（防路径穿越与二义性）。

模型名区分大小写（库内列为 ``utf8mb4_bin``，见迁移 ``0002``）。
"""

import re

MODEL_NAME_MAX_LENGTH = 128

MODEL_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$")

MODEL_NAME_RULES = (
    "must start with an ASCII letter or digit, contain only ASCII letters, digits, "
    "'.', '_', ':', '/', '@' or '-', be at most 128 characters, and must not contain "
    "'//', a trailing '/', or '.'/'..' path segments"
)


def validate_model_name(value: str) -> str:
    """校验模型名；非法时抛出 ``ValueError``（Pydantic 校验器会将其转换为 422），合法则原样返回。"""
    if not 1 <= len(value) <= MODEL_NAME_MAX_LENGTH:
        raise ValueError(f"model name length must be between 1 and {MODEL_NAME_MAX_LENGTH}")
    if not MODEL_NAME_PATTERN.fullmatch(value):
        raise ValueError(f"model name {MODEL_NAME_RULES}")
    if "//" in value or value.endswith("/"):
        raise ValueError("model name must not contain '//' or end with '/'")
    if any(segment in {".", ".."} for segment in value.split("/")):
        raise ValueError("model name must not contain '.' or '..' path segments")
    return value


def is_valid_model_name(value: str) -> bool:
    """``validate_model_name`` 的布尔形式。"""
    try:
        validate_model_name(value)
    except ValueError:
        return False
    return True


__all__ = [
    "MODEL_NAME_MAX_LENGTH",
    "MODEL_NAME_PATTERN",
    "MODEL_NAME_RULES",
    "is_valid_model_name",
    "validate_model_name",
]
