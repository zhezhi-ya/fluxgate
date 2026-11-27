"""结构化 JSON 日志模块，支持链路 request_id 上下文注入（对应 DEV_SPEC 第 5、8 章）。

``JsonLogFormatter`` 除固定字段外，会把 ``logger.info(..., extra={...})`` 传入的自定义字段
（如 ``admin_audit`` 的 ``event/method/path/tenant_id/status_code/request_id``）输出为
**顶层 JSON 键**，便于日志平台按字段检索：

- 只输出自定义 ``extra`` 属性，``LogRecord`` 内置属性（``pathname``/``lineno``/``args`` 等）不外泄；
- 保留键 ``timestamp``/``level``/``logger``/``message``/``exc_info`` 不可被 ``extra`` 覆盖；
- 值必须可 JSON 序列化，不可序列化的对象降级为 ``repr``。
"""

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

request_id_ctx_var: ContextVar[str | None] = ContextVar("request_id", default=None)

# LogRecord 的内置属性（含 getMessage()/format() 派生的 message、asctime）：绝不当作 extra 输出
_BUILTIN_RECORD_ATTRS: frozenset[str] = frozenset(
    {
        *logging.LogRecord("", logging.INFO, "", 0, "", None, None).__dict__,
        "message",
        "asctime",
        "taskName",
    }
)
# 固定输出的保留键：extra 中的同名字段会被忽略
_RESERVED_KEYS: frozenset[str] = frozenset({"timestamp", "level", "logger", "message", "exc_info"})


class JsonLogFormatter(logging.Formatter):
    """将日志记录格式化为单行 JSON（UTC 时间戳 + request_id + 自定义 extra 字段）。"""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "request_id": request_id_ctx_var.get(),
        }
        for key, value in record.__dict__.items():
            if key in _BUILTIN_RECORD_ATTRS or key in _RESERVED_KEYS or key.startswith("_"):
                continue
            payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        # default=repr：不可序列化的值降级为 repr，日志输出绝不因此抛异常
        return json.dumps(payload, ensure_ascii=False, default=repr)


def setup_logging(level: str = "INFO") -> None:
    """初始化根日志器为单行结构化 JSON 输出。"""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(level.upper())
