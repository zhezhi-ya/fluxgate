"""SSE 事件解析与流式用量/输出计量（DEV_SPEC 6.8 “透传保真”）。

代理对客户端**逐 chunk 原样转发上游字节**，本模块只处理**副本**以抽取 ``usage`` 与累计输出文本：

- ``SSEParser``：字节级增量解析，chunk 可在任意字节处切分（含 ``\\r`` 与 ``\\n`` 之间、多字节 UTF-8
  字符中间）、一个 chunk 可含多个事件；支持 ``\\n`` / ``\\r\\n`` / ``\\r`` 行结束、
  ``: comment`` 心跳行；
  单行与单事件均有字节上限（超限抛 ``SSEProtocolError``，由代理当作上游协议错误安全结束）。
- ``StreamMeter``：在事件上累计输出文本长度/文本、识别 ``[DONE]``、抽取最后一个 ``usage``。
"""

import json
import re
from dataclasses import dataclass, field
from typing import Any

# 行结束符：\r\n 优先匹配，避免把 CRLF 拆成两行
_LINE_END = re.compile(rb"\r\n|\r|\n")

# 保留输出文本的字节上限（仅供 M4 的 tiktoken 兜底估算；计数 output_text_len 不受影响）
OUTPUT_TEXT_RETAIN_LIMIT = 1024 * 1024


class SSEProtocolError(Exception):
    """上游 SSE 流违反协议或超出保护上限（超长行/超大事件）。"""


@dataclass(slots=True, frozen=True)
class SSEEvent:
    """一个已完整分发的 SSE 事件（仅包含带 ``data`` 字段的事件；纯注释/空事件不产出）。"""

    data: str


class SSEParser:
    """增量 SSE 解析器（不持有对外转发责任，只解析副本）。"""

    def __init__(self, max_line_bytes: int) -> None:
        if max_line_bytes < 1:
            raise ValueError("max_line_bytes must be >= 1")
        self._max = max_line_bytes
        self._buf = bytearray()
        self._data_lines: list[bytes] = []
        self._event_bytes = 0

    def feed(self, chunk: bytes) -> list[SSEEvent]:
        """喂入一段上游字节，返回其中新完成的事件。"""
        self._buf.extend(chunk)
        events: list[SSEEvent] = []
        pos = 0
        while True:
            match = _LINE_END.search(self._buf, pos)
            if match is None:
                break
            # 缓冲末尾的孤立 \r 可能是 \r\n 被切开，等待下一段字节再判定
            if match.group() == b"\r" and match.end() == len(self._buf):
                break
            line = bytes(self._buf[pos : match.start()])
            pos = match.end()
            if len(line) > self._max:
                raise SSEProtocolError("SSE line exceeds the configured limit")
            event = self._handle_line(line)
            if event is not None:
                events.append(event)
        if pos:
            del self._buf[:pos]
        if len(self._buf) > self._max:
            raise SSEProtocolError("SSE line exceeds the configured limit")
        return events

    def _handle_line(self, line: bytes) -> SSEEvent | None:
        if not line:
            if not self._data_lines:
                return None
            data = b"\n".join(self._data_lines)
            self._data_lines = []
            self._event_bytes = 0
            return SSEEvent(data=data.decode("utf-8", errors="replace"))
        if line.startswith(b":"):
            return None
        name, sep, value = line.partition(b":")
        if name != b"data":
            return None  # event / id / retry 等字段与计量无关
        if sep and value.startswith(b" "):
            value = value[1:]
        self._event_bytes += len(value) + 1
        if self._event_bytes > self._max:
            raise SSEProtocolError("SSE event exceeds the configured limit")
        self._data_lines.append(value)
        return None


@dataclass(slots=True, frozen=True)
class Usage:
    """上游返回的 token 用量。"""

    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


def _non_negative_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def extract_usage(obj: object) -> Usage | None:
    """从 chunk / 非流式响应 JSON 中抽取 ``usage``（缺失或字段非法返回 None）。"""
    if not isinstance(obj, dict):
        return None
    raw = obj.get("usage")
    if not isinstance(raw, dict):
        return None
    prompt = _non_negative_int(raw.get("prompt_tokens"))
    completion = _non_negative_int(raw.get("completion_tokens"))
    if prompt is None or completion is None:
        return None
    total = _non_negative_int(raw.get("total_tokens"))
    return Usage(prompt, completion, total if total is not None else prompt + completion)


class UpstreamEventError(Exception):
    """首个数据事件即为错误对象（HTTP 200 + ``{"error": ...}``）：首包前失败，应映射为 502。"""


@dataclass(slots=True)
class StreamMeter:
    """在 SSE 事件上累计用量与输出文本（只读副本，不影响转发）。"""

    usage: Usage | None = None
    output_text_len: int = 0
    done: bool = False
    data_events: int = 0
    _text_parts: list[str] = field(default_factory=list)
    _retained: int = 0

    @property
    def output_text(self) -> str:
        return "".join(self._text_parts)

    def add_text(self, content: str) -> None:
        """记录一段输出文本：计数始终累加；保留的文本受 ``OUTPUT_TEXT_RETAIN_LIMIT`` 截断。

        流式（delta.content）与非流式（message.content）共用，保证 M4 的 tiktoken 兜底口径一致。
        """
        if not content:
            return
        self.output_text_len += len(content)
        if self._retained < OUTPUT_TEXT_RETAIN_LIMIT:
            self._text_parts.append(content)
            self._retained += len(content)

    def on_event(self, event: SSEEvent) -> None:
        self.data_events += 1
        data = event.data.strip()
        if data == "[DONE]":
            self.done = True
            return
        try:
            obj: Any = json.loads(data)
        except ValueError:
            return
        if not isinstance(obj, dict):
            return
        if self.data_events == 1 and "error" in obj and "choices" not in obj:
            raise UpstreamEventError("upstream sent an error object as its first event")
        usage = extract_usage(obj)
        if usage is not None:
            self.usage = usage
        choices = obj.get("choices")
        if not isinstance(choices, list):
            return
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            content = delta.get("content") if isinstance(delta, dict) else None
            if isinstance(content, str) and content:
                self.add_text(content)


__all__ = [
    "OUTPUT_TEXT_RETAIN_LIMIT",
    "SSEEvent",
    "SSEParser",
    "SSEProtocolError",
    "StreamMeter",
    "Usage",
    "UpstreamEventError",
    "extract_usage",
]
