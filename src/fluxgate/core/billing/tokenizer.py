"""Token 估算（DEV_SPEC 6.9.2；M4 的预冻结/兜底结算复用）。

设计要点：
* 优先 ``tiktoken``（``cl100k_base``）；加载失败（离线/无缓存/未安装/下载超时）优雅退化为
  保守字符数启发式：每段文本 ``ceil(len / 3)`` + 每条消息固定开销 ``MESSAGE_OVERHEAD_TOKENS``，
  且进程内只告警一次。
* ``tiktoken.get_encoding("cl100k_base")`` 本地命中缓存仅需数毫秒，但在离线无缓存环境可能触发
  无超时 HTTP 下载阻塞。因此加载统一放入专用 **daemon 线程**：
  - 首次调用最多异步等待 ``_FIRST_LOAD_WAIT_S``：本地已缓存或测试桩在数毫秒内完成，首请求即
    确定性启用 tiktoken；
  - 若超时仍未返回，立即告警一次并切至启发式返回，后续请求零等待；后台若最终加载成功再切回。
* 大输入（总字符数 > ``tokenizer_offload_threshold_chars``）放入线程池执行分词，避免阻塞事件循环。
* 多模态 / 非字符串 ``content`` / ``tools`` / ``tool_calls``：文本正常计入，非文本部件
  按固定保守值 ``NON_TEXT_PART_TOKENS`` 计入；任何异常兜底退化为启发式，绝不向外抛异常。
"""

import asyncio
import json
import logging
import math
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from fluxgate.config import get_settings

logger = logging.getLogger(__name__)

ENCODING_NAME = "cl100k_base"
# 每条消息的固定开销（role 与 ChatML 分隔符开销）
MESSAGE_OVERHEAD_TOKENS = 4
# 回复起始引导固定开销
REPLY_PRIMING_TOKENS = 3
# 非文本部件（image_url / input_audio / file 等）的固定保守估值
NON_TEXT_PART_TOKENS = 256
# 保守字符启发式：每 3 个字符折算 1 个 Token（向上取整）
FALLBACK_CHARS_PER_TOKEN = 3
# 首次触发加载时异步等待上界（秒）：本地缓存命中通常 <200ms，离线黑洞网络超时后立即退化不阻塞请求
_FIRST_LOAD_WAIT_S = 0.5


def _settle_waiter(fut: "asyncio.Future[None]") -> None:
    if not fut.done():
        fut.set_result(None)


@dataclass(slots=True)
class _State:
    resolved: bool = False
    encoding: Any = None  # tiktoken.Encoding | None
    warned: bool = False
    started: bool = False
    timed_out: bool = False
    generation: int = 0
    waiters: list[tuple[asyncio.AbstractEventLoop, "asyncio.Future[None]"]] = field(
        default_factory=list
    )


_STATE = _State()
_LOAD_LOCK = threading.Lock()


def _warn_fallback_locked(reason: str) -> None:
    """在持有 ``_LOAD_LOCK`` 的前提下记录至多一次退化告警。"""
    if _STATE.warned:
        return
    _STATE.warned = True
    logger.warning(
        "tiktoken encoding %s unavailable (%s); falling back to the conservative "
        "len/%d heuristic for token estimation",
        ENCODING_NAME,
        reason,
        FALLBACK_CHARS_PER_TOKEN,
    )


def reset_tokenizer_state() -> None:
    """清空进程级加载状态（仅供测试验证可用/退化路径切换）。"""
    with _LOAD_LOCK:
        old_waiters = list(_STATE.waiters)
        _STATE.resolved = False
        _STATE.encoding = None
        _STATE.warned = False
        _STATE.started = False
        _STATE.timed_out = False
        _STATE.generation += 1
        _STATE.waiters.clear()
    for loop, fut in old_waiters:
        if not loop.is_closed():
            loop.call_soon_threadsafe(_settle_waiter, fut)


def tokenizer_backend() -> str:
    """返回当前生效后端：``tiktoken`` / ``heuristic`` / ``unresolved``。"""
    if _STATE.resolved:
        return "tiktoken" if _STATE.encoding is not None else "heuristic"
    if _STATE.timed_out:
        return "heuristic"
    return "unresolved"


def _load_blocking(generation: int) -> None:
    """（专用 daemon 线程内）加载 tiktoken 编码；失败则告警一次并退化。"""
    encoding: Any = None
    err_name: str | None = None
    try:
        import tiktoken

        encoding = tiktoken.get_encoding(ENCODING_NAME)
    except Exception as exc:
        err_name = type(exc).__name__

    with _LOAD_LOCK:
        if _STATE.generation != generation:
            return
        if err_name is not None:
            _warn_fallback_locked(err_name)
        _STATE.encoding = encoding
        _STATE.resolved = True
        waiters = list(_STATE.waiters)
        _STATE.waiters.clear()

    for loop, fut in waiters:
        if not loop.is_closed():
            loop.call_soon_threadsafe(_settle_waiter, fut)


def _start_loader_locked() -> None:
    if _STATE.started or _STATE.resolved:
        return
    _STATE.started = True
    generation = _STATE.generation
    threading.Thread(
        target=_load_blocking,
        args=(generation,),
        name="tiktoken-loader",
        daemon=True,
    ).start()


async def warm_up_tokenizer(timeout: float | None = _FIRST_LOAD_WAIT_S) -> str:
    """预热分词器并等待至多 ``timeout`` 秒（``None`` 表示一直等到后台加载线程结束；取消安全）。"""
    if _STATE.resolved:
        return tokenizer_backend()
    loop = asyncio.get_running_loop()
    with _LOAD_LOCK:
        if _STATE.resolved:
            return tokenizer_backend()
        _start_loader_locked()
        fut: asyncio.Future[None] = loop.create_future()
        _STATE.waiters.append((loop, fut))
        generation = _STATE.generation

    try:
        if timeout is None:
            await fut
        else:
            await asyncio.wait_for(fut, timeout=timeout)
    except TimeoutError:
        with _LOAD_LOCK:
            if _STATE.generation == generation and not _STATE.resolved:
                _STATE.timed_out = True
                _warn_fallback_locked("load_timeout")
    return tokenizer_backend()


async def _resolve_encoding() -> Any:
    """热路径获取编码：已解析或已超时直接 O(1) 返回；首次触发最多等待 ``_FIRST_LOAD_WAIT_S``。"""
    if _STATE.resolved:
        return _STATE.encoding
    if _STATE.timed_out:
        return None
    await warm_up_tokenizer(timeout=_FIRST_LOAD_WAIT_S)
    return _STATE.encoding if _STATE.resolved else None


def _heuristic_tokens(text: str) -> int:
    return math.ceil(len(text) / FALLBACK_CHARS_PER_TOKEN) if text else 0


def _count_text(encoding: Any, text: str) -> int:
    if not text:
        return 0
    if encoding is None:
        return _heuristic_tokens(text)
    try:
        # encode_ordinary 将 "<|endoftext|>" 等视作普通文本，避免因用户输入包含特殊标记抛错
        return len(encoding.encode_ordinary(text))
    except Exception:
        return _heuristic_tokens(text)


def _dump(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)
    except Exception:
        return ""


def _content_parts(content: Any, texts: list[str]) -> int:
    """收集 ``content`` 中的文本片段，返回非文本多模态部件累计的固定保守 Token 数。"""
    if content is None:
        return 0
    if isinstance(content, str):
        texts.append(content)
        return 0
    if isinstance(content, Sequence) and not isinstance(content, bytes | bytearray):
        extra = 0
        for part in content:
            if isinstance(part, str):
                texts.append(part)
            elif isinstance(part, Mapping):
                text = part.get("text")
                if part.get("type") in (None, "text", "input_text", "output_text") and isinstance(
                    text, str
                ):
                    texts.append(text)
                else:
                    extra += NON_TEXT_PART_TOKENS
            else:
                extra += NON_TEXT_PART_TOKENS
        return extra
    texts.append(_dump(content))
    return 0


def _message_mapping(message: Any) -> Mapping[str, Any] | None:
    if isinstance(message, Mapping):
        return message
    dump = getattr(message, "model_dump", None)
    if callable(dump):
        try:
            dumped = dump(exclude_unset=True)
        except Exception:
            return None
        return dumped if isinstance(dumped, Mapping) else None
    return None


def _collect(messages: Sequence[Any], tools: Sequence[Any] | None) -> tuple[list[str], int]:
    """拆解消息列表与工具定义为待编码文本片段 + 固定开销 Token 数。"""
    texts: list[str] = []
    fixed = REPLY_PRIMING_TOKENS
    for message in messages:
        fixed += MESSAGE_OVERHEAD_TOKENS
        mapping = _message_mapping(message)
        if mapping is None:
            continue
        for key, value in mapping.items():
            if key == "role":
                continue
            if key == "content":
                fixed += _content_parts(value, texts)
            elif value is not None:
                texts.append(value if isinstance(value, str) else _dump(value))
    if tools:
        texts.append(_dump(list(tools)))
    return texts, fixed


def _sum_tokens(encoding: Any, texts: Sequence[str]) -> int:
    return sum(_count_text(encoding, text) for text in texts)


def _threshold(offload_threshold_chars: int | None) -> int:
    if offload_threshold_chars is not None:
        return offload_threshold_chars
    return get_settings().tokenizer_offload_threshold_chars


async def estimate_prompt_tokens(
    messages: Sequence[Any],
    *,
    tools: Sequence[Any] | None = None,
    offload_threshold_chars: int | None = None,
) -> int:
    """估算输入 Prompt 的 Token 数（含 ``messages`` 与可选 ``tools``）；永不抛异常。"""
    try:
        texts, fixed = _collect(messages, tools)
        total_chars = sum(len(t) for t in texts)
        encoding = await _resolve_encoding()
        if total_chars > _threshold(offload_threshold_chars):
            return fixed + await asyncio.to_thread(_sum_tokens, encoding, texts)
        return fixed + _sum_tokens(encoding, texts)
    except Exception:
        logger.warning("Prompt token estimation failed; using the length heuristic", exc_info=True)
        try:
            return REPLY_PRIMING_TOKENS + _heuristic_tokens(_dump(list(messages)))
        except Exception:
            return REPLY_PRIMING_TOKENS


async def estimate_text_tokens(text: Any, *, offload_threshold_chars: int | None = None) -> int:
    """估算单段文本的 Token 数（供流式输出计量与回补计算复用）；永不抛异常。"""
    if not text:
        return 0
    normalized = text if isinstance(text, str) else _dump(text)
    if not normalized:
        return 0
    try:
        encoding = await _resolve_encoding()
        if len(normalized) > _threshold(offload_threshold_chars):
            return await asyncio.to_thread(_count_text, encoding, normalized)
        return _count_text(encoding, normalized)
    except Exception:
        logger.warning("Text token estimation failed; using the length heuristic", exc_info=True)
        return _heuristic_tokens(normalized)


__all__ = [
    "ENCODING_NAME",
    "FALLBACK_CHARS_PER_TOKEN",
    "MESSAGE_OVERHEAD_TOKENS",
    "NON_TEXT_PART_TOKENS",
    "REPLY_PRIMING_TOKENS",
    "estimate_prompt_tokens",
    "estimate_text_tokens",
    "reset_tokenizer_state",
    "tokenizer_backend",
    "warm_up_tokenizer",
]
