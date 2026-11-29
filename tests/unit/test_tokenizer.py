"""core/billing/tokenizer.py 单测：tiktoken 优先（含首请求）、退化、边界输入、线程池分流。"""

import asyncio
import logging
import threading
from collections.abc import Iterator
from typing import Any

import pytest

from fluxgate.core.billing import tokenizer
from fluxgate.core.billing.tokenizer import (
    MESSAGE_OVERHEAD_TOKENS,
    NON_TEXT_PART_TOKENS,
    REPLY_PRIMING_TOKENS,
    estimate_prompt_tokens,
    estimate_text_tokens,
    reset_tokenizer_state,
    tokenizer_backend,
    warm_up_tokenizer,
)

pytestmark = pytest.mark.unit

LOGGER = "fluxgate.core.billing.tokenizer"


@pytest.fixture(autouse=True)
def _fresh_state() -> Iterator[None]:
    reset_tokenizer_state()
    yield
    reset_tokenizer_state()


class FakeEncoding:
    """每个空白分隔的词计 1 个 Token，并记录执行所在线程。"""

    def __init__(self) -> None:
        self.threads: list[int] = []

    def encode_ordinary(self, text: str) -> list[int]:
        self.threads.append(threading.get_ident())
        return [0] * len(text.split())


def _patch_fake(monkeypatch: pytest.MonkeyPatch) -> FakeEncoding:
    import tiktoken

    fake = FakeEncoding()
    monkeypatch.setattr(tiktoken, "get_encoding", lambda name: fake)
    return fake


def _patch_broken(monkeypatch: pytest.MonkeyPatch, exc: Exception | None = None) -> list[int]:
    import tiktoken

    calls: list[int] = []

    def boom(name: str) -> Any:
        calls.append(1)
        raise exc or OSError("offline: cannot download cl100k_base")

    monkeypatch.setattr(tiktoken, "get_encoding", boom)
    return calls


def user(content: Any) -> dict[str, Any]:
    return {"role": "user", "content": content}


# --------------------------------------------------------------------- tiktoken 优先与退化路径


async def test_first_call_without_warmup_uses_tiktoken_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """冷启动未显式调用 warm_up_tokenizer 时，首次调用也必须确定性使用 tiktoken 而非启发式。"""
    _patch_fake(monkeypatch)
    # "hello world" -> FakeEncoding 为 2 Token；启发式 ceil(11/3) 则为 4 Token
    assert await estimate_text_tokens("hello world") == 2
    assert tokenizer_backend() == "tiktoken"
    got = await estimate_prompt_tokens([user("hello world")])
    assert got == REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS + 2


async def test_heuristic_when_tiktoken_fails_is_ceil_len_over_3_plus_message_overhead(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    calls = _patch_broken(monkeypatch)
    caplog.set_level(logging.WARNING, logger=LOGGER)
    messages = [user("abcdefghi"), {"role": "assistant", "content": "abcdefghij"}]  # 9 与 10 字符
    expected = REPLY_PRIMING_TOKENS + 2 * MESSAGE_OVERHEAD_TOKENS + 3 + 4
    assert await estimate_prompt_tokens(messages) == expected
    assert tokenizer_backend() == "heuristic"
    # 连续调用只告警一次、只尝试加载一次
    for _ in range(5):
        assert await estimate_prompt_tokens(messages) == expected
        assert await estimate_text_tokens("abcdef") == 2
    assert len(calls) == 1
    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "falling back" in warnings[0].getMessage()


async def test_heuristic_when_tiktoken_import_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import builtins

    real_import = builtins.__import__

    def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "tiktoken":
            raise ImportError("tiktoken is not installed")
        return real_import(name, *args, **kwargs)

    caplog.set_level(logging.WARNING, logger=LOGGER)
    monkeypatch.setattr(builtins, "__import__", fake_import)
    assert await estimate_text_tokens("abcdefghi") == 3
    assert tokenizer_backend() == "heuristic"
    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
    assert len(warnings) == 1


async def test_encode_failure_for_one_text_falls_back_for_that_text_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tiktoken

    class Picky:
        def encode_ordinary(self, text: str) -> list[int]:
            if "\ud800" in text:
                raise UnicodeEncodeError("utf-8", text, 0, 1, "surrogates not allowed")
            return [0] * len(text.split())

    monkeypatch.setattr(tiktoken, "get_encoding", lambda name: Picky())
    assert await estimate_text_tokens("a b c") == 3
    assert await estimate_text_tokens("ab\ud800cd") == 2  # ceil(5/3)
    assert tokenizer_backend() == "tiktoken"


# --------------------------------------------------------------------------- 边界输入与非字符串容错


async def test_empty_and_degenerate_inputs_never_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_broken(monkeypatch)
    assert await estimate_prompt_tokens([]) == REPLY_PRIMING_TOKENS
    assert (
        await estimate_prompt_tokens([user("")]) == REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS
    )
    assert await estimate_prompt_tokens([user(None)]) == (
        REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS
    )
    assert await estimate_text_tokens("") == 0
    assert await estimate_text_tokens(None) == 0
    # 非字符串入参亦永不抛异常
    assert await estimate_text_tokens(123456) == 2  # "123456" -> ceil(6/3)=2
    assert await estimate_text_tokens({"k": "v"}) > 0
    assert await estimate_prompt_tokens([object(), 42, None]) == (
        REPLY_PRIMING_TOKENS + 3 * MESSAGE_OVERHEAD_TOKENS
    )
    assert await estimate_prompt_tokens(None) == REPLY_PRIMING_TOKENS  # type: ignore[arg-type]


async def test_multimodal_and_non_string_content(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_broken(monkeypatch)
    content = [
        {"type": "text", "text": "abcdef"},  # 2
        {"type": "input_text", "text": "abc"},  # 1
        {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * 50_000}},
        {"type": "input_audio", "input_audio": {"data": "x"}},
        "xyz",  # 1
        12345,  # 非映射非字符串部件
    ]
    got = await estimate_prompt_tokens([user(content)])
    assert (
        got == REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS + 2 + 1 + 1 + 3 * NON_TEXT_PART_TOKENS
    )
    assert await estimate_prompt_tokens([user(12345)]) > REPLY_PRIMING_TOKENS
    assert await estimate_prompt_tokens([user({"a": {"b": [1, 2, 3]}})]) > REPLY_PRIMING_TOKENS


async def test_tools_tool_calls_and_extra_message_keys_are_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_broken(monkeypatch)
    plain = await estimate_prompt_tokens([user("hi")])
    with_tools = await estimate_prompt_tokens(
        [user("hi")], tools=[{"type": "function", "function": {"name": "get_weather"}}]
    )
    assert with_tools > plain
    tool_call_message = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
        ],
        "name": "bot",
    }
    assert await estimate_prompt_tokens([tool_call_message]) > (
        REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS
    )


async def test_pydantic_message_objects_are_supported(monkeypatch: pytest.MonkeyPatch) -> None:
    from fluxgate.api.v1.schemas import ChatMessage

    _patch_broken(monkeypatch)
    message = ChatMessage(role="user", content="abcdefghi")
    assert await estimate_prompt_tokens([message]) == (
        REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS + 3
    )


async def test_unserialisable_values_degrade_instead_of_raising(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_broken(monkeypatch)
    nested: Any = "x"
    for _ in range(5000):
        nested = [nested]
    got = await estimate_prompt_tokens([{"role": "user", "content": "ok", "extra": nested}])
    assert got >= REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS


async def test_very_long_input_is_supported(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_broken(monkeypatch)
    text = "a" * 3_000_000
    assert await estimate_text_tokens(text) == 1_000_000
    assert await estimate_prompt_tokens([user(text)]) == (
        REPLY_PRIMING_TOKENS + MESSAGE_OVERHEAD_TOKENS + 1_000_000
    )


# --------------------------------------------------------------------------- 线程池分流


async def test_large_inputs_are_offloaded_to_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _patch_fake(monkeypatch)
    main_thread = threading.get_ident()
    await estimate_text_tokens("small text", offload_threshold_chars=100)
    assert fake.threads[-1] == main_thread

    await estimate_text_tokens("word " * 100, offload_threshold_chars=100)
    assert fake.threads[-1] != main_thread

    fake.threads.clear()
    await estimate_prompt_tokens([user("word " * 100)], offload_threshold_chars=100)
    assert fake.threads and all(t != main_thread for t in fake.threads)
    fake.threads.clear()
    await estimate_prompt_tokens([user("word " * 10)], offload_threshold_chars=100)
    assert fake.threads and all(t == main_thread for t in fake.threads)


async def test_offload_threshold_defaults_to_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOKENIZER_OFFLOAD_THRESHOLD_CHARS", "50")
    fake = _patch_fake(monkeypatch)
    await estimate_text_tokens("a")
    await estimate_text_tokens("word " * 20)  # 100 字符 > 50
    assert fake.threads[-1] != threading.get_ident()


# --------------------------------------------------------------------- 慢加载超时退化与只告警一次


async def test_hanging_download_times_out_once_warns_once_and_never_blocks_subsequent_calls(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """离线黑洞网络卡死下载时：首次最多等待短窗口后告警退化，后续零等待；后台最终失败也不重复告警。"""
    import tiktoken

    release = threading.Event()

    def hanging(name: str) -> Any:
        release.wait(timeout=10)
        raise OSError("network unreachable after timeout")

    monkeypatch.setattr(tokenizer, "_FIRST_LOAD_WAIT_S", 0.03)
    monkeypatch.setattr(tiktoken, "get_encoding", hanging)
    caplog.set_level(logging.WARNING, logger=LOGGER)

    t0 = asyncio.get_running_loop().time()
    assert await estimate_text_tokens("hello world") == 4  # ceil(11/3)
    assert tokenizer_backend() == "heuristic"
    assert asyncio.get_running_loop().time() - t0 < 0.5

    # 第二次调用零等待
    t1 = asyncio.get_running_loop().time()
    assert await estimate_text_tokens("hello world") == 4
    assert asyncio.get_running_loop().time() - t1 < 0.02

    # 后台线程最终抛错退出，也不得再次输出第二次 WARNING
    release.set()
    await warm_up_tokenizer(timeout=1.0)
    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
    assert len(warnings) == 1


async def test_hanging_load_recovers_to_tiktoken_when_background_thread_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tiktoken

    release = threading.Event()
    fake = FakeEncoding()

    def slow_ok(name: str) -> FakeEncoding:
        release.wait(timeout=10)
        return fake

    monkeypatch.setattr(tokenizer, "_FIRST_LOAD_WAIT_S", 0.02)
    monkeypatch.setattr(tiktoken, "get_encoding", slow_ok)

    assert await estimate_text_tokens("hello world") == 4
    assert tokenizer_backend() == "heuristic"

    release.set()
    assert await warm_up_tokenizer(timeout=1.0) == "tiktoken"
    assert await estimate_text_tokens("hello world") == 2


async def test_stale_loader_result_is_discarded_after_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tiktoken

    release = threading.Event()
    monkeypatch.setattr(tokenizer, "_FIRST_LOAD_WAIT_S", 0.02)
    monkeypatch.setattr(
        tiktoken, "get_encoding", lambda name: (release.wait(10), FakeEncoding())[1]
    )
    await estimate_text_tokens("x")
    reset_tokenizer_state()
    release.set()
    await asyncio.sleep(0.05)
    assert tokenizer_backend() == "unresolved"


async def test_concurrent_first_calls_share_one_load(monkeypatch: pytest.MonkeyPatch) -> None:
    import tiktoken

    loads: list[int] = []

    def counting(name: str) -> FakeEncoding:
        loads.append(1)
        return FakeEncoding()

    monkeypatch.setattr(tiktoken, "get_encoding", counting)
    results = await asyncio.gather(*(estimate_text_tokens("a b c") for _ in range(30)))
    assert results == [3] * 30
    assert len(loads) == 1


# ----------------------------------------- M3 收尾：独立分词线程池隔离与启发式零线程切换


async def test_heuristic_mode_never_offloads_large_inputs_to_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_broken(monkeypatch)
    pool_calls: list[int] = []

    async def forbidden_pool(*_args: Any, **_kwargs: Any) -> int:
        pool_calls.append(1)
        raise AssertionError("heuristic mode must not offload to executor")

    monkeypatch.setattr(tokenizer, "_run_in_tokenizer_pool", forbidden_pool)
    big_text = "x" * 90_000
    assert await estimate_text_tokens(big_text, offload_threshold_chars=50) == 30_000
    assert (
        await estimate_prompt_tokens(
            [user(big_text)],
            tools=[{"type": "function", "function": {"name": "f", "desc": "y" * 5_000}}],
            offload_threshold_chars=50,
        )
        > 30_000
    )
    assert pool_calls == []


async def test_tiktoken_offloads_both_serialization_and_encoding_to_dedicated_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os

    assert tokenizer._TOKENIZER_EXECUTOR._max_workers == min(8, os.cpu_count() or 4)

    encode_thread_names: list[str] = []
    dump_thread_names: list[str] = []

    class NamedFakeEncoding:
        def encode_ordinary(self, text: str) -> list[int]:
            encode_thread_names.append(threading.current_thread().name)
            return [0] * max(1, len(text) // 10)

    class CustomToolPayload:
        def __str__(self) -> str:
            dump_thread_names.append(threading.current_thread().name)
            return "tool_schema_field " * 50

    import tiktoken

    monkeypatch.setattr(tiktoken, "get_encoding", lambda _name: NamedFakeEncoding())

    # 超阈值复杂请求：tools 与非字符串字段序列化 + 分词均运行在独立 fluxgate-tok-* 线程
    huge_tools = [{"type": "function", "payload": CustomToolPayload(), "pad": "z" * 500}]
    await estimate_prompt_tokens([user("hello")], tools=huge_tools, offload_threshold_chars=100)
    assert dump_thread_names and all(n.startswith("fluxgate-tok") for n in dump_thread_names)
    assert encode_thread_names and all(n.startswith("fluxgate-tok") for n in encode_thread_names)

    # estimate_text_tokens 传入超阈值非字符串对象时同样在独立线程池内序列化并分词
    dump_thread_names.clear()
    encode_thread_names.clear()
    await estimate_text_tokens(
        {"big": "v" * 500, "custom": CustomToolPayload()}, offload_threshold_chars=100
    )
    assert dump_thread_names and all(n.startswith("fluxgate-tok") for n in dump_thread_names)
    assert encode_thread_names and all(n.startswith("fluxgate-tok") for n in encode_thread_names)
