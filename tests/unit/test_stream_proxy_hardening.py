"""M2 收尾修复：流式代理加固的纯单元测试（不依赖真实 socket；socket 级用例在 socket 测试文件）。"""

from collections.abc import AsyncIterator

import httpx
import pytest

from fluxgate.core.proxy.adapters.base import UpstreamRequest
from fluxgate.core.proxy.sse import (
    OUTPUT_TEXT_RETAIN_LIMIT,
    SSEParser,
    SSEProtocolError,
    StreamMeter,
)
from fluxgate.core.proxy.stream_proxy import (
    ProxyContext,
    ProxyLimits,
    ProxyResponse,
    record_non_stream_output,
)

pytestmark = pytest.mark.unit

NOISE_LINES = [b": keep-alive\n\n", b"event: ping\n\n", b"id: 7\n", b"retry: 1000\n\n"]


def _dummy_response(limits: ProxyLimits) -> ProxyResponse:
    return ProxyResponse(
        client=httpx.AsyncClient(),
        upstream=UpstreamRequest(url="http://example.invalid/x", headers={}, body=b"", stream=True),
        ctx=ProxyContext("rid", "iid", 1, 2, 3, "m", True),
        limits=limits,
    )


# --------------------------------------------------------------------------- 严重-1：首包前缓冲上限


@pytest.mark.parametrize("line", NOISE_LINES)
async def test_read_first_event_stops_pulling_after_the_buffer_cap(line: bytes) -> None:
    limits = ProxyLimits(3.0, 5.0, 5.0, max_sse_line_bytes=2048, max_response_bytes=1 << 20)
    assert limits.first_event_buffer_limit == 4096
    pulled = 0
    piece = line * 50

    async def noise() -> AsyncIterator[bytes]:
        nonlocal pulled
        while True:  # 恶意上游：永不发 data 事件
            pulled += 1
            yield piece

    response = _dummy_response(limits)
    with pytest.raises(SSEProtocolError):
        await response._read_first_event(noise(), SSEParser(2048), StreamMeter())  # noqa: SLF001
    # 内存不增长：超过上限后立刻停止拉取（最多多读一个 chunk）
    assert pulled * len(piece) <= limits.first_event_buffer_limit + len(piece)
    assert pulled < 20


async def test_legit_first_event_after_comments_within_cap_is_still_accepted() -> None:
    limits = ProxyLimits(3.0, 5.0, 5.0, max_sse_line_bytes=2048, max_response_bytes=1 << 20)

    async def stream() -> AsyncIterator[bytes]:
        yield b": keep-alive\n\n" * 100  # 1400 字节注释，未超 4096
        yield b'data: {"choices":[{"delta":{"content":"a"}}]}\n\n'

    first = await _dummy_response(limits)._read_first_event(  # noqa: SLF001
        stream(), SSEParser(2048), StreamMeter()
    )
    assert first.endswith(b'"a"}}]}\n\n')


# --------------------------------------------------------------------------- 严重-3：文本记录与截断


def test_meter_add_text_counts_everything_but_retains_a_bounded_prefix() -> None:
    meter = StreamMeter()
    meter.add_text("")
    chunk = "x" * (OUTPUT_TEXT_RETAIN_LIMIT // 2 + 1)
    for _ in range(4):
        meter.add_text(chunk)
    assert meter.output_text_len == 4 * len(chunk)  # 计数不受截断影响
    assert OUTPUT_TEXT_RETAIN_LIMIT <= len(meter.output_text) <= 2 * len(chunk)
    assert len(meter.output_text) < meter.output_text_len


def test_non_stream_output_recorder_reuses_the_meter_logic() -> None:
    meter = StreamMeter()
    record_non_stream_output(
        meter,
        {
            "choices": [
                {"message": {"content": "ab"}},
                {"message": {"content": None}},
                {"message": "bogus"},
                "bogus",
                {"message": {"content": "c"}},
            ]
        },
    )
    assert (meter.output_text, meter.output_text_len) == ("abc", 3)
    record_non_stream_output(meter, {"choices": "bogus"})
    record_non_stream_output(meter, [])
    assert meter.output_text == "abc"
