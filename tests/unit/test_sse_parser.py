"""SSE 增量解析器与流计量测试：任意切分、多事件、注释、CRLF、上限保护。"""

import json

import pytest

from dataplane_support import make_sse_stream, parse_sse_data
from fluxgate.core.proxy.sse import (
    SSEParser,
    SSEProtocolError,
    StreamMeter,
    UpstreamEventError,
    extract_usage,
)

pytestmark = pytest.mark.unit

SAMPLE = (
    b": heartbeat\n\n"
    b'data: {"a":1}\n\n'
    b"data: line1\ndata: line2\n\n"
    b"event: ping\nid: 7\ndata:no-space\n\n"
    b"data: \xe4\xbd\xa0\xe5\xa5\xbd\r\n\r\n"
    b"data:\r\rdata: [DONE]\n\n"
)
EXPECTED = ['{"a":1}', "line1\nline2", "no-space", "你好", "", "[DONE]"]


def _all(parser: SSEParser, chunks: list[bytes]) -> list[str]:
    events: list[str] = []
    for chunk in chunks:
        events.extend(event.data for event in parser.feed(chunk))
    return events


def test_parses_whole_buffer() -> None:
    assert _all(SSEParser(1 << 20), [SAMPLE]) == EXPECTED


@pytest.mark.parametrize("size", [1, 2, 3, 5, 8, 13])
def test_parsing_is_independent_of_chunk_boundaries(size: int) -> None:
    chunks = [SAMPLE[i : i + size] for i in range(0, len(SAMPLE), size)]
    assert _all(SSEParser(1 << 20), chunks) == EXPECTED


def test_every_single_split_point_gives_the_same_events() -> None:
    for cut in range(1, len(SAMPLE)):
        assert _all(SSEParser(1 << 20), [SAMPLE[:cut], SAMPLE[cut:]]) == EXPECTED, cut


def test_lone_cr_at_chunk_end_waits_for_a_possible_lf() -> None:
    parser = SSEParser(1024)
    assert _all(parser, [b"data: x\r\n\r", b"\n"]) == ["x"]  # \r\n\r + \n
    assert _all(SSEParser(1024), [b"data: y\r", b"\n\r\n"]) == ["y"]


def test_event_without_data_field_is_not_emitted() -> None:
    assert _all(SSEParser(1024), [b"event: x\nid: 1\n\n: c\n\n"]) == []


def test_line_over_the_limit_is_a_protocol_error() -> None:
    parser = SSEParser(64)
    with pytest.raises(SSEProtocolError):
        parser.feed(b"data: " + b"x" * 200 + b"\n\n")


def test_unterminated_line_over_the_limit_is_a_protocol_error() -> None:
    parser = SSEParser(64)
    parser.feed(b"data: " + b"x" * 30)
    with pytest.raises(SSEProtocolError):
        parser.feed(b"y" * 100)  # 仍没有换行，缓冲超限


def test_many_short_data_lines_over_event_limit_is_a_protocol_error() -> None:
    parser = SSEParser(100)
    with pytest.raises(SSEProtocolError):
        # 每行 66 字节（未超单行上限），但同一事件累计 122 字节 > 100
        parser.feed((b"data: " + b"x" * 60 + b"\n") * 2)


def test_meter_extracts_usage_text_and_done_from_a_realistic_stream() -> None:
    meter = StreamMeter()
    for event in SSEParser(1 << 20).feed(make_sse_stream(["Hel", "lo", "你好"], prompt_tokens=11)):
        meter.on_event(event)
    assert meter.done
    assert meter.usage is not None
    assert (meter.usage.prompt_tokens, meter.usage.completion_tokens) == (11, 3)
    assert meter.output_text == "Hello你好"
    assert meter.output_text_len == 7


def test_meter_counts_all_choices_and_ignores_non_json_data() -> None:
    meter = StreamMeter()
    events = SSEParser(1 << 20).feed(
        b'data: {"choices":[{"delta":{"content":"ab"}},{"delta":{"content":"c"}}]}\n\n'
        b"data: not-json\n\n"
        b'data: {"choices":[{"delta":{"content":null}}]}\n\n'
    )
    for event in events:
        meter.on_event(event)
    assert meter.output_text_len == 3 and not meter.done


def test_meter_rejects_error_object_only_as_first_event() -> None:
    first = StreamMeter()
    with pytest.raises(UpstreamEventError):
        first.on_event(next(iter(SSEParser(1024).feed(b'data: {"error":{"message":"x"}}\n\n'))))
    later = StreamMeter()
    for event in SSEParser(1024).feed(b'data: {"choices":[]}\n\ndata: {"error":{"m":1}}\n\n'):
        later.on_event(event)  # 首个事件之后的 error 对象不当作首包失败


@pytest.mark.parametrize(
    "usage",
    [
        {"prompt_tokens": True, "completion_tokens": 1},
        {"prompt_tokens": -1, "completion_tokens": 1},
        {"prompt_tokens": "3", "completion_tokens": 1},
        {"completion_tokens": 1},
    ],
)
def test_extract_usage_rejects_malformed_usage(usage: dict[str, object]) -> None:
    assert extract_usage({"usage": usage}) is None


def test_extract_usage_defaults_total() -> None:
    usage = extract_usage({"usage": {"prompt_tokens": 2, "completion_tokens": 3}})
    assert usage is not None and usage.total_tokens == 5


def test_test_helper_matches_reference_parser() -> None:
    raw = make_sse_stream(["a", "b"], comment_heartbeat=True)
    assert [e.data for e in SSEParser(1 << 20).feed(raw)] == parse_sse_data(raw)
    assert json.loads(parse_sse_data(raw)[1])["choices"][0]["delta"]["content"] == "a"
