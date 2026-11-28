"""测试支撑的假上游 chunk 必须是合法的 OpenAI 协议载荷（可被官方 SDK 模型校验）。"""

import json

import pytest
from openai.types.chat import ChatCompletionChunk

from dataplane_support import make_chunk, make_sse_stream, parse_sse_data

pytestmark = pytest.mark.unit


def test_make_chunk_variants_validate_against_the_official_sdk_models() -> None:
    for chunk in (
        make_chunk(None, role=True),
        make_chunk("hi"),
        make_chunk(None, finish="stop"),
    ):
        parsed = ChatCompletionChunk.model_validate(chunk)
        assert isinstance(parsed.created, int)


def test_make_sse_stream_events_all_validate_including_usage() -> None:
    events = [e for e in parse_sse_data(make_sse_stream(["a", "b"])) if e != "[DONE]"]
    assert len(events) == 5  # role + 2 tokens + finish + usage
    chunks = [ChatCompletionChunk.model_validate(json.loads(e)) for e in events]
    assert chunks[-1].usage is not None and chunks[-1].choices == []
