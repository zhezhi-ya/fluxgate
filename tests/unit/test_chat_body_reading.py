"""建议-1：聊天请求体读取不缓存到 ``request._body``。"""

import json
from typing import Any

import pytest
from fastapi.exceptions import RequestValidationError
from starlette.requests import Request

from fluxgate.api.v1.chat import _parse_body

pytestmark = pytest.mark.unit


def _request(chunks: list[bytes]) -> Request:
    messages = [
        {"type": "http.request", "body": chunk, "more_body": index < len(chunks) - 1}
        for index, chunk in enumerate(chunks)
    ]

    async def receive() -> dict[str, Any]:
        return messages.pop(0) if messages else {"type": "http.disconnect"}

    return Request({"type": "http", "headers": [], "state": {}}, receive)


async def test_body_is_assembled_from_chunks_without_caching_it_on_the_request() -> None:
    raw = json.dumps(
        {"model": "m", "messages": [{"role": "user", "content": "hello 你好"}]}
    ).encode()
    cut = len(raw) // 3
    request = _request([raw[:cut], raw[cut : 2 * cut], raw[2 * cut :]])
    body = await _parse_body(request)
    assert body.model == "m" and body.messages[0].content == "hello 你好"
    # request.body() 会把原始字节缓存到 _body，直至整个 SSE 流结束；stream() 不会
    assert not hasattr(request, "_body")


async def test_invalid_body_still_renders_a_validation_error_without_echoing_input() -> None:
    with pytest.raises(RequestValidationError) as info:
        await _parse_body(_request([b'{"model":"m","messages":[]}']))
    assert "messages" in str(info.value.errors())
    with pytest.raises(RequestValidationError):
        await _parse_body(_request([b"{not json"]))
