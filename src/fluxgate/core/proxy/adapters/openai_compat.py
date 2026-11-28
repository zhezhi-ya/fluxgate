"""OpenAI 兼容协议适配器（DEV_SPEC 6.8 “上游请求构造”）。

请求体：只透传白名单字段，``model`` 替换为 ``upstream_model``；``stream=true`` 时强制
``stream_options.include_usage=true``（客户端传入的其他 ``stream_options`` 键一律丢弃）；
非流式请求不携带 ``stream_options``（OpenAI 对其报错）。

请求头：**全部重新构造**——``Authorization`` 用解密后的渠道密钥，不透传客户端的任何头
（``Authorization`` / ``Host`` / ``X-Mock-*`` / ``Cookie`` / ``X-Forwarded-*`` 等）；``Host`` 由
httpx 依 URL 生成。``Accept-Encoding: identity``：避免上游压缩破坏 SSE 逐 chunk 低延迟透传。

URL：``base_url`` 路径为空（如 ``http://mock:8001``）时补 ``/v1/chat/completions``；已带路径
（如 ``https://api.deepseek.com/v1``）时补 ``/chat/completions``。
"""

import json
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from fluxgate.core.proxy.adapters.base import ProviderAdapter, UpstreamRequest

# DEV_SPEC 6.8 上游请求体字段白名单（``model`` 单独处理）
UPSTREAM_BODY_WHITELIST: tuple[str, ...] = (
    "messages",
    "stream",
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
)

USER_AGENT = "FluxGate/0.1"


def chat_completions_url(base_url: str) -> str:
    """由渠道 ``base_url`` 推导上游 chat completions 端点。"""
    base = base_url.rstrip("/")
    if urlsplit(base).path:
        return f"{base}/chat/completions"
    return f"{base}/v1/chat/completions"


class OpenAICompatAdapter(ProviderAdapter):
    """OpenAI Chat Completions 兼容上游（DeepSeek / 通义兼容模式 / OpenAI 等）。"""

    provider_type = "openai_compat"

    def build_request(
        self,
        *,
        base_url: str,
        api_key: str,
        upstream_model: str,
        payload: Mapping[str, Any],
    ) -> UpstreamRequest:
        stream = bool(payload.get("stream", False))
        body: dict[str, Any] = {"model": upstream_model}
        for key in UPSTREAM_BODY_WHITELIST:
            if key in payload and payload[key] is not None:
                body[key] = payload[key]
        body["stream"] = stream
        if stream:
            body["stream_options"] = {"include_usage": True}
        else:
            body.pop("stream_options", None)

        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
            "Accept-Encoding": "identity",
            "User-Agent": USER_AGENT,
        }
        return UpstreamRequest(
            url=chat_completions_url(base_url),
            headers=headers,
            body=json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            stream=stream,
        )
