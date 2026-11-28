"""``POST /v1/chat/completions``（DEV_SPEC 6.8）。

Key 鉴权 → 渠道选择 → 构造上游请求 → SSE/JSON 代理。

注意事项：

- 只使用 **Key 鉴权**（不挂管理员鉴权）；鉴权依赖先于请求体解析与校验（无 Key 的坏 JSON 返回
  401 而不是 422，因此请求体由处理函数在鉴权之后手动解析）。
- 鉴权与渠道选择各用**独立短会话**，查询完立即归还 MySQL 连接，绝不在流式响应期间占用。
- 渠道密钥仅在本函数内解密并只写入上游 ``Authorization`` 头；解密失败 / 主密钥缺失 → 503（不泄密）。
- 返回 ``ProxyResponse``：上游请求、首包前判定、透传、断连处理、收尾均在其 ASGI 调用内完成。
"""

import uuid

from fastapi import APIRouter, Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from starlette.responses import Response

from fluxgate.api.deps import AuthContextDep, SessionFactoryDep, UpstreamClientDep
from fluxgate.api.v1.schemas import ChatCompletionRequest
from fluxgate.config import get_settings
from fluxgate.core.crypto import decrypt_secret
from fluxgate.core.proxy.adapters import get_adapter
from fluxgate.core.proxy.stream_proxy import ProxyContext, ProxyLimits, ProxyResponse
from fluxgate.core.router import select_channel
from fluxgate.errors import ServiceUnavailableError
from fluxgate.logging import request_id_ctx_var

router = APIRouter(tags=["chat"])


def _request_id(request: Request) -> str:
    value = getattr(request.state, "request_id", None)
    if isinstance(value, str) and value:
        return value
    return request_id_ctx_var.get() or ""


async def _read_body(request: Request) -> bytes:
    """分块读取请求体而不写入 ``request._body`` 缓存（缓存会让原始字节活到整个 SSE 流结束）。"""
    return b"".join([chunk async for chunk in request.stream()])


async def _parse_body(request: Request) -> ChatCompletionRequest:
    """鉴权之后解析并校验请求体；失败渲染为 OpenAI 兼容 422（不回显请求内容）。"""
    raw = await _read_body(request)
    try:
        return ChatCompletionRequest.model_validate_json(raw)
    except ValidationError as exc:
        raise RequestValidationError(
            exc.errors(include_url=False, include_context=False, include_input=False)
        ) from None


@router.post(
    "/chat/completions",
    response_model=None,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": {"type": "object"}}},
        }
    },
)
async def create_chat_completion(
    request: Request,
    auth: AuthContextDep,
    client: UpstreamClientDep,
    session_factory: SessionFactoryDep,
) -> Response:
    """OpenAI 兼容的对话补全接口（同步 JSON 与 SSE 流式）。"""
    body = await _parse_body(request)
    settings = get_settings()
    try:
        async with session_factory() as session:
            selection = await select_channel(session, body.model)
    except SQLAlchemyError:
        raise ServiceUnavailableError("Routing backend is unavailable") from None

    channel = selection.channel
    adapter = get_adapter(channel.provider_type)
    api_key = decrypt_secret(channel.api_key_enc, settings=settings)
    upstream = adapter.build_request(
        base_url=channel.base_url,
        api_key=api_key,
        upstream_model=selection.upstream_model,
        payload=body.to_payload(),
    )
    del api_key

    ctx = ProxyContext(
        request_id=_request_id(request),
        # 服务端生成：M4 账务 request_id 只能由它派生（强约束 1），绝不使用客户端 X-Request-ID
        internal_request_id=str(uuid.uuid4()),
        tenant_id=auth.tenant_id,
        api_key_id=auth.api_key_id,
        channel_id=channel.id,
        model=body.model,
        stream=body.stream,
    )
    return ProxyResponse(
        client=client,
        upstream=upstream,
        ctx=ctx,
        limits=ProxyLimits.from_settings(settings, channel_timeout_ms=channel.timeout_ms),
    )


__all__ = ["router"]
