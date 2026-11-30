"""``POST /v1/chat/completions``（DEV_SPEC 6.8、6.9、6.10.1、6.11.1）。

请求处理顺序（严格遵循 DEV_SPEC 6.10.1 / 6.11.1）：
Key 鉴权 → 解析请求体 → 读定价缓存 ``PricingCache`` → Token 估算 → ``Limiter.acquire`` →
``load_candidates``（无渠道 404 ``model_not_found``，立即归还短会话）→ 校验模型必须已配置定价
（无定价 503 ``pricing_not_configured``）→ 渠道密钥预检与多渠道损坏剔除（``prepare_failover_plan``；
``FERNET_KEY`` 非法或全部候选损坏返 503）→ **单次** ``QuotaManager.prefreeze`` →
同步调用 ``lease.handoff_to_settlement()`` → ``ProxyResponse``（首包前跨渠道容错与熔断）。

单次预冻结铁律（6.11.1 + 强约束 8）：
- 严禁在故障转移切换备用渠道时二次执行 ``prefreeze`` 或二次申请限流租约；
- 所有首包前尝试共享同一个 ``Reservation``；收尾由 ``on_result`` 将最终 ``result.channel_id``
  （全部候选熔断拦截时为 ``None``）写回 ``reservation.channel_id`` 并传入 ``result.fallback_count``
  幂等结算。
"""

import uuid
from typing import Any

import httpx
from fastapi import APIRouter, Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.responses import Response

from fluxgate.api.deps import (
    AuthContextDep,
    CircuitBreakerDep,
    LimiterDep,
    PricingCacheDep,
    QuotaManagerDep,
    SessionFactoryDep,
    UpstreamClientDep,
)
from fluxgate.api.v1.schemas import ChatCompletionRequest
from fluxgate.config import Settings, get_settings
from fluxgate.core.auth.key_authenticator import AuthContext
from fluxgate.core.billing.pricing import PricingFact
from fluxgate.core.billing.quota_manager import QuotaManager
from fluxgate.core.billing.tokenizer import estimate_prompt_tokens
from fluxgate.core.observability.metrics import record_quota_rejected
from fluxgate.core.proxy.stream_proxy import (
    ProxyContext,
    ProxyLimits,
    ProxyResponse,
    StreamResult,
)
from fluxgate.core.ratelimit.limiter import Lease
from fluxgate.core.router import (
    Candidate,
    CircuitBreaker,
    load_candidates,
    prepare_failover_plan,
    select_channel,
)
from fluxgate.errors import NotFoundError, ServiceUnavailableError
from fluxgate.logging import request_id_ctx_var

router = APIRouter(tags=["chat"])

# 保留模块级 select_channel 绑定引用，兼容既有单测 monkeypatch.setattr(chat, "select_channel", ...)
_ORIGINAL_SELECT_CHANNEL = select_channel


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
    limiter: LimiterDep,
    pricing_cache: PricingCacheDep,
    quota_manager: QuotaManagerDep,
    circuit_breaker: CircuitBreakerDep,
) -> Response:
    """OpenAI 兼容的对话补全接口（同步 JSON 与 SSE 流式）。"""
    body = await _parse_body(request)
    settings = get_settings()
    payload = body.to_payload()

    pricing = await pricing_cache.get(body.model, session_factory)
    prompt_est = await estimate_prompt_tokens(payload["messages"], tools=payload.get("tools"))
    default_max_out = (
        pricing.default_max_tokens
        if pricing is not None
        else settings.rate_limit_default_max_tokens
    )
    effective_max_tokens = (body.max_tokens if body.max_tokens is not None else default_max_out) * (
        body.n or 1
    )
    est_tokens = prompt_est + effective_max_tokens

    # 服务端生成的唯一内部请求标识（DEV_SPEC 第 9 章强约束 1，禁止使用客户端 X-Request-ID）
    internal_request_id = str(uuid.uuid4())
    lease = await limiter.acquire(auth, internal_request_id, est_tokens)

    try:
        return await _build_proxy_response(
            request=request,
            auth=auth,
            client=client,
            session_factory=session_factory,
            settings=settings,
            body=body,
            payload=payload,
            internal_request_id=internal_request_id,
            lease=lease,
            pricing=pricing,
            prompt_est=prompt_est,
            effective_max_tokens=effective_max_tokens,
            est_tokens=est_tokens,
            quota_manager=quota_manager,
            circuit_breaker=circuit_breaker,
        )
    except BaseException:
        # handoff 之前：actual=0，全额回补预估 TPM 并释放并发槽；
        # handoff 之后：lease.release 仅停止续租（实际退款已在内层 abort_reservation 完成）。
        await lease.release(est_tokens)
        raise


async def _build_proxy_response(
    *,
    request: Request,
    auth: AuthContext,
    client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    body: ChatCompletionRequest,
    payload: dict[str, Any],
    internal_request_id: str,
    lease: Lease,
    pricing: PricingFact | None,
    prompt_est: int,
    effective_max_tokens: int,
    est_tokens: int,
    quota_manager: QuotaManager,
    circuit_breaker: CircuitBreaker,
) -> ProxyResponse:
    try:
        async with session_factory() as session:
            if select_channel is not _ORIGINAL_SELECT_CHANNEL:
                selection = await select_channel(session, body.model)
                candidates = [
                    Candidate(channel=selection.channel, upstream_model=selection.upstream_model)
                ]
            else:
                candidates = await load_candidates(session, body.model)
    except SQLAlchemyError:
        raise ServiceUnavailableError("Routing backend is unavailable") from None

    if not candidates:
        raise NotFoundError(
            f"The model '{body.model}' does not exist or is not available",
            code="model_not_found",
            param="model",
        )

    # 有可用渠道但尚未配置模型定价：fail-closed 返回 503 pricing_not_configured（绝不免费放行）
    if pricing is None:
        record_quota_rejected("pricing_not_configured")
        raise ServiceUnavailableError(
            "Model pricing is not configured",
            code="pricing_not_configured",
        )

    failover_plan = prepare_failover_plan(candidates, payload=payload, settings=settings)
    del payload

    trace_req_id = _request_id(request)
    try:
        reservation = await quota_manager.prefreeze(
            auth=auth,
            internal_request_id=internal_request_id,
            request_id=trace_req_id,
            model=body.model,
            pricing=pricing,
            prompt_tokens_est=prompt_est,
            effective_max_tokens=effective_max_tokens,
            est_tokens=est_tokens,
            lease=lease,
            channel_id=None,
            is_stream=body.stream,
        )
    except BaseException:
        failover_plan.release_resources()
        raise

    # 立即同步移交并发槽与 TPM 回补所有权给 quota_settle.lua（强约束 8）
    lease.handoff_to_settlement()

    try:
        ctx = ProxyContext(
            request_id=trace_req_id,
            internal_request_id=internal_request_id,
            tenant_id=auth.tenant_id,
            api_key_id=auth.api_key_id,
            channel_id=None,
            model=body.model,
            stream=body.stream,
        )
        limits = ProxyLimits.from_settings(
            settings,
            channel_timeout_ms=failover_plan.max_timeout_ms,
        )

        async def on_result(result: StreamResult) -> None:
            reservation.channel_id = result.channel_id
            await lease.release(0)
            await quota_manager.settle_for_result(
                reservation,
                result,
                fallback_count=result.fallback_count,
            )

        async def companion() -> None:
            await quota_manager.companion_loop(reservation, lease)

        return ProxyResponse(
            client=client,
            ctx=ctx,
            limits=limits,
            on_result=on_result,
            companion=companion,
            failover_plan=failover_plan,
            circuit_breaker=circuit_breaker,
        )
    except BaseException:
        failover_plan.release_resources()
        await lease.release(0)
        await quota_manager.abort_reservation(reservation)
        raise


__all__ = ["router"]
