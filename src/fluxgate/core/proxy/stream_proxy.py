"""SSE 流式反向代理核心（DEV_SPEC 6.3、6.4、6.8；M2 范围：不含限流/计费/缓存/熔断/重试）。

设计要点（对应契约条目）：

* **首包前不回头**：流式时先与上游建立连接并读到**第一个完整的 SSE 数据事件**，之后才向客户端发
  ``200`` 与响应头。首包前的任何失败都映射为 HTTP 错误响应
  （429/4xx/502/503/504），**绝不会是 200**。
  错误体永远使用固定文案，不含上游原文、密钥或内部地址。
* **透传保真**：逐 chunk 按上游字节原样转发（不重新序列化 JSON）；
  ``SSEParser``/``StreamMeter`` 只处理
  副本以抽取 ``usage`` 与累计输出文本。非流式直接返回上游 JSON 字节，不改写 ``model``。
  ``[DONE]`` 事件（含结尾空行）之后的字节**一律不转发并丢弃**、也不参与计量（``sse.scan_chunk``），
  因此无论上游字节如何被 TCP 切分，转发内容与计量结果都相同。
* **首包后断流**：上游中途断开/停滞/协议错误时安全结束客户端流（不挂起、不重试），
  ``outcome=upstream_aborted``（协议错误为 ``upstream_error``）。**SDK 可见的截断**：HTTP 200 与
  已发出的数据无法撤回，而官方 SDK 对“缺少 ``[DONE]`` 的正常 EOF”不报错，
  会把被截断的回复当成完整回复。因此结束客户端流之前，先发一个**脱敏**的 SSE 错误事件
  ``data: {"error":{"message":"The upstream stream was interrupted.","type":"upstream_error",
  "code":"upstream_aborted"}}\\n\\n``（固定文案，不含上游原文/地址/密钥），
  **不发 ``[DONE]``**，再正常结束响应；官方 SDK 的流迭代会因此抛出 ``APIError``。
  已发出的字节若停在事件中间，先补 ``\\n\\n`` 使错误事件独立成帧。
  客户端已断开时不再尝试写错误事件；写错误事件失败不影响收尾
  （日志、连接回收、``StreamResult`` 与不发错误事件时完全一致）。
* **断连语义**：``ProxyResponse`` 自己实现 ASGI ``__call__``，并发监听
  ``http.disconnect``；断开即取消
  代理任务，其 ``finally`` 同步关闭上游连接（不依赖异步生成器的 GC/finalizer，因此关闭是确定性的）。
  收尾（关闭上游 + 记录 ``StreamResult`` + 结构化日志）放进独立 Task 并用 ``asyncio.shield`` 保护，
  不会被二次取消打断。
* ``StreamResult`` 为 M4 预留（outcome 四态、usage、usage_source、output_text_len、
  ttft_ms、latency_ms）；
  M2 仅输出 ``event=proxy_result`` 日志，M4 可通过 ``on_result`` 回调接入结算。
"""

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, MutableMapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

import httpx
from starlette.responses import JSONResponse, Response
from starlette.types import Receive, Scope, Send

from fluxgate.config import Settings
from fluxgate.core.proxy.adapters.base import UpstreamRequest
from fluxgate.core.proxy.safe_network import UpstreamAddressBlockedError
from fluxgate.core.proxy.sse import (
    SSEParser,
    SSEProtocolError,
    StreamMeter,
    UpstreamEventError,
    Usage,
    extract_usage,
    scan_chunk,
)
from fluxgate.errors import build_error_payload

logger = logging.getLogger(__name__)

SSE_CONTENT_TYPE = "text/event-stream; charset=utf-8"
# 首包后上游异常终止时发给客户端的脱敏错误事件（固定文案；不含上游原文/地址/密钥；其后不发 [DONE]）
UPSTREAM_INTERRUPTED_EVENT = (
    b'data: {"error":{"message":"The upstream stream was interrupted.",'
    b'"type":"upstream_error","code":"upstream_aborted"}}\n\n'
)
# 客户端在首包前断开时没有任何响应发出，日志中沿用 nginx 的 499 约定
CLIENT_CLOSED_STATUS = 499
_UPSTREAM_CLOSE_TIMEOUT_S = 5.0
_RETRY_AFTER_RE = re.compile(r"^\d{1,6}$")

# 收尾任务的强引用：防止独立 Task 在完成前被 GC
_BACKGROUND_TASKS: set["asyncio.Future[None]"] = set()
# 停机时等待在途收尾任务（关闭上游 + 记录结果 + 结算回调）完成的默认上限（秒）
DEFAULT_DRAIN_TIMEOUT_S = 15.0


def _on_background_done(task: "asyncio.Future[None]") -> None:
    """收尾任务结束回调：移出强引用集合，并消费其异常（外层被二次取消后无人 await 它）。"""
    _BACKGROUND_TASKS.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error("Proxy finalize task failed", exc_info=exc)


async def drain_background_tasks(timeout: float = DEFAULT_DRAIN_TIMEOUT_S) -> int:
    """等待当前事件循环内所有在途收尾任务完成（最多 ``timeout`` 秒），返回仍未完成的数量。

    网关停机（lifespan 的 ``finally``）必须**先**调用它，再关闭 upstream client / Redis / MySQL：
    优雅停机时被取消的流会进入 shield 保护的收尾（M4 在此结算额度），若依赖的连接池已被提前关闭，
    结算会失败。
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(timeout, 0.0)
    while True:
        pending = [t for t in _BACKGROUND_TASKS if not t.done() and t.get_loop() is loop]
        if not pending:
            return 0
        remaining = deadline - loop.time()
        if remaining <= 0:
            logger.warning(
                "Shutdown drain timed out with %d unfinished finalize task(s)", len(pending)
            )
            return len(pending)
        await asyncio.wait(pending, timeout=remaining)


class Outcome(StrEnum):
    """一次代理请求的结果四态（DEV_SPEC 6.8）。"""

    COMPLETED = "completed"
    CLIENT_DISCONNECTED = "client_disconnected"
    UPSTREAM_ABORTED = "upstream_aborted"
    UPSTREAM_ERROR = "upstream_error"


class ResultUsageSource(StrEnum):
    """用量来源：上游返回 / tiktoken 估算（M4）/ 无。"""

    UPSTREAM = "upstream"
    ESTIMATED = "estimated"
    NONE = "none"


@dataclass(slots=True, frozen=True)
class StreamResult:
    """代理结果（为 M4 结算预留；M2 仅日志输出）。``output_text`` 不进日志。"""

    outcome: Outcome
    status: int
    usage: Usage | None
    usage_source: ResultUsageSource
    output_text_len: int
    ttft_ms: int | None
    latency_ms: int
    output_text: str = field(default="", repr=False)


@dataclass(slots=True, frozen=True)
class ProxyContext:
    """一次代理请求的标识信息（日志与 M4 结算使用；不含密钥与消息内容）。

    ``internal_request_id`` 由服务端 ``uuid4`` 生成；账务 ``request_id`` 只能由它派生
    （DEV_SPEC 9 章强约束 1），``request_id`` 仅用于链路追踪。
    """

    request_id: str
    internal_request_id: str
    tenant_id: int
    api_key_id: int
    channel_id: int
    model: str
    stream: bool


@dataclass(slots=True, frozen=True)
class ProxyLimits:
    """代理运行参数（来自 ``Settings``）。"""

    first_byte_timeout_s: float
    chunk_read_timeout_s: float
    pool_timeout_s: float
    max_sse_line_bytes: int
    max_response_bytes: int
    drain_timeout_s: float = 1.0
    client_write_timeout_s: float = 60.0

    @property
    def first_event_buffer_limit(self) -> int:
        """首个数据事件之前允许缓冲的上游字节上限（防止只发注释/心跳行的上游撑爆内存）。

        合法的首个事件至多 ``max_sse_line_bytes``，再留一倍余量给前置注释/心跳行。
        """
        return min(self.max_response_bytes, 2 * self.max_sse_line_bytes)

    @classmethod
    def from_settings(cls, settings: Settings, *, channel_timeout_ms: int) -> "ProxyLimits":
        return cls(
            first_byte_timeout_s=channel_timeout_ms / 1000.0,
            chunk_read_timeout_s=settings.upstream_stream_read_timeout_seconds,
            pool_timeout_s=settings.upstream_pool_timeout_seconds,
            max_sse_line_bytes=settings.upstream_max_sse_line_bytes,
            max_response_bytes=settings.upstream_max_response_bytes,
            client_write_timeout_s=settings.upstream_client_write_timeout_seconds,
        )


class ProxyFailure(Exception):
    """首包前失败：携带可直接返回给客户端的**已清洗**错误（固定文案）。"""

    def __init__(
        self,
        *,
        status: int,
        error_type: str,
        code: str,
        message: str,
        reason: str,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(reason)
        self.status = status
        self.error_type = error_type
        self.code = code
        self.message = message
        self.reason = reason  # 仅用于日志（固定短码，不含地址/密钥）
        self.headers = dict(headers) if headers else None

    def to_response(self) -> JSONResponse:
        return JSONResponse(
            status_code=self.status,
            content=build_error_payload(
                self.message, error_type=self.error_type, code=self.code, param=None
            ),
            headers=self.headers,
        )


def bad_gateway(reason: str) -> ProxyFailure:
    return ProxyFailure(
        status=502,
        error_type="upstream_error",
        code="upstream_error",
        message="Upstream request failed",
        reason=reason,
    )


def upstream_timeout(reason: str) -> ProxyFailure:
    return ProxyFailure(
        status=504,
        error_type="upstream_timeout_error",
        code="upstream_timeout",
        message="Upstream did not respond in time",
        reason=reason,
    )


def upstream_pool_exhausted() -> ProxyFailure:
    return ProxyFailure(
        status=503,
        error_type="service_unavailable",
        code="upstream_unavailable",
        message="Upstream connection capacity is exhausted; please retry later",
        reason="pool_timeout",
    )


def upstream_rate_limited(retry_after: str | None) -> ProxyFailure:
    headers = {"Retry-After": retry_after} if retry_after is not None else None
    return ProxyFailure(
        status=429,
        error_type="rate_limit_error",
        code="upstream_rate_limited",
        message="Upstream rate limit reached; please retry later",
        reason="upstream_429",
        headers=headers,
    )


def upstream_client_error(status: int) -> ProxyFailure:
    return ProxyFailure(
        status=status,
        error_type="upstream_error",
        code="upstream_client_error",
        message=f"Upstream rejected the request (HTTP {status})",
        reason=f"upstream_{status}",
    )


def classify_exception(exc: BaseException) -> ProxyFailure:
    """把 httpx / 网络层异常映射为已清洗的首包前失败（不回显异常文本）。"""
    if isinstance(exc, httpx.PoolTimeout):
        return upstream_pool_exhausted()
    if isinstance(exc, httpx.TimeoutException | TimeoutError):
        return upstream_timeout("timeout")
    chain: BaseException | None = exc
    depth = 0
    while chain is not None and depth < 8:
        if isinstance(chain, UpstreamAddressBlockedError):
            return bad_gateway("blocked_address")
        chain = chain.__cause__ or chain.__context__
        depth += 1
    if isinstance(exc, httpx.ConnectError):
        return bad_gateway("connect_error")
    return bad_gateway(f"transport_error:{type(exc).__name__}")


def _safe_retry_after(value: str | None) -> str | None:
    """仅透传纯数字秒数的 ``Retry-After``（防止上游注入任意头内容）。"""
    if value is not None and _RETRY_AFTER_RE.fullmatch(value.strip()):
        return value.strip()
    return None


class _ClientGone(Exception):
    """向客户端写出失败（连接已断开）。"""


class _ReleasingBody(httpx.AsyncByteStream):
    """一次性请求体：被读取发送后立即丢弃自身对字节的引用（配合显式 ``Content-Length``）。"""

    def __init__(self, body: bytes) -> None:
        self._body: bytes | None = body

    async def __aiter__(self) -> AsyncIterator[bytes]:
        body, self._body = self._body, None
        if body is not None:
            yield body


@dataclass(slots=True)
class _RunState:
    t0: float
    meter: StreamMeter = field(default_factory=StreamMeter)
    resp: httpx.Response | None = None
    iterator: AsyncIterator[bytes] | None = None
    response_started: bool = False
    ttft_ms: int | None = None
    outcome: Outcome | None = None
    status: int = 0
    reason: str | None = None
    latency_ms: int | None = None
    finalized: bool = False
    drain_on_finalize: bool = False
    # 客户端已断开（监听到 http.disconnect / receive 报错 / 写入失败或超时）
    client_gone: bool = False
    # 已转发给客户端的字节是否恰好停在 SSE 事件边界（决定错误事件是否需要先补 \n\n）
    at_boundary: bool = True

    def finish(self, outcome: Outcome, status: int, reason: str | None = None) -> None:
        """记录最终结果（幂等：先到先得，之后的取消/断连不会覆盖已确定的结果）。"""
        if self.outcome is not None:
            return
        self.outcome = outcome
        self.status = status
        self.reason = reason
        self.latency_ms = int((time.monotonic() - self.t0) * 1000)

    def build_result(self) -> StreamResult:
        outcome = self.outcome or Outcome.UPSTREAM_ERROR
        latency = (
            self.latency_ms
            if self.latency_ms is not None
            else int((time.monotonic() - self.t0) * 1000)
        )
        usage = self.meter.usage
        return StreamResult(
            outcome=outcome,
            status=self.status or 500,
            usage=usage,
            usage_source=ResultUsageSource.UPSTREAM if usage else ResultUsageSource.NONE,
            output_text_len=self.meter.output_text_len,
            ttft_ms=self.ttft_ms,
            latency_ms=latency,
            output_text=self.meter.output_text,
        )


def log_proxy_result(ctx: ProxyContext, result: StreamResult, reason: str | None = None) -> None:
    """输出结构化 ``event=proxy_result`` 日志（字段见 DEV_SPEC 6.8；不含密钥与消息内容）。"""
    usage = result.usage
    extra: dict[str, Any] = {
        "event": "proxy_result",
        "request_id": ctx.request_id,
        "internal_request_id": ctx.internal_request_id,
        "model": ctx.model,
        "channel_id": ctx.channel_id,
        "tenant_id": ctx.tenant_id,
        "api_key_id": ctx.api_key_id,
        "stream": ctx.stream,
        "ttft_ms": result.ttft_ms,
        "latency_ms": result.latency_ms,
        "status": result.status,
        "outcome": result.outcome.value,
        "usage_source": result.usage_source.value,
        "prompt_tokens": usage.prompt_tokens if usage else None,
        "completion_tokens": usage.completion_tokens if usage else None,
        "output_text_len": result.output_text_len,
        "failure_reason": reason,
    }
    level = logging.INFO if result.outcome is Outcome.COMPLETED else logging.WARNING
    logger.log(
        level,
        "event=proxy_result request_id=%s internal_request_id=%s model=%s channel_id=%s "
        "tenant_id=%s api_key_id=%s stream=%s status=%s outcome=%s ttft_ms=%s latency_ms=%s "
        "failure_reason=%s",
        ctx.request_id,
        ctx.internal_request_id,
        ctx.model,
        ctx.channel_id,
        ctx.tenant_id,
        ctx.api_key_id,
        ctx.stream,
        result.status,
        result.outcome.value,
        result.ttft_ms,
        result.latency_ms,
        reason,
        extra=extra,
    )


async def _wait_for_disconnect(receive: Receive, state: _RunState) -> None:
    """等待客户端断开。``receive`` 报传输层 ``OSError`` 同样视作断开（连接已不可用）。"""
    try:
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                break
    except OSError:
        pass
    state.client_gone = True


def record_non_stream_output(meter: StreamMeter, obj: object) -> None:
    """把非流式响应里各 choice 的 ``message.content`` 记入 ``meter``（复用其截断逻辑）。"""
    if not isinstance(obj, dict):
        return
    choices = obj.get("choices")
    if not isinstance(choices, list):
        return
    for choice in choices:
        message = choice.get("message") if isinstance(choice, dict) else None
        content = message.get("content") if isinstance(message, dict) else None
        if isinstance(content, str):
            meter.add_text(content)


class ProxyResponse(Response):
    """代理响应：在 ASGI ``__call__`` 内完成上游请求、首包前判定、透传与收尾。"""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        upstream: UpstreamRequest,
        ctx: ProxyContext,
        limits: ProxyLimits,
        on_result: Callable[[StreamResult], Awaitable[None]] | None = None,
        companion: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(status_code=200)
        self._client = client
        # 不保留 UpstreamRequest 本身：请求体（最高 8 MiB）在 _send_upstream 发送完成后即释放，
        # 避免长上下文流式请求在整个 SSE 期间驻留一份已无用的请求体副本
        self._upstream_url = upstream.url
        self._upstream_headers = dict(upstream.headers)
        self._upstream_body: bytes | None = upstream.body
        self._ctx = ctx
        self._limits = limits
        self._on_result = on_result
        # 伴随任务工厂（M3 并发租约续租循环）：与代理响应同生命周期，在所有结束路径上取消
        self._companion = companion

    # ------------------------------------------------------------------ ASGI 入口
    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        state = _RunState(t0=time.monotonic())
        companion = self._start_companion()
        try:
            await self._serve(scope, receive, send, state)
        finally:
            if companion is not None:
                companion.cancel()
            try:
                await self._stop_companion(companion)
            finally:
                if not state.finalized:
                    # 代理任务在进入 _run 前即被取消：仍须收尾以触发 on_result 释放租约/结算
                    state.finish(Outcome.CLIENT_DISCONNECTED, CLIENT_CLOSED_STATUS)
                    await self._finalize_shielded(state)

    def _start_companion(self) -> "asyncio.Future[None] | None":
        if self._companion is None:
            return None
        try:
            return asyncio.ensure_future(self._companion())
        except Exception:
            logger.exception("Failed to start the proxy companion task")
            return None

    @staticmethod
    async def _stop_companion(task: "asyncio.Future[None] | None") -> None:
        if task is None:
            return
        task.cancel()
        results = await asyncio.gather(task, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                logger.error("Proxy companion task failed", exc_info=result)

    async def _serve(self, scope: Scope, receive: Receive, send: Send, state: _RunState) -> None:
        work = asyncio.ensure_future(self._run(scope, receive, send, state))
        watcher = asyncio.ensure_future(_wait_for_disconnect(receive, state))
        try:
            await asyncio.wait({work, watcher}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            work.cancel()
            watcher.cancel()
            await asyncio.gather(work, watcher, return_exceptions=True)
            raise
        if work.done():
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            work.result()
        else:
            # 客户端已断开（或 receive 异常）：取消代理任务，其 finally 会关闭上游连接并
            # （shield 保护下）记录结果；watcher 的异常也在此检索，不留“未检索的任务异常”
            work.cancel()
            await asyncio.gather(work, watcher, return_exceptions=True)

    async def _run(self, scope: Scope, receive: Receive, send: Send, state: _RunState) -> None:
        # 所有向客户端的写（起始/数据/结束/错误响应）都带写超时：慢读/半开死连接不会长期占用上游连接
        send = _guard_send(send, self._limits.client_write_timeout_s)
        try:
            if self._ctx.stream:
                await self._run_stream(scope, receive, send, state)
            else:
                await self._run_json(scope, receive, send, state)
        except asyncio.CancelledError:
            state.finish(
                Outcome.CLIENT_DISCONNECTED,
                200 if state.response_started else CLIENT_CLOSED_STATUS,
            )
            raise
        except _ClientGone:
            # 写失败/写超时：按断连收尾（已确定的 outcome 不会被覆盖），finally 立即释放上游连接
            state.client_gone = True
            state.finish(
                Outcome.CLIENT_DISCONNECTED,
                200 if state.response_started else CLIENT_CLOSED_STATUS,
            )
        except Exception:
            state.finish(Outcome.UPSTREAM_ERROR, 500, "internal_error")
            logger.exception("Unexpected failure while proxying request")
            raise
        finally:
            await self._finalize_shielded(state)

    # ------------------------------------------------------------------ 收尾（shield）
    async def _finalize_shielded(self, state: _RunState) -> None:
        task: asyncio.Future[None] = asyncio.ensure_future(self._finalize(state))
        _BACKGROUND_TASKS.add(task)
        task.add_done_callback(_on_background_done)
        await asyncio.shield(task)

    async def _finalize(self, state: _RunState) -> None:
        if state.finalized:
            return
        state.finalized = True
        if state.drain_on_finalize and state.iterator is not None:
            await self._drain(state.iterator)
        await self._close_upstream(state)
        result = state.build_result()
        try:
            log_proxy_result(self._ctx, result, state.reason)
        except Exception:  # 日志失败不得影响收尾
            logger.exception("Failed to emit proxy_result log")
        if self._on_result is not None:
            try:
                await self._on_result(result)
            except Exception:
                logger.exception("proxy result callback failed")

    @staticmethod
    async def _close_upstream(state: _RunState) -> None:
        iterator, resp = state.iterator, state.resp
        state.iterator = None
        state.resp = None
        with contextlib.suppress(Exception):
            async with asyncio.timeout(_UPSTREAM_CLOSE_TIMEOUT_S):
                aclose = getattr(iterator, "aclose", None)
                if aclose is not None:
                    await aclose()
                if resp is not None:
                    await resp.aclose()

    # ------------------------------------------------------------------ 上游请求
    async def _send_upstream(self, state: _RunState) -> httpx.Response:
        limits = self._limits
        timeout = httpx.Timeout(
            connect=limits.first_byte_timeout_s,
            read=None,  # 读超时由 asyncio.timeout 手动控制（首包 / chunk 间隔两套超时）
            write=limits.first_byte_timeout_s,
            pool=limits.pool_timeout_s,
        )
        body, self._upstream_body = self._upstream_body, None  # ProxyResponse 不再持有请求体
        if body is None:
            raise RuntimeError("the upstream request body has already been released")
        headers = {**self._upstream_headers, "Content-Length": str(len(body))}
        request = self._client.build_request(
            "POST",
            self._upstream_url,
            headers=headers,
            content=_ReleasingBody(body),
            timeout=timeout,
        )
        del body
        resp = await self._client.send(request, stream=True)
        # 请求已发送完毕：httpx/httpcore 会把 request 钉在响应上直到连接关闭，换成无请求体的占位对象
        resp.request = httpx.Request("POST", self._upstream_url)
        state.resp = resp
        return resp

    def _check_status(self, resp: httpx.Response) -> None:
        code = resp.status_code
        if code == 200:
            if self._ctx.stream:
                content_type = resp.headers.get("content-type", "").lower()
                if not content_type.startswith("text/event-stream"):
                    raise bad_gateway("unexpected_content_type")
            return
        if code == 429:
            raise upstream_rate_limited(_safe_retry_after(resp.headers.get("retry-after")))
        if code in (401, 403, 407):
            # 上游拒绝的是网关配置的渠道密钥，不是客户端的 Key；透传会误导客户端，统一为 502
            raise bad_gateway("upstream_auth_rejected")
        if 400 <= code < 500:
            raise upstream_client_error(code)
        raise bad_gateway(f"upstream_status_{code // 100}xx")

    async def _send_failure(
        self, failure: ProxyFailure, scope: Scope, receive: Receive, send: Send, state: _RunState
    ) -> None:
        # 先释放上游连接，再慢慢写给客户端
        await self._close_upstream(state)
        state.finish(Outcome.UPSTREAM_ERROR, failure.status, failure.reason)
        state.response_started = True
        await failure.to_response()(scope, receive, send)

    # ------------------------------------------------------------------ 流式
    async def _run_stream(
        self, scope: Scope, receive: Receive, send: Send, state: _RunState
    ) -> None:
        limits = self._limits
        parser = SSEParser(limits.max_sse_line_bytes)
        meter = state.meter
        try:
            async with asyncio.timeout(limits.first_byte_timeout_s):
                resp = await self._send_upstream(state)
                self._check_status(resp)
                iterator = resp.aiter_bytes()
                state.iterator = iterator
                first = await self._read_first_event(iterator, parser, meter)
        except ProxyFailure as failure:
            await self._send_failure(failure, scope, receive, send, state)
            return
        except (SSEProtocolError, UpstreamEventError):
            await self._send_failure(bad_gateway("protocol_error"), scope, receive, send, state)
            return
        except TimeoutError:
            await self._send_failure(
                upstream_timeout("first_byte_timeout"), scope, receive, send, state
            )
            return
        except httpx.HTTPError as exc:
            await self._send_failure(classify_exception(exc), scope, receive, send, state)
            return

        state.ttft_ms = int((time.monotonic() - state.t0) * 1000)
        try:
            await self._start_stream(send, state)
            await self._write(send, first)
            state.at_boundary = parser.at_event_boundary
            outcome, reason = await self._pump(iterator, parser, meter, send, state)
            state.finish(outcome, 200, reason)
            # 干净结束时由（不可取消的）收尾任务读完上游剩余字节，使连接可回到池中复用。
            # 不能在可被取消的 work 任务里做：取消若恰好落在 httpcore 的 response_closed 中途，
            # 会留下“既非 IDLE 也非 CLOSED”的泄漏连接，持续占用连接池名额。
            state.drain_on_finalize = outcome is Outcome.COMPLETED
            if outcome is not Outcome.COMPLETED:
                await self._send_interrupted_event(send, state)
            if not state.client_gone:
                await self._end_stream(send)
        except _ClientGone:
            state.client_gone = True
            state.finish(Outcome.CLIENT_DISCONNECTED, 200)
            return

    async def _send_interrupted_event(self, send: Send, state: _RunState) -> None:
        """首包后上游异常终止：先发脱敏错误事件（不发 [DONE]），让 SDK 能感知截断。

        尽力而为：客户端已断开则跳过；写入失败只标记 ``client_gone``，不改变已确定的 outcome。
        """
        if state.client_gone:
            return
        payload = UPSTREAM_INTERRUPTED_EVENT
        if not state.at_boundary:
            payload = b"\n\n" + payload  # 已转发的字节停在事件中间：先补空行再另起一帧
        try:
            await self._write(send, payload)
        except _ClientGone:
            state.client_gone = True

    async def _read_first_event(
        self, iterator: AsyncIterator[bytes], parser: SSEParser, meter: StreamMeter
    ) -> bytes:
        buffered = bytearray()
        limit = self._limits.first_event_buffer_limit
        while True:
            try:
                chunk = await anext(iterator)
            except StopAsyncIteration:
                raise bad_gateway("empty_stream") from None
            forward = scan_chunk(parser, meter, chunk)
            buffered += chunk if forward == len(chunk) else chunk[:forward]
            if meter.data_events > 0:
                return bytes(buffered)
            # 首个数据事件之前只有注释/心跳/非 data 字段：SSEParser 不会累积它们，必须自行设上限，
            # 否则恶意或故障上游持续刷 ``: keep-alive`` 可在首包超时窗口内撑爆网关内存
            if len(buffered) > limit:
                raise SSEProtocolError("SSE pre-first-event buffer exceeded the limit")

    async def _pump(
        self,
        iterator: AsyncIterator[bytes],
        parser: SSEParser,
        meter: StreamMeter,
        send: Send,
        state: _RunState,
    ) -> tuple[Outcome, str | None]:
        """首包之后逐 chunk 原样转发；返回最终 outcome 与（日志用）原因。"""
        while not meter.done:
            try:
                async with asyncio.timeout(self._limits.chunk_read_timeout_s):
                    chunk = await anext(iterator)
            except StopAsyncIteration:
                break
            except TimeoutError:
                return Outcome.UPSTREAM_ABORTED, "chunk_read_timeout"
            except httpx.HTTPError:
                return Outcome.UPSTREAM_ABORTED, "upstream_disconnected"
            try:
                forward = scan_chunk(parser, meter, chunk)
            except (SSEProtocolError, UpstreamEventError):
                return Outcome.UPSTREAM_ERROR, "protocol_error"
            # [DONE] 之后的字节不转发（见 scan_chunk 的“任意切分点等价”约定）
            if forward:
                await self._write(send, chunk if forward == len(chunk) else chunk[:forward])
                state.at_boundary = parser.at_event_boundary
        if meter.done:
            return Outcome.COMPLETED, None
        return Outcome.UPSTREAM_ABORTED, "eof_without_done"

    async def _drain(self, iterator: AsyncIterator[bytes]) -> None:
        """读完上游剩余字节（含 chunked 终止块），让 httpcore 把连接置回 IDLE 供复用。"""
        with contextlib.suppress(Exception):
            async with asyncio.timeout(self._limits.drain_timeout_s):
                async for _ in iterator:
                    pass

    @staticmethod
    async def _start_stream(send: Send, state: _RunState) -> None:
        state.response_started = True
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", SSE_CONTENT_TYPE.encode("ascii")),
                    (b"cache-control", b"no-cache"),
                    (b"x-accel-buffering", b"no"),
                ],
            }
        )

    @staticmethod
    async def _write(send: Send, data: bytes) -> None:
        await send({"type": "http.response.body", "body": data, "more_body": True})

    @staticmethod
    async def _end_stream(send: Send) -> None:
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    # ------------------------------------------------------------------ 非流式
    async def _run_json(self, scope: Scope, receive: Receive, send: Send, state: _RunState) -> None:
        limits = self._limits
        body = bytearray()
        try:
            async with asyncio.timeout(limits.first_byte_timeout_s):
                resp = await self._send_upstream(state)
                self._check_status(resp)
                async for chunk in resp.aiter_bytes():
                    body += chunk
                    if len(body) > limits.max_response_bytes:
                        raise bad_gateway("response_too_large")
        except ProxyFailure as failure:
            await self._send_failure(failure, scope, receive, send, state)
            return
        except TimeoutError:
            await self._send_failure(upstream_timeout("timeout"), scope, receive, send, state)
            return
        except httpx.HTTPError as exc:
            await self._send_failure(classify_exception(exc), scope, receive, send, state)
            return

        try:
            parsed: Any = json.loads(bytes(body))
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            await self._send_failure(bad_gateway("invalid_json"), scope, receive, send, state)
            return

        await self._close_upstream(state)  # 已读完，归还连接后再写客户端
        usage = extract_usage(parsed)
        state.meter.usage = usage
        record_non_stream_output(state.meter, parsed)
        state.finish(Outcome.COMPLETED, 200)
        state.response_started = True
        response = Response(
            content=bytes(body),
            status_code=200,
            media_type="application/json",
            headers={"Cache-Control": "no-cache"},
        )
        await response(scope, receive, send)


def _guard_send(send: Send, timeout: float) -> Send:
    """包装 ASGI ``send``：写失败或超过 ``timeout`` 秒都抛 ``_ClientGone``（视作客户端已断开）。

    uvicorn 的 ``send`` 在套接字写缓冲满时会阻塞在 ``drain``：客户端慢读但不断开（或半开死连接）
    时可能挂起到 OS 的 TCP keepalive 超时（可达数小时），期间一直占着上游连接。这里的超时
    取消该次写入，调用方据此按 ``client_disconnected`` 收尾并立即释放上游连接。
    """

    async def guarded(message: MutableMapping[str, Any]) -> None:
        try:
            async with asyncio.timeout(timeout):
                await send(message)
        except asyncio.CancelledError:
            raise
        except Exception:  # 含写超时（TimeoutError）与传输层错误
            raise _ClientGone from None

    return guarded


__all__ = [
    "CLIENT_CLOSED_STATUS",
    "Outcome",
    "ProxyContext",
    "ProxyFailure",
    "ProxyLimits",
    "ProxyResponse",
    "ResultUsageSource",
    "StreamResult",
    "UPSTREAM_INTERRUPTED_EVENT",
    "classify_exception",
    "drain_background_tasks",
    "log_proxy_result",
    "record_non_stream_output",
]
