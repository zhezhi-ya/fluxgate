"""Mock LLM 上游 FastAPI 应用（对应 DEV_SPEC 第 6.7 / 6.7.1 节）。"""

import asyncio
import json
import logging
import time
from collections.abc import Mapping
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import Receive, Scope, Send

from mock_upstream.config import (
    MockConfig,
    MockConfigValidationError,
    extract_validation_summary,
    load_config_from_env,
)
from mock_upstream.engine import (
    DONE_SSE_BYTES,
    ChatCompletionRequest,
    ExecutionPlan,
    MockEngine,
    build_completion_payload,
    build_finish_chunk,
    build_role_chunk,
    build_token_chunk,
    build_usage_chunk,
)
from mock_upstream.stats import MockStats

logger = logging.getLogger(__name__)


class MidstreamAbortError(RuntimeError):
    """主动中断已开始的 SSE 流以触发底层传输层强制关闭（不发送 chunked 终止块与 [DONE]）。"""


class _ExpectedAbortLogFilter(logging.Filter):
    """丢弃 ``midstream_abort`` 故障注入产生的、预期内的 uvicorn 异常堆栈日志。

    abort 必须靠“异常逃出 ASGI 应用”让 uvicorn 直接关闭 TCP（吞掉异常会发出 chunked 终止块，
    就不再是真实断流），但 uvicorn 会为每次这样的异常打印完整 ERROR 堆栈；高频故障注入压测时
    会刷屏。其他任何异常的日志不受影响。
    """

    def filter(self, record: logging.LogRecord) -> bool:
        exc = record.exc_info[1] if record.exc_info else None
        return not isinstance(exc, MidstreamAbortError)


def _install_expected_abort_filter() -> None:
    target = logging.getLogger("uvicorn.error")
    if not any(isinstance(f, _ExpectedAbortLogFilter) for f in target.filters):
        target.addFilter(_ExpectedAbortLogFilter())


def build_openai_error(
    message: str,
    *,
    error_type: str,
    code: str | None = None,
    param: str | None = None,
) -> dict[str, dict[str, str | None]]:
    """构造标准 OpenAI 兼容错误响应体。"""
    return {
        "error": {
            "message": message,
            "type": error_type,
            "code": code,
            "param": param,
        }
    }


async def _watch_for_disconnect(receive: Receive, disconnect_event: asyncio.Event) -> None:
    """监听底层 ASGI ``receive`` 通道，一旦客户端关闭 TCP 连接立即置位 ``disconnect_event``。"""
    try:
        while not disconnect_event.is_set():
            message = await receive()
            if message.get("type") == "http.disconnect":
                disconnect_event.set()
                return
    except OSError:
        disconnect_event.set()


async def _sleep_until_or_disconnect(
    deadline: float,
    disconnect_event: asyncio.Event,
) -> bool:
    """等待至目标单调时钟 ``deadline``，若期间客户端断连则立即唤醒并返回 ``True``。"""
    if disconnect_event.is_set():
        return True
    remaining = deadline - time.perf_counter()
    if remaining <= 0.0:
        await asyncio.sleep(0)
        return disconnect_event.is_set()
    try:
        await asyncio.wait_for(disconnect_event.wait(), timeout=remaining)
        return True
    except TimeoutError:
        return disconnect_event.is_set()


class _TimeoutHoldResponse(Response):
    """模拟 ``timeout`` 故障：接受连接后不发送响应头，直至客户端断开或 ``timeout_hold_ms`` 届满。"""

    def __init__(self, *, hold_seconds: float, stats: MockStats) -> None:
        super().__init__()
        self._hold_seconds = hold_seconds
        self._stats = stats

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        self._stats.inc_timeout_hold()
        disconnect_event = asyncio.Event()
        watcher = asyncio.create_task(_watch_for_disconnect(receive, disconnect_event))
        try:
            deadline = time.perf_counter() + self._hold_seconds
            disconnected = await _sleep_until_or_disconnect(deadline, disconnect_event)
            if not disconnected:
                # 挂起届满后客户端仍未断开（如 ASGITransport 单测），返回 504 错误体释放请求
                body = json.dumps(
                    build_openai_error(
                        "Mock upstream timeout hold expired",
                        error_type="upstream_timeout_error",
                        code="mock_timeout",
                    )
                ).encode("utf-8")
                await send(
                    {
                        "type": "http.response.start",
                        "status": 504,
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"content-length", str(len(body)).encode("ascii")),
                        ],
                    }
                )
                await send(
                    {
                        "type": "http.response.body",
                        "body": body,
                        "more_body": False,
                    }
                )
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            self._stats.dec_timeout_hold()


class _SSEStreamResponse(Response):
    """原生 ASGI SSE 流式响应：支持毫秒级客户端断连检测与 ``midstream_abort`` 强制断流。"""

    def __init__(
        self,
        *,
        completion_id: str,
        created: int,
        model: str,
        plan: ExecutionPlan,
        stats: MockStats,
    ) -> None:
        super().__init__()
        self._completion_id = completion_id
        self._created = created
        self._model = model
        self._plan = plan
        self._stats = stats

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        self._stats.on_stream_start()
        disconnect_event = asyncio.Event()
        watcher = asyncio.create_task(_watch_for_disconnect(receive, disconnect_event))
        outcome: str = "client_closed"

        try:
            start_clock = time.perf_counter()
            if self._plan.first_token_delay_s > 0.0:
                if await _sleep_until_or_disconnect(
                    start_clock + self._plan.first_token_delay_s,
                    disconnect_event,
                ):
                    return
            else:
                await asyncio.sleep(0)
                if disconnect_event.is_set():
                    return

            # 不声明 Content-Length，使 Uvicorn 在 HTTP/1.1 下启用 Transfer-Encoding: chunked；
            # midstream_abort 抛出异常后 Uvicorn 直接关闭底层 transport 且不发 0\r\n\r\n 与 [DONE]，
            # 客户端必然观测到连接异常终止（RemoteProtocolError）。
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [
                        (b"content-type", b"text/event-stream; charset=utf-8"),
                        (b"cache-control", b"no-cache"),
                        (b"x-accel-buffering", b"no"),
                    ],
                }
            )

            await send(
                {
                    "type": "http.response.body",
                    "body": build_role_chunk(self._completion_id, self._created, self._model),
                    "more_body": True,
                }
            )

            is_abort = self._plan.fault == "midstream_abort"
            tokens = self._plan.tokens
            tokens_to_emit = (
                min(self._plan.config.faults.abort_after_tokens, len(tokens))
                if is_abort
                else len(tokens)
            )
            tps = self._plan.config.tokens_per_second
            token_stream_origin = time.perf_counter()

            for idx in range(tokens_to_emit):
                if idx > 0 and tps > 0.0:
                    target_time = token_stream_origin + (idx / tps)
                    if await _sleep_until_or_disconnect(target_time, disconnect_event):
                        return
                else:
                    await asyncio.sleep(0)
                    if disconnect_event.is_set():
                        return

                await send(
                    {
                        "type": "http.response.body",
                        "body": build_token_chunk(
                            self._completion_id,
                            self._created,
                            self._model,
                            tokens[idx],
                        ),
                        "more_body": True,
                    }
                )

            if is_abort:
                # 先让事件循环刷出已发送的 token 块，随后抛出异常令 Uvicorn 直接关闭 TCP transport
                await asyncio.sleep(0)
                outcome = "aborted"
                raise MidstreamAbortError("Mock midstream_abort injected")

            await asyncio.sleep(0)
            if disconnect_event.is_set():
                return

            await send(
                {
                    "type": "http.response.body",
                    "body": build_finish_chunk(
                        self._completion_id,
                        self._created,
                        self._model,
                        self._plan.finish_reason,
                    ),
                    "more_body": True,
                }
            )

            if self._plan.emit_stream_usage:
                await send(
                    {
                        "type": "http.response.body",
                        "body": build_usage_chunk(
                            self._completion_id,
                            self._created,
                            self._model,
                            self._plan.prompt_tokens,
                            len(tokens),
                        ),
                        "more_body": True,
                    }
                )

            await send(
                {
                    "type": "http.response.body",
                    "body": DONE_SSE_BYTES,
                    "more_body": True,
                }
            )
            await send(
                {
                    "type": "http.response.body",
                    "body": b"",
                    "more_body": False,
                }
            )
            outcome = "completed"
        except OSError:
            outcome = "client_closed"
        finally:
            watcher.cancel()
            if outcome == "completed":
                self._stats.on_stream_end(outcome="completed")
            elif outcome == "aborted":
                self._stats.on_stream_end(outcome="aborted")
            else:
                self._stats.on_stream_end(outcome="client_closed")
            await asyncio.gather(watcher, return_exceptions=True)


def _register_exception_handlers(application: FastAPI) -> None:
    @application.exception_handler(MockConfigValidationError)
    async def _handle_mock_config_error(
        _request: Request,
        exc: MockConfigValidationError,
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=build_openai_error(
                exc.message,
                error_type="invalid_request_error",
                code="validation_error",
                param=exc.param,
            ),
        )

    @application.exception_handler(RequestValidationError)
    async def _handle_request_validation_error(
        _request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        errors = exc.errors()
        param: str | None = None
        message = "Request validation failed"
        if errors:
            first = errors[0]
            raw_msg = str(first.get("msg", "Invalid value"))
            loc_parts = [
                str(part)
                for part in first.get("loc", ())
                if str(part) not in {"body", "query", "path", "header", "cookie"}
            ]
            param = ".".join(loc_parts) if loc_parts else None
            message = (
                f"Invalid request parameter '{param}': {raw_msg}"
                if param
                else f"Request validation failed: {raw_msg}"
            )
        return JSONResponse(
            status_code=422,
            content=build_openai_error(
                message,
                error_type="invalid_request_error",
                code="validation_error",
                param=param,
            ),
        )

    @application.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(
        _request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        detail = exc.detail if isinstance(exc.detail, str) and exc.detail else "Request failed"
        error_type = "internal_error" if exc.status_code >= 500 else "invalid_request_error"
        return JSONResponse(
            status_code=exc.status_code,
            content=build_openai_error(
                detail,
                error_type=error_type,
                code=f"http_{exc.status_code}",
            ),
            headers=exc.headers,
        )

    @application.exception_handler(Exception)
    async def _handle_unexpected_exception(request: Request, exc: Exception) -> JSONResponse:
        if not isinstance(exc, MidstreamAbortError):
            logger.exception(
                "Unhandled exception in mock_upstream on %s %s", request.method, request.url.path
            )
        # MidstreamAbortError 是故障注入的预期结果（响应早已开始，这个 500 不会真正发出），不打堆栈
        return JSONResponse(
            status_code=500,
            content=build_openai_error(
                "Internal server error",
                error_type="server_error",
                code="internal_error",
            ),
        )


def create_app(environ: Mapping[str, str] | None = None) -> FastAPI:
    """创建独立可测的 Mock LLM FastAPI 应用实例。"""
    initial_config = load_config_from_env(environ)
    engine = MockEngine(initial_config)
    stats = MockStats()
    _install_expected_abort_filter()

    application = FastAPI(
        title="FluxGate Mock LLM Upstream",
        description="兼容 OpenAI Chat Completions 的确定性延迟/速率/故障注入沙箱",
        version="0.1.0",
        redirect_slashes=False,
    )
    application.state.engine = engine
    application.state.stats = stats
    _register_exception_handlers(application)

    @application.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @application.get("/mock/config")
    async def get_mock_config() -> dict[str, Any]:
        return engine.get_config().model_dump()

    @application.put("/mock/config")
    async def put_mock_config(config: MockConfig) -> dict[str, Any]:
        updated = engine.set_config(config)
        return updated.model_dump()

    @application.get("/mock/stats")
    async def get_mock_stats() -> dict[str, Any]:
        return stats.snapshot()

    @application.post("/mock/reset")
    async def reset_mock_stats() -> dict[str, Any]:
        engine.reseed()
        return stats.reset()

    @application.post("/v1/chat/completions", response_model=None)
    async def chat_completions(request: Request) -> Response:
        raw_body = await request.body()
        try:
            parsed_body = json.loads(raw_body)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            detail = exc.msg if isinstance(exc, json.JSONDecodeError) else "invalid UTF-8 encoding"
            raise MockConfigValidationError(
                f"Malformed JSON request body: {detail}",
                param=None,
            ) from exc

        if not isinstance(parsed_body, dict):
            raise MockConfigValidationError(
                "Request body must be a JSON object",
                param=None,
            )

        try:
            chat_req = ChatCompletionRequest.model_validate(parsed_body)
        except ValidationError as exc:
            msg, param = extract_validation_summary(exc)
            raise MockConfigValidationError(msg, param=param) from exc

        override_header = request.headers.get("x-mock-config")
        plan = engine.build_plan(chat_req, override_header)

        seq = stats.record_request(headers=request.headers, body=parsed_body)
        completion_id = f"chatcmpl-mock-{seq}"
        created = int(time.time())

        if plan.fault == "rate_limit":
            stats.record_fault("rate_limit")
            return JSONResponse(
                status_code=429,
                headers={"Retry-After": "1"},
                content=build_openai_error(
                    "Rate limit exceeded (mock injected fault)",
                    error_type="rate_limit_error",
                    code="rate_limit_exceeded",
                ),
            )

        if plan.fault == "server_error":
            stats.record_fault("server_error")
            return JSONResponse(
                status_code=500,
                content=build_openai_error(
                    "Internal server error (mock injected fault)",
                    error_type="server_error",
                    code="internal_error",
                ),
            )

        if plan.fault == "timeout":
            stats.record_fault("timeout")
            return _TimeoutHoldResponse(
                hold_seconds=plan.config.faults.timeout_hold_ms / 1000.0,
                stats=stats,
            )

        if chat_req.stream:
            if plan.fault == "midstream_abort":
                stats.record_fault("midstream_abort")
            return _SSEStreamResponse(
                completion_id=completion_id,
                created=created,
                model=chat_req.model,
                plan=plan,
                stats=stats,
            )

        # 非流式同步返回：模拟首字延迟 + 生成耗时（若中途客户端断连则立即中止等待）
        total_delay_s = plan.first_token_delay_s
        if plan.config.tokens_per_second > 0.0 and len(plan.tokens) > 1:
            total_delay_s += (len(plan.tokens) - 1) / plan.config.tokens_per_second

        if total_delay_s > 0.0:
            disconnect_event = asyncio.Event()
            watcher = asyncio.create_task(_watch_for_disconnect(request.receive, disconnect_event))
            try:
                disconnected = await _sleep_until_or_disconnect(
                    time.perf_counter() + total_delay_s,
                    disconnect_event,
                )
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
            if disconnected:
                return Response(status_code=499)

        payload = build_completion_payload(
            completion_id=completion_id,
            created=created,
            model=chat_req.model,
            content="".join(plan.tokens),
            finish_reason=plan.finish_reason,
            include_usage=plan.config.include_usage,
            prompt_tokens=plan.prompt_tokens,
            completion_tokens=len(plan.tokens),
        )
        return JSONResponse(status_code=200, content=payload)

    return application


app = create_app()
