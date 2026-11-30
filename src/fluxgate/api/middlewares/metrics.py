"""全局 HTTP Prometheus 监控纯 ASGI 中间件（对应 DEV_SPEC 第 6.5、6.11.4 章）。

设计约束：
1. 纯 ASGI 实现（严禁使用 ``BaseHTTPMiddleware``），与 SSE 长流、客户端断连取消语义完全兼容；
   流式响应在整条流透传结束时计入完整端到端耗时。
2. **严格低基数路由标签**：兼容 FastAPI 全版本（含 ``_IncludedRouter`` 子路由与传统平铺路由），
   从应用注册路由表预编译静态路径正则与完整前缀模板（如 ``/admin/tenants/{tenant_id}``、
   ``/v1/chat/completions``），既能还原完整子路由前缀，又能在 401/405/413 等提前拦截场景准确归类；
   所有未匹配任何已注册路由的请求一律归并为 ``"unmatched"``，绝不将随机扫描 URL 写入标签！
3. 默认跳过 ``/metrics`` 自身抓取请求，避免监控抓取流量污染业务请求指标。
"""

import asyncio
import re
import threading
import time
import weakref
from typing import Any

import fastapi.routing as fastapi_routing
from starlette.routing import compile_path
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from fluxgate.core.observability.metrics import observe_http_request

METRICS_ENDPOINT_PATH = "/metrics"
UNMATCHED_ROUTE = "unmatched"
CLIENT_DISCONNECTED_STATUS = 499

type _CompiledEntry = tuple[re.Pattern[str], frozenset[str], str]

_ROUTE_CACHE_LOCK = threading.Lock()
_ROUTE_CACHE: weakref.WeakKeyDictionary[Any, tuple[int, list[_CompiledEntry]]] = (
    weakref.WeakKeyDictionary()
)


def _compile_app_routes(app: Any) -> list[_CompiledEntry]:
    raw_routes: Any = getattr(app, "routes", None)
    if not isinstance(raw_routes, list):
        return []

    route_count = len(raw_routes)
    with _ROUTE_CACHE_LOCK:
        cached = _ROUTE_CACHE.get(app)
        if cached is not None and cached[0] == route_count:
            return cached[1]

    entries: list[_CompiledEntry] = []
    iter_ctx = getattr(fastapi_routing, "iter_route_contexts", None)
    if callable(iter_ctx):
        for ctx in iter_ctx(raw_routes):
            raw_path = getattr(ctx, "path", None)
            if not isinstance(raw_path, str) or not raw_path:
                continue
            path_regex, path_format, _ = compile_path(raw_path)
            raw_methods = getattr(ctx, "methods", None) or ()
            methods = frozenset(str(m).upper() for m in raw_methods)
            template = getattr(ctx, "path_format", None)
            resolved_template = template if isinstance(template, str) and template else path_format
            entries.append((path_regex, methods, resolved_template))
    else:
        for route in raw_routes:
            raw_path = getattr(route, "path", None)
            if not isinstance(raw_path, str) or not raw_path:
                continue
            raw_regex = getattr(route, "path_regex", None)
            raw_format = getattr(route, "path_format", None)
            if isinstance(raw_regex, re.Pattern) and isinstance(raw_format, str):
                path_regex, path_format = raw_regex, raw_format
            else:
                path_regex, path_format, _ = compile_path(raw_path)
            raw_methods = getattr(route, "methods", None) or ()
            methods = frozenset(str(m).upper() for m in raw_methods)
            entries.append((path_regex, methods, path_format))

    with _ROUTE_CACHE_LOCK:
        with_weakref = True
        try:
            _ROUTE_CACHE[app] = (route_count, entries)
        except TypeError:
            with_weakref = False
        _ = with_weakref
    return entries


def resolve_route_template(scope: Scope) -> str:
    """从 ASGI ``scope`` 提取带完整前缀的低基数路由模板；未命中任何路由时返回 ``"unmatched"``。"""
    raw_path = str(scope.get("path", ""))
    method = str(scope.get("method", "")).upper()

    app: Any = scope.get("app")
    if app is not None:
        entries = _compile_app_routes(app)
        partial_template: str | None = None
        for path_regex, methods, template in entries:
            if path_regex.match(raw_path) is None:
                continue
            if not methods or method in methods or (method == "HEAD" and "GET" in methods):
                return template
            if partial_template is None:
                partial_template = template
        if partial_template is not None:
            return partial_template

    matched_route: Any = scope.get("route")
    route_format = getattr(matched_route, "path_format", None) or getattr(
        matched_route, "path", None
    )
    if isinstance(route_format, str) and route_format:
        return route_format

    return UNMATCHED_ROUTE


class MetricsMiddleware:
    """记录 ``fluxgate_http_requests_total`` 与 ``fluxgate_http_request_duration_seconds``。"""

    def __init__(self, app: ASGIApp, *, skip_metrics_endpoint: bool = True) -> None:
        self.app = app
        self._skip_metrics = skip_metrics_endpoint

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        raw_path = str(scope.get("path", ""))
        if self._skip_metrics and raw_path == METRICS_ENDPOINT_PATH:
            await self.app(scope, receive, send)
            return

        started_at = time.perf_counter()
        status_code = 0

        async def tracked_send(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, tracked_send)
        except asyncio.CancelledError:
            if status_code == 0:
                status_code = CLIENT_DISCONNECTED_STATUS
            raise
        except BaseException:
            if status_code == 0:
                status_code = 500
            raise
        finally:
            if status_code == 0:
                status_code = 500
            duration_s = time.perf_counter() - started_at
            route_template = resolve_route_template(scope)
            method = str(scope.get("method", "UNKNOWN"))
            observe_http_request(
                method=method,
                route=route_template,
                status_code=status_code,
                duration_seconds=duration_s,
            )


__all__ = [
    "METRICS_ENDPOINT_PATH",
    "UNMATCHED_ROUTE",
    "MetricsMiddleware",
    "resolve_route_template",
]
