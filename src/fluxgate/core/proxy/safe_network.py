"""上游出站 SSRF 防护网络层（DEV_SPEC 6.8 “出站安全”、9 章强约束 6）。

``url_policy`` 只能静态校验 IP 字面量主机；对 DNS 主机名必须在**连接时**解析并校验，否则攻击者可让
域名先解析为公网 IP 通过管理端校验，随后（或每次连接时）改解析到 ``169.254.169.254`` /
内网地址（DNS rebinding）。本模块提供：

- ``SSRFGuardedBackend``：包装 httpcore 的 AnyIO 网络后端。``connect_tcp`` 内
  **自行解析 DNS**，对解析
  出的**每一个** IP 复用 ``validate_upstream_host`` 校验（任一非法即整体拒绝），再**直接连接已校验的
  IP 字面量**（后续 ``start_tls`` 仍由 httpcore 用原主机名做 SNI/证书校验，HTTP ``Host`` 头也保持
  原主机名）。校验与连接之间不存在第二次解析，因此没有 rebinding 竞态。
- ``GuardedAsyncTransport``：使用上述后端的 ``httpx`` 传输层。直接继承 httpx 公开扩展基类
  ``AsyncBaseTransport`` 并自行持有带守卫后端的 ``httpcore.AsyncConnectionPool``（httpx 公共 API
  不允许注入网络后端）；不调用 ``AsyncHTTPTransport.__init__``、不覆写 httpx 私有属性，
  因此不存在“回退到无守卫连接池”的可能（fail-closed）。同时提供连接池统计供测试/观测。
- ``create_upstream_client``：创建全局共享的 ``UpstreamClient``（``httpx.AsyncClient`` 子类，
  固定使用守卫传输层并公开 ``guarded_transport``；不跟随重定向、不读环境代理）。

被拒绝时抛出 ``UpstreamAddressBlockedError``（``httpcore.ConnectError`` 子类，经 httpx 映射为
``httpx.ConnectError``，``__cause__`` 链上可识别）。其消息**不包含**被拒绝的内部地址。
"""

import asyncio
import contextlib
import socket
import time
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass

import httpcore
import httpx

from fluxgate.config import Settings
from fluxgate.core.proxy.url_policy import validate_upstream_host

# 解析器签名：``(host, port) -> 有序且去重的 IP 字符串列表``（可注入以便测试；默认走 getaddrinfo）
Resolver = Callable[[str, int], Awaitable[list[str]]]


class UpstreamAddressBlockedError(httpcore.ConnectError):
    """目标主机/解析出的 IP 被出站策略拒绝（消息固定，不回显内部地址）。"""


async def default_resolver(host: str, port: int) -> list[str]:
    """用事件循环的 ``getaddrinfo`` 解析主机名（IP 字面量原样返回），保序去重。"""
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    seen: dict[str, None] = {}
    for _family, _type, _proto, _canon, sockaddr in infos:
        seen.setdefault(str(sockaddr[0]), None)
    return list(seen)


class SSRFGuardedBackend(httpcore.AsyncNetworkBackend):
    """连接时 DNS 解析 + 逐 IP 策略校验 + 直连已校验 IP 的 httpcore 网络后端。"""

    def __init__(
        self,
        *,
        allow_private: bool,
        resolver: Resolver | None = None,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._allow_private = allow_private
        self._resolver: Resolver = resolver if resolver is not None else default_resolver
        self._inner: httpcore.AsyncNetworkBackend = (
            inner if inner is not None else httpcore.AnyIOBackend()
        )

    async def resolve_and_validate(self, host: str, port: int) -> list[str]:
        """解析并校验：主机名自身与**所有**解析结果都必须通过策略，否则整体拒绝。"""
        try:
            validate_upstream_host(host, allow_private=self._allow_private)
        except ValueError:
            raise UpstreamAddressBlockedError("Upstream address is not allowed") from None

        try:
            addresses = await self._resolver(host, port)
        except OSError as exc:
            raise httpcore.ConnectError("Upstream host could not be resolved") from exc
        if not addresses:
            raise httpcore.ConnectError("Upstream host could not be resolved")

        for address in addresses:
            try:
                validate_upstream_host(address, allow_private=self._allow_private)
            except ValueError:
                raise UpstreamAddressBlockedError("Upstream address is not allowed") from None
        return addresses

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        deadline = None if timeout is None else time.monotonic() + timeout
        try:
            async with asyncio.timeout(timeout):
                addresses = await self.resolve_and_validate(host, port)
        except TimeoutError:
            raise httpcore.ConnectTimeout("Upstream host resolution timed out") from None

        options = list(socket_options) if socket_options is not None else None
        last_error: Exception | None = None
        for address in addresses:
            remaining = None if deadline is None else max(deadline - time.monotonic(), 0.001)
            try:
                # 直接连接已校验的 IP 字面量：anyio 对 IP 字面量不再做 DNS 解析
                return await self._inner.connect_tcp(
                    address,
                    port,
                    timeout=remaining,
                    local_address=local_address,
                    socket_options=options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last_error = exc
        assert last_error is not None
        raise last_error

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        # 渠道 base_url 只允许 http/https；任何 UDS 连接都属于绕过出站策略
        raise UpstreamAddressBlockedError("Unix sockets are not allowed for upstream traffic")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


@dataclass(frozen=True, slots=True)
class PoolStats:
    """上游连接池快照：``borrowed`` 为正被请求占用（非空闲、未关闭）的连接数。"""

    total: int
    idle: int
    borrowed: int


class _ResponseStream(httpx.AsyncByteStream):
    """把 httpcore 响应流适配为 httpx 的 ``AsyncByteStream``（读取/关闭时映射异常）。"""

    def __init__(self, httpcore_stream: AsyncIterable[bytes]) -> None:
        self._httpcore_stream = httpcore_stream

    async def __aiter__(self) -> AsyncIterator[bytes]:
        with _map_httpcore_exceptions():
            async for part in self._httpcore_stream:
                yield part

    async def aclose(self) -> None:
        aclose = getattr(self._httpcore_stream, "aclose", None)
        if aclose is not None:
            with _map_httpcore_exceptions():
                await aclose()


# httpcore 异常 → httpx 公共异常（与 httpx 自带映射一致；多个匹配时取最具体者）
_EXCEPTION_MAP: tuple[tuple[type[Exception], type[httpx.HTTPError]], ...] = (
    (httpcore.TimeoutException, httpx.TimeoutException),
    (httpcore.ConnectTimeout, httpx.ConnectTimeout),
    (httpcore.ReadTimeout, httpx.ReadTimeout),
    (httpcore.WriteTimeout, httpx.WriteTimeout),
    (httpcore.PoolTimeout, httpx.PoolTimeout),
    (httpcore.NetworkError, httpx.NetworkError),
    (httpcore.ConnectError, httpx.ConnectError),
    (httpcore.ReadError, httpx.ReadError),
    (httpcore.WriteError, httpx.WriteError),
    (httpcore.ProxyError, httpx.ProxyError),
    (httpcore.UnsupportedProtocol, httpx.UnsupportedProtocol),
    (httpcore.ProtocolError, httpx.ProtocolError),
    (httpcore.LocalProtocolError, httpx.LocalProtocolError),
    (httpcore.RemoteProtocolError, httpx.RemoteProtocolError),
)


@contextlib.contextmanager
def _map_httpcore_exceptions() -> Iterator[None]:
    try:
        yield
    except Exception as exc:
        mapped: type[httpx.HTTPError] | None = None
        for from_exc, to_exc in _EXCEPTION_MAP:
            if isinstance(exc, from_exc) and (mapped is None or issubclass(to_exc, mapped)):
                mapped = to_exc
        if mapped is None:
            raise
        raise mapped(str(exc)) from exc


class GuardedAsyncTransport(httpx.AsyncBaseTransport):
    """``httpx`` 传输层：所有出站连接都经 ``SSRFGuardedBackend``，不走任何代理。

    直接继承 httpx 的**公开扩展基类** ``AsyncBaseTransport`` 并**自行持有**使用守卫后端的
    ``httpcore.AsyncConnectionPool``：不调用 ``AsyncHTTPTransport.__init__``（不会先建出一个
    无守卫连接池），也不覆写 httpx 的任何私有属性。因此 httpx 内部实现变化不可能让流量
    悄悄回退到无守卫的连接池——要么经守卫后端，要么根本无法发请求（fail-closed）。
    """

    def __init__(
        self,
        *,
        backend: SSRFGuardedBackend,
        limits: httpx.Limits,
        verify: bool = True,
    ) -> None:
        self.backend = backend
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(verify=verify, trust_env=False),
            max_connections=limits.max_connections,
            max_keepalive_connections=limits.max_keepalive_connections,
            keepalive_expiry=limits.keepalive_expiry,
            http1=True,
            http2=False,
            network_backend=backend,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        assert isinstance(request.stream, httpx.AsyncByteStream)
        pool_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        with _map_httpcore_exceptions():
            response = await self._pool.handle_async_request(pool_request)
        assert isinstance(response.stream, AsyncIterable)
        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=_ResponseStream(response.stream),
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()

    def pool_stats(self) -> PoolStats:
        total = idle = borrowed = 0
        for connection in self._pool.connections:
            if connection.is_closed():
                continue
            total += 1
            if connection.is_idle():
                idle += 1
            else:
                borrowed += 1
        return PoolStats(total=total, idle=idle, borrowed=borrowed)


class UpstreamClient(httpx.AsyncClient):
    """全局共享的上游 HTTP 客户端：固定使用 ``GuardedAsyncTransport``，并公开引用它。"""

    def __init__(self, transport: GuardedAsyncTransport) -> None:
        super().__init__(
            transport=transport,
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(None),
        )
        self.guarded_transport = transport

    def pool_stats(self) -> PoolStats:
        return self.guarded_transport.pool_stats()


def create_upstream_client(
    settings: Settings,
    *,
    resolver: Resolver | None = None,
    inner_backend: httpcore.AsyncNetworkBackend | None = None,
    verify: bool = True,
) -> UpstreamClient:
    """创建全局共享的上游 ``httpx.AsyncClient``（lifespan 内创建/关闭）。

    - 连接池上限、保活参数来自 ``Settings``；
    - ``follow_redirects=False``（重定向可把请求带到未校验的地址，一律不跟随）；
    - 不读取环境代理（``trust_env=False``），避免经代理绕过连接时校验；
    - 请求级超时由 ``stream_proxy`` 逐请求设置（连接/首包取渠道 ``timeout_ms``）。
    """
    limits = httpx.Limits(
        max_connections=settings.upstream_pool_max_connections,
        max_keepalive_connections=settings.upstream_pool_max_keepalive,
        keepalive_expiry=settings.upstream_keepalive_expiry_seconds,
    )
    backend = SSRFGuardedBackend(
        allow_private=settings.allow_private_upstream_urls,
        resolver=resolver,
        inner=inner_backend,
    )
    transport = GuardedAsyncTransport(backend=backend, limits=limits, verify=verify)
    return UpstreamClient(transport)


def get_pool_stats(client: httpx.AsyncClient) -> PoolStats | None:
    """读取 ``create_upstream_client`` 创建的客户端的连接池统计（其他客户端返回 None）。"""
    if isinstance(client, UpstreamClient):
        return client.pool_stats()
    return None


__all__ = [
    "GuardedAsyncTransport",
    "PoolStats",
    "Resolver",
    "SSRFGuardedBackend",
    "UpstreamAddressBlockedError",
    "UpstreamClient",
    "create_upstream_client",
    "default_resolver",
    "get_pool_stats",
]
