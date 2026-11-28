"""一般-5：GuardedAsyncTransport 的 fail-closed 保证与依赖声明。

出站连接要么经 ``SSRFGuardedBackend``，要么根本发不出去：传输层直接继承 httpx 公开基类
``AsyncBaseTransport`` 并自持 httpcore 连接池，不再依赖 ``AsyncHTTPTransport`` 的私有属性。
"""

import tomllib
from pathlib import Path

import httpcore
import httpx
import pytest
from test_safe_network import RecordingBackend, _resolver

from fluxgate.config import Settings
from fluxgate.core.proxy import safe_network
from fluxgate.core.proxy.safe_network import (
    GuardedAsyncTransport,
    SSRFGuardedBackend,
    UpstreamClient,
    create_upstream_client,
    get_pool_stats,
)

pytestmark = pytest.mark.unit

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"
URLS = [
    "http://a.example/v1",
    "https://a.example:8443/v1/chat/completions",
    "http://127.0.0.1:8001/",
    "http://[::1]:8001/",
    "https://[2606:4700:4700::1111]/",
]


def test_transport_is_a_plain_async_base_transport_not_the_default_http_transport() -> None:
    assert issubclass(GuardedAsyncTransport, httpx.AsyncBaseTransport)
    assert not issubclass(GuardedAsyncTransport, httpx.AsyncHTTPTransport)


async def test_client_never_constructs_the_unguarded_default_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("httpx.AsyncHTTPTransport must never be constructed")

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "__init__", forbidden)
    client = create_upstream_client(Settings(allow_private_upstream_urls=False))
    try:
        assert isinstance(client, UpstreamClient)
        assert isinstance(client.guarded_transport, GuardedAsyncTransport)
        assert isinstance(client.guarded_transport.backend, SSRFGuardedBackend)
    finally:
        await client.aclose()


@pytest.mark.parametrize("with_env_proxies", [False, True], ids=["no-env", "env-proxies"])
async def test_every_url_is_served_by_the_guarded_transport_only(
    monkeypatch: pytest.MonkeyPatch, with_env_proxies: bool
) -> None:
    if with_env_proxies:
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"):
            monkeypatch.setenv(name, "http://127.0.0.1:9")
    client = create_upstream_client(Settings(allow_private_upstream_urls=True))
    try:
        assert isinstance(client, UpstreamClient)
        guarded = client.guarded_transport
        assert not client._mounts  # noqa: SLF001  没有任何代理/路由挂载点可绕开守卫
        assert client._transport is guarded  # noqa: SLF001
        for url in URLS:
            assert client._transport_for_url(httpx.URL(url)) is guarded  # noqa: SLF001
        assert get_pool_stats(client) == guarded.pool_stats()
    finally:
        await client.aclose()


async def test_all_outbound_connections_pass_through_the_guard_backend() -> None:
    inner = RecordingBackend()
    resolver = _resolver(["93.184.216.34"])
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=False), resolver=resolver, inner_backend=inner
    )
    try:
        for url in ("http://a.example/x", "http://b.example:8080/y", "https://c.example/z"):
            with pytest.raises(httpx.HTTPError):  # RecordingBackend 的假流读不到数据
                await client.get(url)
    finally:
        await client.aclose()
    # 解析器只被守卫后端调用；内层后端只收到已校验的 IP 字面量，从未收到主机名
    assert resolver.calls == [("a.example", 80), ("b.example", 8080), ("c.example", 443)]
    assert inner.connects == [
        ("93.184.216.34", 80),
        ("93.184.216.34", 8080),
        ("93.184.216.34", 443),
    ]


async def test_guard_rejection_still_prevents_any_inner_connection() -> None:
    inner = RecordingBackend()
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=False),
        resolver=_resolver(["10.0.0.5"]),
        inner_backend=inner,
    )
    try:
        with pytest.raises(httpx.ConnectError):
            await client.get("http://internal.example/")
    finally:
        await client.aclose()
    assert inner.connects == []


@pytest.mark.parametrize(
    ("raised", "expected"),
    [
        (httpcore.PoolTimeout("p"), httpx.PoolTimeout),
        (httpcore.ConnectTimeout("c"), httpx.ConnectTimeout),
        (httpcore.ReadTimeout("r"), httpx.ReadTimeout),
        (httpcore.ConnectError("e"), httpx.ConnectError),
        (httpcore.ReadError("r"), httpx.ReadError),
        (httpcore.RemoteProtocolError("p"), httpx.RemoteProtocolError),
        (httpcore.UnsupportedProtocol("u"), httpx.UnsupportedProtocol),
    ],
)
def test_httpcore_exceptions_map_to_the_most_specific_httpx_exception(
    raised: Exception, expected: type[httpx.HTTPError]
) -> None:
    with pytest.raises(expected) as info:
        with safe_network._map_httpcore_exceptions():  # noqa: SLF001
            raise raised
    assert type(info.value) is expected
    assert info.value.__cause__ is raised


async def test_unsupported_scheme_is_reported_as_httpx_unsupported_protocol() -> None:
    client = create_upstream_client(Settings(allow_private_upstream_urls=True))
    try:
        with pytest.raises(httpx.UnsupportedProtocol):
            await client.get("ftp://example.com/x")
    finally:
        await client.aclose()


def test_pyproject_pins_httpx_and_declares_httpcore_directly() -> None:
    dependencies = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]["dependencies"]
    assert "httpx>=0.27,<1.0" in dependencies
    assert "httpcore>=1.0,<2.0" in dependencies
