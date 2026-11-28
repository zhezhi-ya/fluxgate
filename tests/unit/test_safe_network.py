"""出站 SSRF 防护网络层测试（强约束 6）：连接时 DNS 校验、逐 IP 校验、直连已校验 IP。"""

import ssl
from collections.abc import Iterable
from typing import Any

import httpcore
import httpx
import pytest

from dataplane_support import Behavior, FakeUpstream, make_sse_stream
from fluxgate.config import Settings
from fluxgate.core.proxy.safe_network import (
    GuardedAsyncTransport,
    SSRFGuardedBackend,
    UpstreamAddressBlockedError,
    create_upstream_client,
    default_resolver,
)

pytestmark = pytest.mark.unit


class FakeStream(httpcore.AsyncNetworkStream):
    def __init__(self, owner: "RecordingBackend") -> None:
        self.owner = owner

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        raise httpcore.ReadError("fake stream has no data")

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.owner.writes.append(buffer)

    async def aclose(self) -> None:
        return None

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.owner.tls_hostnames.append(server_hostname)
        raise httpcore.ConnectError("stop after recording SNI")


class RecordingBackend(httpcore.AsyncNetworkBackend):
    """假的“内层”网络后端：只记录被要求连接的目标，不真正联网。"""

    def __init__(self, failing: Iterable[str] = ()) -> None:
        self.connects: list[tuple[str, int]] = []
        self.writes: list[bytes] = []
        self.tls_hostnames: list[str | None] = []
        self.failing = set(failing)

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.connects.append((host, port))
        if host in self.failing:
            raise httpcore.ConnectError("refused")
        return FakeStream(self)

    async def sleep(self, seconds: float) -> None:
        return None


def _resolver(*answers: list[str]) -> Any:
    """依次返回给定解析结果的假解析器（用完后重复最后一个），并记录调用次数。"""
    calls: list[tuple[str, int]] = []

    async def resolve(host: str, port: int) -> list[str]:
        calls.append((host, port))
        return answers[min(len(calls), len(answers)) - 1]

    resolve.calls = calls  # type: ignore[attr-defined]
    return resolve


def _backend(*, allow_private: bool, resolver: Any, inner: RecordingBackend) -> SSRFGuardedBackend:
    return SSRFGuardedBackend(allow_private=allow_private, resolver=resolver, inner=inner)


@pytest.mark.parametrize(
    "resolved",
    [["127.0.0.1"], ["::1"], ["10.1.2.3"], ["192.168.0.5"], ["172.16.0.9"], ["0.0.0.0"]],
)
async def test_loopback_and_private_resolutions_are_rejected_when_not_allowed(
    resolved: list[str],
) -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=False, resolver=_resolver(resolved), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("innocent.example.com", 443)
    assert inner.connects == []


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "10.0.0.7", "foo.localhost", "[::1]"])
async def test_private_hosts_are_rejected_before_any_resolution(host: str) -> None:
    inner = RecordingBackend()
    resolver = _resolver(["93.184.216.34"])
    backend = _backend(allow_private=False, resolver=resolver, inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp(host.strip("[]"), 80)
    assert inner.connects == []


async def test_loopback_is_allowed_when_private_upstreams_are_allowed() -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=True, resolver=_resolver(["127.0.0.1"]), inner=inner)
    await backend.connect_tcp("localhost", 8001)
    assert inner.connects == [("127.0.0.1", 8001)]


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize(
    "resolved",
    [
        "169.254.169.254",
        "169.254.1.1",
        "fe80::1",
        "::ffff:169.254.169.254",
        "100.100.100.200",
        "fd00:ec2::254",
    ],
)
async def test_link_local_and_metadata_are_always_rejected(
    allow_private: bool, resolved: str
) -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=allow_private, resolver=_resolver([resolved]), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("metadata.attacker.example", 80)
    assert inner.connects == []


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("literal", ["169.254.169.254", "fe80::1", "2852039166", "0xa9fea9fe"])
async def test_link_local_literals_and_ambiguous_numeric_hosts_are_always_rejected(
    allow_private: bool, literal: str
) -> None:
    inner = RecordingBackend()
    backend = _backend(
        allow_private=allow_private, resolver=_resolver(["93.184.216.34"]), inner=inner
    )
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp(literal, 80)
    assert inner.connects == []


@pytest.mark.parametrize("bad_position", [0, 1, 2])
async def test_one_bad_address_among_many_rejects_the_whole_resolution(bad_position: int) -> None:
    answers = ["93.184.216.34", "93.184.216.35", "93.184.216.36"]
    answers.insert(bad_position, "169.254.169.254")
    inner = RecordingBackend()
    backend = _backend(allow_private=True, resolver=_resolver(answers), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("multi.example.com", 443)
    assert inner.connects == []  # 连好的公网 IP 也不连：整体拒绝


async def test_connects_to_the_validated_ip_literal_and_resolves_only_once() -> None:
    inner = RecordingBackend()
    resolver = _resolver(["93.184.216.34"], ["169.254.169.254"])  # 第二次解析会被“重绑定”
    backend = _backend(allow_private=False, resolver=resolver, inner=inner)
    await backend.connect_tcp("rebind.example.com", 443)
    assert inner.connects == [("93.184.216.34", 443)]  # 直连 IP，从不把主机名交给内层
    assert len(resolver.calls) == 1  # 校验与连接之间没有第二次解析 -> 无 rebinding 竞态


async def test_falls_back_to_next_validated_address_on_connect_error() -> None:
    inner = RecordingBackend(failing={"93.184.216.34"})
    resolver = _resolver(["93.184.216.34", "93.184.216.35"])
    backend = _backend(allow_private=False, resolver=resolver, inner=inner)
    await backend.connect_tcp("dual.example.com", 80)
    assert inner.connects == [("93.184.216.34", 80), ("93.184.216.35", 80)]


async def test_all_addresses_failing_raises_connect_error_not_block() -> None:
    inner = RecordingBackend(failing={"93.184.216.34"})
    backend = _backend(allow_private=False, resolver=_resolver(["93.184.216.34"]), inner=inner)
    with pytest.raises(httpcore.ConnectError) as info:
        await backend.connect_tcp("down.example.com", 80)
    assert not isinstance(info.value, UpstreamAddressBlockedError)


async def test_unresolvable_host_is_a_connect_error() -> None:
    async def failing(host: str, port: int) -> list[str]:
        raise OSError("nxdomain")

    backend = _backend(allow_private=False, resolver=failing, inner=RecordingBackend())
    with pytest.raises(httpcore.ConnectError):
        await backend.connect_tcp("nx.example.com", 80)


async def test_unix_sockets_are_blocked() -> None:
    backend = _backend(allow_private=True, resolver=_resolver([]), inner=RecordingBackend())
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_unix_socket("/var/run/docker.sock")


async def test_blocked_error_message_does_not_echo_the_address() -> None:
    backend = _backend(
        allow_private=False, resolver=_resolver(["10.9.8.7"]), inner=RecordingBackend()
    )
    with pytest.raises(UpstreamAddressBlockedError) as info:
        await backend.connect_tcp("evil.example.com", 80)
    assert "10.9.8.7" not in str(info.value)


# --------------------------------------------------------------------------- 经 httpx 的端到端接线


async def test_httpx_client_rebinding_to_metadata_is_blocked_end_to_end() -> None:
    inner = RecordingBackend()
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=False),
        resolver=_resolver(["169.254.169.254"]),
        inner_backend=inner,
    )
    try:
        with pytest.raises(httpx.ConnectError) as info:
            await client.get("http://rebind.example.com/latest/meta-data")
    finally:
        await client.aclose()
    assert inner.connects == []
    cause: BaseException | None = info.value
    chain: list[BaseException] = []
    while cause is not None:
        chain.append(cause)
        cause = cause.__cause__
    assert any(isinstance(c, UpstreamAddressBlockedError) for c in chain)
    assert "169.254" not in str(info.value)


async def test_https_keeps_original_hostname_for_sni_and_host_header() -> None:
    inner = RecordingBackend()
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=False),
        resolver=_resolver(["93.184.216.34"]),
        inner_backend=inner,
    )
    try:
        with pytest.raises(httpx.ConnectError):
            await client.get("https://api.example.com/v1/chat/completions")
        with pytest.raises(httpx.ReadError):
            await client.get("http://api.example.com:8080/x")
    finally:
        await client.aclose()
    assert inner.connects[0] == ("93.184.216.34", 443)  # 连的是已校验 IP
    assert inner.tls_hostnames == ["api.example.com"]  # SNI/证书校验仍用原主机名
    assert inner.connects[1] == ("93.184.216.34", 8080)
    assert any(b"Host: api.example.com:8080" in w for w in inner.writes)


async def test_client_uses_guarded_transport_and_never_follows_redirects() -> None:
    client = create_upstream_client(Settings(allow_private_upstream_urls=True))
    try:
        assert isinstance(client._transport, GuardedAsyncTransport)  # noqa: SLF001
        assert client.follow_redirects is False
        assert client.trust_env is False
    finally:
        await client.aclose()


async def test_real_loopback_request_follows_allow_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    upstream = FakeUpstream()
    await upstream.start()
    upstream.behavior = Behavior(pieces=[make_sse_stream(["a"])])
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")  # 环境代理不得生效
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:9")
    allowed = create_upstream_client(Settings(allow_private_upstream_urls=True))
    denied = create_upstream_client(Settings(allow_private_upstream_urls=False))
    try:
        resp = await allowed.get(upstream.base_url + "/x")
        assert resp.status_code == 200
        with pytest.raises(httpx.ConnectError):
            await denied.get(upstream.base_url + "/x")
        assert len(upstream.requests) == 1  # 被拒的那次根本没有连上
    finally:
        await allowed.aclose()
        await denied.aclose()
        await upstream.stop()


async def test_default_resolver_returns_deduplicated_literals() -> None:
    assert await default_resolver("127.0.0.1", 80) == ["127.0.0.1"]
    resolved = await default_resolver("localhost", 80)
    assert resolved and len(resolved) == len(set(resolved))
