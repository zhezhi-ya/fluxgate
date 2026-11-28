"""严重-2：IPv6 内嵌 IPv4（NAT64 / SIIT / IPv4-compatible / 6to4 / Teredo）的 SSRF 解包校验。

同一套 ``validate_upstream_host`` 被三处复用，这里逐层覆盖：
单元（策略函数）→ 管理 API 创建/更新渠道（静态校验）→ 连接层（解析结果与字面量主机）。
"""

import ipaddress
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from test_safe_network import RecordingBackend, _backend, _resolver

from fluxgate.api.admin.schemas.channels import ChannelCreateRequest, normalize_http_base_url
from fluxgate.config import Settings, get_settings
from fluxgate.core.proxy.safe_network import UpstreamAddressBlockedError, create_upstream_client
from fluxgate.core.proxy.url_policy import embedded_ipv4_addresses, validate_upstream_host
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

# 任何环境（含 allow_private=True）都必须拒绝：以任何方式内嵌 169.254/16 或云元数据地址
EMBEDDED_LINK_LOCAL = [
    "::ffff:169.254.169.254",  # IPv4-mapped
    "::ffff:a9fe:a9fe",
    "64:ff9b::a9fe:a9fe",  # RFC 6052 NAT64 众所周知前缀
    "64:ff9b::169.254.169.254",
    "64:ff9b:1::a9fe:a9fe",  # RFC 8215 本地使用前缀（/96 布局）
    "64:ff9b:1:a9fe:a9:fe00::",  # 本地使用前缀（/48 布局，跳过 u 字节）
    "::ffff:0:169.254.169.254",  # SIIT IPv4-translated
    "::ffff:0:a9fe:a9fe",
    "::169.254.169.254",  # IPv4-compatible
    "::a9fe:a9fe",
    "2002:a9fe:a9fe::1",  # 6to4
    "2002:a9fe:a9fe:1:2:3:4:5",
    "2001:0:a9fe:a9fe::a247:27dd",  # Teredo 服务器地址
    "2001:0:5db8:d822::5601:5601",  # Teredo 客户端地址（取反后为 169.254.169.254）
    "64:ff9b::6464:64c8",  # 100.100.100.200（阿里云元数据）
    "64:ff9b::a9fe:1",  # 169.254.0.1（整个链路本地网段）
]

# allow_private=False 时额外拒绝：内嵌私网/回环，以及 NAT64 前缀本身（即使内嵌公网地址）
EMBEDDED_PRIVATE = [
    "64:ff9b::a00:1",  # 10.0.0.1
    "64:ff9b::7f00:1",  # 127.0.0.1
    "64:ff9b::c0a8:1",  # 192.168.0.1
    "64:ff9b::808:808",  # 8.8.8.8：NAT64 前缀在 prod 下一律视为非公网
    "64:ff9b:1::808:808",
    "::ffff:0:10.0.0.1",
    "::ffff:0:7f00:1",
    "::10.0.0.1",
    "::7f00:1",
    "2002:a00:1::1",  # 6to4 内嵌 10.0.0.1
    "2002:7f00:1::1",
    "2002:808:808::1",  # 6to4 前缀本身非全局
    "2001:0:5db8:d822::f5ff:fffe",  # Teredo 客户端 10.0.0.1
]

# 两种配置下都应放行的公网地址（防止过度拦截）
PUBLIC_OK = ["2606:4700:4700::1111", "::ffff:8.8.8.8", "2a00:1450:4001:81b::200e"]

ALLOWED_WHEN_PRIVATE_OK = [
    "64:ff9b::7f00:1",
    "::ffff:0:127.0.0.1",
    "2002:7f00:1::1",
    "::10.0.0.1",
    "64:ff9b::a00:1",
]


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("host", [*EMBEDDED_LINK_LOCAL, "fe80::1%eth0"])
def test_embedded_link_local_and_metadata_are_rejected_in_every_environment(
    host: str, allow_private: bool
) -> None:
    with pytest.raises(ValueError, match="link-local|metadata"):
        validate_upstream_host(host, allow_private=allow_private)


@pytest.mark.parametrize("host", EMBEDDED_PRIVATE)
def test_embedded_private_and_nat64_are_rejected_when_private_is_not_allowed(host: str) -> None:
    with pytest.raises(ValueError):
        validate_upstream_host(host, allow_private=False)


@pytest.mark.parametrize("host", ALLOWED_WHEN_PRIVATE_OK)
def test_embedded_loopback_and_private_stay_allowed_when_private_is_allowed(host: str) -> None:
    validate_upstream_host(host, allow_private=True)  # 不抛异常


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("host", PUBLIC_OK)
def test_public_addresses_are_not_over_blocked(host: str, allow_private: bool) -> None:
    validate_upstream_host(host, allow_private=allow_private)


def _extract(text: str) -> set[str]:
    ip = ipaddress.ip_address(text)
    assert isinstance(ip, ipaddress.IPv6Address)
    return {str(v4) for v4 in embedded_ipv4_addresses(ip)}


def test_embedded_ipv4_extraction_covers_every_family() -> None:
    assert _extract("::ffff:169.254.169.254") == {"169.254.169.254"}
    assert _extract("64:ff9b::a9fe:a9fe") == {"169.254.169.254"}
    assert "169.254.169.254" in _extract("64:ff9b:1::a9fe:a9fe")
    assert "169.254.169.254" in _extract("64:ff9b:1:a9fe:a9:fe00::")
    assert _extract("::ffff:0:a9fe:a9fe") == {"169.254.169.254"}
    assert _extract("::a9fe:a9fe") == {"169.254.169.254"}
    assert _extract("2002:a9fe:a9fe::1") == {"169.254.169.254"}
    assert _extract("2001:0:a9fe:a9fe::a247:27dd") == {"169.254.169.254", "93.184.216.34"}
    assert _extract("2001:0:5db8:d822::5601:5601") == {"93.184.216.34", "169.254.169.254"}
    assert _extract("2606:4700:4700::1111") == set()


# --------------------------------------------------------------------------- 管理 API（静态校验）


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("host", EMBEDDED_LINK_LOCAL)
def test_normalize_base_url_rejects_embedded_link_local(host: str, allow_private: bool) -> None:
    with pytest.raises(ValueError):
        normalize_http_base_url(f"http://[{host}]:8080/v1", allow_private=allow_private)


def _channel_payload(base_url: str) -> dict[str, object]:
    return {
        "name": "c",
        "provider_type": "mock",
        "base_url": base_url,
        "api_key": "sk-ssrf-12345678",
    }


async def _expect_422(urls: list[str], *, prod: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    token = "ssrf-admin-token-0123456789"
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", token)
    monkeypatch.setenv("FERNET_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("APP_ENV", "prod" if prod else "dev")
    monkeypatch.delenv("ALLOW_PRIVATE_UPSTREAM_URLS", raising=False)
    get_settings.cache_clear()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()),
        base_url="http://testserver",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        for url in urls:
            resp = await client.post("/admin/channels", json=_channel_payload(url))
            assert resp.status_code == 422, (url, resp.text)
            assert resp.json()["error"]["code"] == "validation_error"
            assert "169.254" not in resp.text  # 不回显被拒绝的内部地址


@pytest.mark.parametrize("prod", [False, True], ids=["dev", "prod"])
async def test_admin_api_rejects_channel_with_embedded_link_local_host(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prod: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    urls = [f"http://[{host}]/v1" for host in EMBEDDED_LINK_LOCAL]
    await _expect_422(urls, prod=prod, monkeypatch=monkeypatch)


async def test_admin_api_in_prod_rejects_embedded_private_and_nat64_hosts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    urls = [f"http://[{host}]:8001" for host in EMBEDDED_PRIVATE]
    await _expect_422(urls, prod=True, monkeypatch=monkeypatch)


def test_channel_schema_accepts_embedded_private_in_dev_but_never_link_local(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "dev")
    monkeypatch.delenv("ALLOW_PRIVATE_UPSTREAM_URLS", raising=False)
    get_settings.cache_clear()
    assert ChannelCreateRequest.model_validate(_channel_payload("http://[64:ff9b::7f00:1]:8001"))
    with pytest.raises(ValueError):
        ChannelCreateRequest.model_validate(_channel_payload("http://[64:ff9b::a9fe:a9fe]"))


# --------------------------------------------------------------------------- 连接层


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("resolved", EMBEDDED_LINK_LOCAL)
async def test_connection_layer_blocks_dns_answers_with_embedded_link_local(
    resolved: str, allow_private: bool
) -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=allow_private, resolver=_resolver([resolved]), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("evil.example.com", 80)
    assert inner.connects == []


@pytest.mark.parametrize("resolved", EMBEDDED_PRIVATE)
async def test_connection_layer_blocks_embedded_private_when_not_allowed(resolved: str) -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=False, resolver=_resolver([resolved]), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("evil.example.com", 80)
    assert inner.connects == []


async def test_one_embedded_bad_answer_among_public_ones_rejects_everything() -> None:
    inner = RecordingBackend()
    answers = ["93.184.216.34", "64:ff9b::a9fe:a9fe", "2606:4700:4700::1111"]
    backend = _backend(allow_private=True, resolver=_resolver(answers), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("multi.example.com", 443)
    assert inner.connects == []


@pytest.mark.parametrize("allow_private", [True, False])
async def test_httpx_client_blocks_embedded_link_local_literal_and_resolution(
    allow_private: bool,
) -> None:
    inner = RecordingBackend()
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=allow_private),
        resolver=_resolver(["64:ff9b::a9fe:a9fe"]),
        inner_backend=inner,
    )
    try:
        with pytest.raises(httpx.ConnectError):
            await client.get("http://[2002:a9fe:a9fe::1]/latest/meta-data")  # 字面量主机
        with pytest.raises(httpx.ConnectError):
            await client.get("http://rebind.example.com/latest/meta-data")  # DNS 结果
    finally:
        await client.aclose()
    assert inner.connects == []
