"""建议-2：base_url 主机的 IDNA 归一化（静态校验、入库形式与连接时校验一致）。"""

from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest
from test_safe_network import RecordingBackend, _backend, _resolver
from test_ssrf_ipv6_embedded import _expect_422

from fluxgate.api.admin.schemas.channels import normalize_http_base_url
from fluxgate.config import Settings
from fluxgate.core.proxy.safe_network import UpstreamAddressBlockedError, create_upstream_client
from fluxgate.core.proxy.url_policy import validate_upstream_host

pytestmark = pytest.mark.unit

# 全角句号 / 半角日文句号 / 全角数字：libc 与 httpx 会还原成真实 IP，urlsplit 不会
OBFUSCATED_METADATA = [
    "http://169。254。169。254/latest/meta-data",
    "http://169．254．169．254/latest",
    "http://169｡254｡169｡254",
    "http://１６９。２５４。１６９。２５４",
    "http://169。254。169。254:8080/v1",
]


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("url", OBFUSCATED_METADATA)
def test_obfuscated_metadata_hosts_are_rejected_statically_in_every_environment(
    url: str, allow_private: bool
) -> None:
    with pytest.raises(ValueError, match="link-local|metadata"):
        normalize_http_base_url(url, allow_private=allow_private)


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("host", ["169。254。169。254", "１６９．２５４．１６９．２５４"])
def test_validate_upstream_host_normalises_the_same_way(host: str, allow_private: bool) -> None:
    with pytest.raises(ValueError):
        validate_upstream_host(host, allow_private=allow_private)


def test_obfuscated_loopback_follows_the_private_switch_and_is_stored_in_ascii() -> None:
    with pytest.raises(ValueError, match="private"):
        normalize_http_base_url("http://127。0。0。1:8001", allow_private=False)
    assert normalize_http_base_url("http://127。0。0。1:8001/v1/", allow_private=True) == (
        "http://127.0.0.1:8001/v1"
    )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("http://example。com/v1/", "http://example.com/v1"),
        ("https://bücher.example/v1", "https://xn--bcher-kva.example/v1"),
        ("http://ＥＸＡＭＰＬＥ.com:8080", "http://example.com:8080"),
    ],
)
def test_non_ascii_public_hosts_are_normalised_to_ascii(raw: str, expected: str) -> None:
    normalized = normalize_http_base_url(raw, allow_private=False)
    assert normalized == expected
    assert normalized.isascii()
    try:
        connect_host = httpx.URL(raw).raw_host.decode("ascii")
    except httpx.InvalidURL:
        return  # httpx 自己拒绝的写法（如全角字母）：入库的已是归一化 ASCII，不会再交给 httpx
    # 入库的主机与 httpx 实际连接的主机一致
    assert connect_host == urlsplit(normalized).hostname


@pytest.mark.parametrize(
    "raw", ["http://日本。。例え/v1", "http://a。。b.example", "http://" + "あ" * 70]
)
def test_hosts_that_cannot_be_idna_encoded_are_rejected(raw: str) -> None:
    with pytest.raises(ValueError, match="IDNA|host"):
        normalize_http_base_url(raw, allow_private=True)


async def test_admin_api_rejects_obfuscated_metadata_hosts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    await _expect_422(OBFUSCATED_METADATA, prod=False, monkeypatch=monkeypatch)


async def test_connection_layer_agrees_with_the_static_check() -> None:
    inner = RecordingBackend()
    backend = _backend(allow_private=True, resolver=_resolver(["93.184.216.34"]), inner=inner)
    with pytest.raises(UpstreamAddressBlockedError):
        await backend.connect_tcp("169。254。169。254", 80)  # 直接传入未归一化主机
    client = create_upstream_client(
        Settings(allow_private_upstream_urls=True),
        resolver=_resolver(["93.184.216.34"]),
        inner_backend=inner,
    )
    try:
        with pytest.raises(httpx.ConnectError):  # httpx 会把全角句号还原成 ASCII 主机
            await client.get("http://169。254。169。254/latest")
    finally:
        await client.aclose()
    assert inner.connects == []
