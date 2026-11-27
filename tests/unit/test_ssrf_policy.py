"""【一般-3】上游渠道 base_url 的 SSRF 防护（M1：字面量主机 + 路径；DNS 后校验归 M2）。"""

from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from fluxgate.api.admin.schemas.channels import (
    ChannelCreateRequest,
    ChannelUpdateRequest,
    normalize_http_base_url,
)
from fluxgate.config import Settings, get_settings
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

# 任何环境（含 allow_private_upstream_urls=True）都必须拒绝：链路本地/云元数据地址与歧义数字主机
ALWAYS_BLOCKED = [
    "http://169.254.169.254/latest/meta-data",
    "https://169.254.0.1",
    "http://169.254.169.254.:80",
    "http://[fe80::1]/",
    "http://[febf::abcd]:8080/v1",
    "http://[::ffff:169.254.169.254]/",
    "http://100.100.100.200/latest/meta-data",
    "http://[fd00:ec2::254]/latest",
    # 歧义数字写法：十进制整数 / 十六进制 / 八进制 / 省略段，libc 会解析成真实 IP
    "http://2852039166/",
    "http://0xa9fea9fe/",
    "http://0251.0376.0251.0376/",
    "http://169.254.43518/",
    "http://0x7f.1/",
]

PATH_TRAVERSAL = [
    "https://example.com/v1/../admin",
    "https://example.com/..",
    "https://example.com/a/../b",
    "https://example.com/%2e%2e/x",
    "https://example.com/a/%2E%2E",
]

# allow_private_upstream_urls=False 时额外拒绝：回环 / 私网 / localhost / 未指定 / CGNAT
PRIVATE_BLOCKED = [
    "http://localhost:8001",
    "http://LOCALHOST",
    "http://localhost.",
    "http://api.localhost/v1",
    "http://127.0.0.1:18001",
    "http://127.1.2.3",
    "http://[::1]:8000",
    "http://10.0.0.5",
    "http://192.168.1.1/v1",
    "http://172.16.0.1",
    "http://0.0.0.0",
    "http://[::]",
    "http://100.64.0.1",
    "http://[::ffff:127.0.0.1]/",
    "http://[fc00::1]/",
]

PUBLIC_OK = [
    "https://api.openai.com/v1",
    "https://api.deepseek.com/v1///",
    "http://8.8.8.8:8080",
    "https://example.com/v1..2/chat",
    "http://mock-upstream:8001/",  # 主机名不在 M1 解析，DNS 后校验属于 M2
    "https://[2606:4700:4700::1111]/v1",
]


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("url", ALWAYS_BLOCKED)
def test_link_local_metadata_and_ambiguous_numeric_hosts_always_rejected(
    url: str, allow_private: bool
) -> None:
    with pytest.raises(ValueError):
        normalize_http_base_url(url, allow_private=allow_private)


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("url", PATH_TRAVERSAL)
def test_dotdot_path_segments_rejected(url: str, allow_private: bool) -> None:
    with pytest.raises(ValueError, match=r"\.\."):
        normalize_http_base_url(url, allow_private=allow_private)


@pytest.mark.parametrize("url", PRIVATE_BLOCKED)
def test_private_hosts_rejected_when_not_allowed(url: str) -> None:
    with pytest.raises(ValueError, match="private"):
        normalize_http_base_url(url, allow_private=False)


@pytest.mark.parametrize("url", PRIVATE_BLOCKED)
def test_private_hosts_accepted_when_allowed(url: str) -> None:
    assert normalize_http_base_url(url, allow_private=True)


@pytest.mark.parametrize("allow_private", [True, False])
@pytest.mark.parametrize("url", PUBLIC_OK)
def test_public_urls_accepted_everywhere(url: str, allow_private: bool) -> None:
    result = normalize_http_base_url(url, allow_private=allow_private)
    assert not result.endswith("/")


# --------------------------------------------------------------------------- Settings
@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> pytest.MonkeyPatch:
    monkeypatch.chdir(tmp_path)
    for key in ("APP_ENV", "ADMIN_BOOTSTRAP_TOKEN", "FERNET_KEY", "ALLOW_PRIVATE_UPSTREAM_URLS"):
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def _prod_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "a-strong-production-admin-token")
    monkeypatch.setenv("FERNET_KEY", Fernet.generate_key().decode())


@pytest.mark.parametrize(("env", "expected"), [("dev", True), ("test", True), ("prod", False)])
def test_allow_private_upstream_urls_default_depends_on_env(
    clean_env: pytest.MonkeyPatch, env: str, expected: bool
) -> None:
    clean_env.setenv("APP_ENV", env)
    if env == "prod":
        _prod_env(clean_env)
    assert Settings().allow_private_upstream_urls is expected


def test_allow_private_upstream_urls_explicit_override_and_empty_string(
    clean_env: pytest.MonkeyPatch,
) -> None:
    _prod_env(clean_env)
    clean_env.setenv("ALLOW_PRIVATE_UPSTREAM_URLS", "true")
    assert Settings().allow_private_upstream_urls is True
    clean_env.setenv("ALLOW_PRIVATE_UPSTREAM_URLS", "")  # compose 透传空值 = 使用环境默认
    assert Settings().allow_private_upstream_urls is False
    clean_env.setenv("APP_ENV", "dev")
    clean_env.setenv("ALLOW_PRIVATE_UPSTREAM_URLS", "false")
    assert Settings().allow_private_upstream_urls is False


def _create_payload(base_url: str) -> dict[str, object]:
    return {
        "name": "c",
        "provider_type": "mock",
        "base_url": base_url,
        "api_key": "sk-ssrf-12345678",
    }


def test_channel_schemas_follow_settings_in_prod(clean_env: pytest.MonkeyPatch) -> None:
    _prod_env(clean_env)
    get_settings.cache_clear()
    with pytest.raises(ValidationError, match="private"):
        ChannelCreateRequest.model_validate(_create_payload("http://127.0.0.1:18001"))
    with pytest.raises(ValidationError, match="private"):
        ChannelUpdateRequest.model_validate({"base_url": "http://localhost:8001"})
    assert ChannelCreateRequest.model_validate(_create_payload("https://api.openai.com/v1"))


def test_channel_schemas_allow_loopback_in_dev_but_never_metadata(
    clean_env: pytest.MonkeyPatch,
) -> None:
    get_settings.cache_clear()
    assert ChannelCreateRequest.model_validate(_create_payload("http://127.0.0.1:18001"))
    with pytest.raises(ValidationError):
        ChannelCreateRequest.model_validate(_create_payload("http://169.254.169.254"))
    with pytest.raises(ValidationError):
        ChannelUpdateRequest.model_validate({"base_url": "https://example.com/a/../b"})


async def test_admin_channel_endpoint_rejects_metadata_url_with_422(
    clean_env: pytest.MonkeyPatch,
) -> None:
    clean_env.setenv("ADMIN_BOOTSTRAP_TOKEN", "ssrf-admin-token")
    clean_env.setenv("FERNET_KEY", Fernet.generate_key().decode())
    get_settings.cache_clear()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()),
        base_url="http://testserver",
        headers={"Authorization": "Bearer ssrf-admin-token"},
    ) as ac:
        for url in ("http://169.254.169.254/latest", "https://example.com/../x"):
            resp = await ac.post("/admin/channels", json=_create_payload(url))
            assert resp.status_code == 422, (url, resp.text)
            assert resp.json()["error"]["code"] == "validation_error"
