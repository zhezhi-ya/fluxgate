"""【一般-1】生产配置加固：拒绝示例占位值、prod 关闭文档端点、compose 环境变量。"""

from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from cryptography.fernet import Fernet
from dotenv import dotenv_values
from pydantic import ValidationError

from fluxgate.config import Settings, get_settings
from fluxgate.main import create_app

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]
ZERO_FERNET_KEY = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
CONFIG_ENV_KEYS = (
    "APP_ENV",
    "ADMIN_BOOTSTRAP_TOKEN",
    "FERNET_KEY",
    "MYSQL_DSN",
    "REDIS_URL",
    "ALLOW_PRIVATE_UPSTREAM_URLS",
)


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> pytest.MonkeyPatch:
    monkeypatch.chdir(tmp_path)  # 避免读取仓库根目录下的 .env
    for key in CONFIG_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def _prod(admin_token: str, fernet_key: str) -> Settings:
    return Settings(app_env="prod", admin_bootstrap_token=admin_token, fernet_key=fernet_key)


@pytest.mark.parametrize(
    "placeholder",
    [
        "change-me-admin-bootstrap-token",
        "change-me",
        "CHANGE-ME-please",
        "  change-me-xyz  ",
    ],
)
def test_prod_rejects_placeholder_admin_token(
    clean_env: pytest.MonkeyPatch, placeholder: str
) -> None:
    with pytest.raises(ValidationError, match="ADMIN_BOOTSTRAP_TOKEN"):
        _prod(placeholder, Fernet.generate_key().decode())


@pytest.mark.parametrize(
    "bad_key",
    [
        ZERO_FERNET_KEY,  # .env.example 中的全零示例密钥
        "change-me-32-url-safe-base64-encoded-bytes=",
    ],
)
def test_prod_rejects_placeholder_or_all_zero_fernet_key(
    clean_env: pytest.MonkeyPatch, bad_key: str
) -> None:
    with pytest.raises(ValidationError, match="FERNET_KEY") as exc:
        _prod("a-strong-production-admin-token", bad_key)
    assert bad_key not in str(exc.value)


def test_prod_accepts_real_secrets(clean_env: pytest.MonkeyPatch) -> None:
    settings = _prod("a-strong-production-admin-token", Fernet.generate_key().decode())
    assert settings.app_env == "prod"


@pytest.mark.parametrize("env", ["dev", "test"])
def test_dev_and_test_still_accept_example_placeholders(
    clean_env: pytest.MonkeyPatch, env: str
) -> None:
    settings = Settings(
        app_env=env,
        admin_bootstrap_token="change-me-admin-bootstrap-token",
        fernet_key=ZERO_FERNET_KEY,
    )
    assert settings.app_env == env


def test_env_example_values_are_rejected_in_prod_but_work_in_dev(
    clean_env: pytest.MonkeyPatch,
) -> None:
    example = dotenv_values(REPO_ROOT / ".env.example")
    token, key = example["ADMIN_BOOTSTRAP_TOKEN"] or "", example["FERNET_KEY"] or ""
    assert token and key
    with pytest.raises(ValidationError):
        _prod(token, key)
    dev = Settings(admin_bootstrap_token=token, fernet_key=key)
    assert dev.app_env == "dev"


# --------------------------------------------------------------------------- 文档端点
async def _status(path: str) -> int:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()), base_url="http://testserver"
    ) as ac:
        return (await ac.get(path)).status_code


@pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json"])
async def test_docs_are_exposed_outside_prod(clean_env: pytest.MonkeyPatch, path: str) -> None:
    get_settings.cache_clear()
    assert await _status(path) == 200


@pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"])
async def test_prod_disables_docs_redoc_and_openapi(
    clean_env: pytest.MonkeyPatch, path: str
) -> None:
    clean_env.setenv("APP_ENV", "prod")
    clean_env.setenv("ADMIN_BOOTSTRAP_TOKEN", "a-strong-production-admin-token")
    clean_env.setenv("FERNET_KEY", Fernet.generate_key().decode())
    get_settings.cache_clear()
    assert await _status(path) == 404
    assert await _status("/healthz") == 200  # 运维探针不受影响


# --------------------------------------------------------------------------- docker-compose
def _compose_service_env(service: str) -> dict[str, Any]:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    env = compose["services"][service]["environment"]
    assert isinstance(env, dict)
    return env


@pytest.mark.parametrize("service", ["gateway", "workers"])
def test_compose_app_services_pass_app_env_and_secrets_without_fake_defaults(service: str) -> None:
    env = _compose_service_env(service)
    for required in ("APP_ENV", "ADMIN_BOOTSTRAP_TOKEN", "FERNET_KEY", "MYSQL_DSN", "REDIS_URL"):
        assert required in env, f"{service} missing {required}"
    assert env["APP_ENV"] == "${APP_ENV:-dev}"
    for value in env.values():
        assert "change-me" not in str(value)
    # 密钥无回退值：缺省为空（dev 下 /admin 一律 401、渠道接口 503；prod 下启动即失败），
    # 绝不使用非法 Base64 的伪密钥
    assert env["FERNET_KEY"] == "${FERNET_KEY:-}"
    assert env["ADMIN_BOOTSTRAP_TOKEN"] == "${ADMIN_BOOTSTRAP_TOKEN:-}"


def test_compose_gateway_passes_pool_and_ttl_settings() -> None:
    env = _compose_service_env("gateway")
    for name in ("MYSQL_POOL_SIZE", "REDIS_MAX_CONNECTIONS", "AUTH_L1_TTL_SECONDS"):
        assert name in env
