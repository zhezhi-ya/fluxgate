"""Settings 配置校验单元测试：覆盖 prod 安全强校验、dev/test 宽松模式与连接池参数。"""

import base64
from pathlib import Path

import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from fluxgate.config import Settings

pytestmark = pytest.mark.unit


def _clear_config_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "APP_ENV",
        "MYSQL_DSN",
        "MYSQL_POOL_SIZE",
        "MYSQL_MAX_OVERFLOW",
        "MYSQL_POOL_TIMEOUT",
        "MYSQL_POOL_RECYCLE",
        "MYSQL_ECHO",
        "REDIS_URL",
        "REDIS_MAX_CONNECTIONS",
        "REDIS_SOCKET_TIMEOUT",
        "REDIS_SOCKET_CONNECT_TIMEOUT",
        "ADMIN_BOOTSTRAP_TOKEN",
        "FERNET_KEY",
        "LOG_LEVEL",
    ):
        monkeypatch.delenv(key, raising=False)


def test_dev_and_test_allow_empty_admin_token_and_fernet_key(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """dev 与 test 环境下允许 ADMIN_BOOTSTRAP_TOKEN 与 FERNET_KEY 为空。"""
    _clear_config_env(monkeypatch, tmp_path)

    dev_settings = Settings()
    assert dev_settings.app_env == "dev"
    assert dev_settings.admin_bootstrap_token.get_secret_value() == ""
    assert dev_settings.fernet_key.get_secret_value() == ""
    assert dev_settings.mysql_pool_size == 10
    assert dev_settings.mysql_max_overflow == 20
    assert dev_settings.mysql_pool_timeout == 30
    assert dev_settings.mysql_pool_recycle == 1800
    assert dev_settings.redis_max_connections == 50

    monkeypatch.setenv("APP_ENV", "TEST")
    test_settings = Settings()
    assert test_settings.app_env == "test"


def test_prod_rejects_empty_admin_bootstrap_token(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """prod 环境下 ADMIN_BOOTSTRAP_TOKEN 为空或纯空白时构造失败。"""
    _clear_config_env(monkeypatch, tmp_path)
    valid_fernet = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "   ")
    monkeypatch.setenv("FERNET_KEY", valid_fernet)

    with pytest.raises(ValidationError, match="ADMIN_BOOTSTRAP_TOKEN"):
        Settings()


@pytest.mark.parametrize(
    "bad_fernet_key",
    [
        "",
        "   ",
        "not-a-valid-fernet-key",
        base64.urlsafe_b64encode(b"short-16-bytes!!").decode("ascii"),
        # 含 '+' 与 '/' 的标准 Base64（非 URL-safe Base64）应拒绝
        base64.b64encode(b"\xfb\xff" * 16).decode("ascii"),
    ],
)
def test_prod_rejects_empty_or_invalid_fernet_key(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    bad_fernet_key: str,
) -> None:
    """prod 环境下空或非法 Fernet Key 构造 Settings 即失败，且异常不泄漏密钥。"""
    _clear_config_env(monkeypatch, tmp_path)
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "strong-prod-admin-token")
    monkeypatch.setenv("FERNET_KEY", bad_fernet_key)

    with pytest.raises(ValidationError, match="FERNET_KEY") as exc_info:
        Settings()

    if bad_fernet_key.strip():
        assert bad_fernet_key not in str(exc_info.value)


def test_prod_accepts_valid_token_and_fernet_key_and_pool_overrides(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """prod 环境下提供非空管理端 Token 与合法 32 字节 URL-safe Fernet Key 可正常构造。"""
    _clear_config_env(monkeypatch, tmp_path)
    valid_fernet = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "prod-admin-secret-001")
    monkeypatch.setenv("FERNET_KEY", valid_fernet)
    monkeypatch.setenv("MYSQL_POOL_SIZE", "25")
    monkeypatch.setenv("MYSQL_MAX_OVERFLOW", "40")
    monkeypatch.setenv("REDIS_MAX_CONNECTIONS", "120")

    settings = Settings()
    assert settings.app_env == "prod"
    assert settings.mysql_pool_size == 25
    assert settings.mysql_max_overflow == 40
    assert settings.redis_max_connections == 120
