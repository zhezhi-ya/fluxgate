"""Settings 配置校验单元测试：覆盖 prod 安全强校验、dev/test 宽松模式与连接池参数。"""

import base64
from pathlib import Path

import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from fluxgate.config import (
    MAX_AUTH_L1_ENTRIES,
    MAX_RATE_LIMIT_DEFAULT_TOKENS,
    MAX_TOKENIZER_OFFLOAD_CHARS,
    MAX_TTL_SECONDS,
    Settings,
)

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
        "AUTH_L1_TTL_SECONDS",
        "AUTH_L1_MAX_ENTRIES",
        "AUTH_L2_TTL_SECONDS",
        "AUTH_L2_JITTER_SECONDS",
        "AUTH_NULL_TTL_SECONDS",
        "AUTH_FILL_LOCK_TTL_SECONDS",
        "AUTH_TOMBSTONE_TTL_SECONDS",
        "CONCURRENCY_LEASE_TTL_SECONDS",
        "CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS",
        "RATE_LIMIT_DEFAULT_MAX_TOKENS",
        "RATE_LIMIT_FAIL_OPEN",
        "TOKENIZER_OFFLOAD_THRESHOLD_CHARS",
        "QUOTA_RESERVATION_TTL_SECONDS",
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


def test_m3_settings_defaults_match_spec_6_9_2(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """M3 新增 Settings 默认值严格匹配 DEV_SPEC 6.9.2。"""
    _clear_config_env(monkeypatch, tmp_path)
    settings = Settings()

    assert settings.auth_l1_ttl_seconds == 5
    assert settings.auth_l1_max_entries == 10000
    assert settings.auth_l2_ttl_seconds == 1800
    assert settings.auth_l2_jitter_seconds == 300
    assert settings.auth_null_ttl_seconds == 60
    assert settings.auth_fill_lock_ttl_seconds == 5
    assert settings.auth_tombstone_ttl_seconds == 60
    assert settings.concurrency_lease_ttl_seconds == 120
    assert settings.concurrency_lease_renew_interval_seconds == 30
    assert settings.rate_limit_default_max_tokens == 1024
    assert settings.rate_limit_fail_open is True
    assert settings.tokenizer_offload_threshold_chars == 20000


@pytest.mark.parametrize(
    ("ttl", "renew"),
    [
        (120, 59),  # 59 < 60
        (120, 1),
        (3, 1),  # 1 < 1.5（验证按真实 1/2 判断而非整除截断）
    ],
)
def test_concurrency_lease_renew_strictly_below_half_ttl_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    ttl: int,
    renew: int,
) -> None:
    _clear_config_env(monkeypatch, tmp_path)
    settings = Settings(
        concurrency_lease_ttl_seconds=ttl,
        concurrency_lease_renew_interval_seconds=renew,
    )
    assert settings.concurrency_lease_ttl_seconds == ttl
    assert settings.concurrency_lease_renew_interval_seconds == renew


@pytest.mark.parametrize(
    ("ttl", "renew"),
    [
        (120, 60),  # 恰好等于 TTL/2 -> 必须拒绝
        (120, 61),  # 大于 TTL/2 -> 拒绝
        (120, 120),  # 等于 TTL -> 拒绝
        (2, 1),  # 1 == 2/2 -> 拒绝
        (1, 1),  # 1 > 0.5 -> 拒绝
    ],
)
def test_concurrency_lease_renew_at_or_above_half_ttl_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    ttl: int,
    renew: int,
) -> None:
    _clear_config_env(monkeypatch, tmp_path)
    with pytest.raises(ValidationError, match="CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS"):
        Settings(
            concurrency_lease_ttl_seconds=ttl,
            concurrency_lease_renew_interval_seconds=renew,
        )


def test_m3_jitter_zero_and_fail_open_false_are_accepted(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_config_env(monkeypatch, tmp_path)
    monkeypatch.setenv("AUTH_L2_JITTER_SECONDS", "0")
    monkeypatch.setenv("RATE_LIMIT_FAIL_OPEN", "false")
    monkeypatch.setenv("RATE_LIMIT_DEFAULT_MAX_TOKENS", str(MAX_RATE_LIMIT_DEFAULT_TOKENS))

    settings = Settings()
    assert settings.auth_l2_jitter_seconds == 0
    assert settings.rate_limit_fail_open is False
    assert settings.rate_limit_default_max_tokens == MAX_RATE_LIMIT_DEFAULT_TOKENS


@pytest.mark.parametrize(
    ("field_kwargs"),
    [
        {"auth_l1_ttl_seconds": 0},
        {"auth_l1_ttl_seconds": -1},
        {"auth_l1_ttl_seconds": MAX_TTL_SECONDS + 1},
        {"auth_l1_ttl_seconds": True},
        {"auth_l1_max_entries": 0},
        {"auth_l1_max_entries": -10},
        {"auth_l1_max_entries": MAX_AUTH_L1_ENTRIES + 1},
        {"auth_l1_max_entries": False},
        {"auth_l2_ttl_seconds": 0},
        {"auth_l2_jitter_seconds": -1},
        {"auth_l2_jitter_seconds": MAX_TTL_SECONDS + 1},
        {"auth_l2_jitter_seconds": True},
        {"auth_null_ttl_seconds": 0},
        {"auth_fill_lock_ttl_seconds": 0},
        {"auth_fill_lock_ttl_seconds": -5},
        {"auth_tombstone_ttl_seconds": 0},
        {"concurrency_lease_ttl_seconds": 0},
        {"concurrency_lease_renew_interval_seconds": 0},
        {"concurrency_lease_renew_interval_seconds": -1},
        {"rate_limit_default_max_tokens": 0},
        {"rate_limit_default_max_tokens": -100},
        {"rate_limit_default_max_tokens": MAX_RATE_LIMIT_DEFAULT_TOKENS + 1},
        {"rate_limit_default_max_tokens": True},
        {"tokenizer_offload_threshold_chars": 0},
        {"tokenizer_offload_threshold_chars": -1},
        {"tokenizer_offload_threshold_chars": MAX_TOKENIZER_OFFLOAD_CHARS + 1},
    ],
)
def test_m3_settings_reject_out_of_range_or_bool_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    field_kwargs: dict[str, object],
) -> None:
    _clear_config_env(monkeypatch, tmp_path)
    with pytest.raises(ValidationError):
        Settings(**field_kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("env_name", "secret_like_bad_value"),
    [
        ("AUTH_L1_TTL_SECONDS", "fg-accidental-secret-key-alpha-999"),
        ("AUTH_L2_JITTER_SECONDS", "sk-live-sensitive-jitter-token-888"),
        ("RATE_LIMIT_DEFAULT_MAX_TOKENS", "Bearer-super-secret-max-tok-777"),
        ("RATE_LIMIT_FAIL_OPEN", "change-me-not-a-bool-secret-666"),
        ("CONCURRENCY_LEASE_RENEW_INTERVAL_SECONDS", "secret-lease-token-555"),
        ("TOKENIZER_OFFLOAD_THRESHOLD_CHARS", "fernet-like-secret-444"),
    ],
)
def test_m3_invalid_env_values_do_not_echo_sensitive_inputs_in_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_name: str,
    secret_like_bad_value: str,
) -> None:
    """误将密钥/敏感串填入配置项导致校验失败时，异常消息与序列化结果均不得回显原始输入值。"""
    _clear_config_env(monkeypatch, tmp_path)
    admin_secret = "admin-super-secret-do-not-leak"
    fernet_secret = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", admin_secret)
    monkeypatch.setenv("FERNET_KEY", fernet_secret)
    monkeypatch.setenv(env_name, secret_like_bad_value)

    with pytest.raises(ValidationError) as exc_info:
        Settings()

    error_messages = "\n".join(err["msg"] for err in exc_info.value.errors())
    rendered = f"{exc_info.value}\n{exc_info.value!r}\n{error_messages}"
    assert secret_like_bad_value not in rendered
    assert admin_secret not in rendered
    assert fernet_secret not in rendered
