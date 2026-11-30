"""M5 Settings 配置校验单元测试（对应 DEV_SPEC 第 6.11.5 章）。

覆盖：
1. 10 个 M5 配置项默认值、类型与中文 description 完整性；
2. ``router_max_retries=0``（禁用故障转移重试）及全部字段上下界合法值；
3. 上下界越界与非有限浮点数（NaN / Inf）触发 ``ValidationError``；
4. 9 个整型字段与浮点字段（含 ``router_failover_timeout_seconds``）拒绝布尔值输入；
5. 环境变量覆盖解析与敏感错填值脱敏（不回显原始输入）；
6. ``tests/itest_support.py`` 的 ``REDIS_TEST_PREFIXES`` 覆盖 ``cb:`` 与 ``metrics:``。
"""

from pathlib import Path

import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from fluxgate.config import (
    MAX_CB_FAILURE_THRESHOLD,
    MAX_LOG_WRITER_BATCH_SIZE,
    MAX_LOG_WRITER_CLAIM_IDLE_MS,
    MAX_LOG_WRITER_DELIVERIES,
    MAX_LOG_WRITER_FLUSH_INTERVAL_MS,
    MAX_ROUTER_FAILOVER_TIMEOUT_SECONDS,
    MAX_ROUTER_RETRIES,
    MAX_TTL_SECONDS,
    MIN_LOG_WRITER_CLAIM_IDLE_MS,
    MIN_LOG_WRITER_FLUSH_INTERVAL_MS,
    Settings,
)
from itest_support import REDIS_TEST_PREFIXES

pytestmark = pytest.mark.unit

M5_ENV_KEYS: tuple[str, ...] = (
    "CB_WINDOW_SECONDS",
    "CB_FAILURE_THRESHOLD",
    "CB_OPEN_COOLDOWN_SECONDS",
    "ROUTER_MAX_RETRIES",
    "ROUTER_FAILOVER_TIMEOUT_SECONDS",
    "LOG_WRITER_BATCH_SIZE",
    "LOG_WRITER_FLUSH_INTERVAL_MS",
    "LOG_WRITER_CLAIM_IDLE_MS",
    "LOG_WRITER_AUTOCLAIM_INTERVAL_SECONDS",
    "LOG_WRITER_MAX_DELIVERIES",
)


def _clear_m5_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "APP_ENV",
        "MYSQL_DSN",
        "REDIS_URL",
        "ADMIN_BOOTSTRAP_TOKEN",
        "FERNET_KEY",
        *M5_ENV_KEYS,
    ):
        monkeypatch.delenv(key, raising=False)


def test_m5_settings_defaults_and_descriptions_match_spec_6_11_5(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """M5 新增 10 个 Settings 默认值与字段说明严格对齐 DEV_SPEC 6.11.5。"""
    _clear_m5_env(monkeypatch, tmp_path)
    settings = Settings()

    assert settings.cb_window_seconds == 60
    assert settings.cb_failure_threshold == 5
    assert settings.cb_open_cooldown_seconds == 30
    assert settings.router_max_retries == 2
    assert settings.router_failover_timeout_seconds == 30.0
    assert isinstance(settings.router_failover_timeout_seconds, float)
    assert settings.log_writer_batch_size == 200
    assert settings.log_writer_flush_interval_ms == 1000
    assert settings.log_writer_claim_idle_ms == 60000
    assert settings.log_writer_autoclaim_interval_seconds == 30
    assert settings.log_writer_max_deliveries == 3

    for env_key in M5_ENV_KEYS:
        field_name = env_key.lower()
        description = Settings.model_fields[field_name].description
        assert description is not None and description.strip()


def test_router_max_retries_zero_is_accepted_via_kwarg_and_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """router_max_retries=0 表示禁用首包前跨渠道故障转移重试，必须合法通过。"""
    _clear_m5_env(monkeypatch, tmp_path)
    direct = Settings(router_max_retries=0)
    assert direct.router_max_retries == 0

    monkeypatch.setenv("ROUTER_MAX_RETRIES", "0")
    from_env = Settings()
    assert from_env.router_max_retries == 0


def test_m5_settings_accept_lower_and_upper_boundaries(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """全部 10 个 M5 配置项的精确上下界均可正常构造。"""
    _clear_m5_env(monkeypatch, tmp_path)

    low = Settings(
        cb_window_seconds=1,
        cb_failure_threshold=1,
        cb_open_cooldown_seconds=1,
        router_max_retries=0,
        router_failover_timeout_seconds=0.001,
        log_writer_batch_size=1,
        log_writer_flush_interval_ms=MIN_LOG_WRITER_FLUSH_INTERVAL_MS,
        log_writer_claim_idle_ms=MIN_LOG_WRITER_CLAIM_IDLE_MS,
        log_writer_autoclaim_interval_seconds=1,
        log_writer_max_deliveries=1,
    )
    assert low.cb_window_seconds == 1
    assert low.cb_failure_threshold == 1
    assert low.cb_open_cooldown_seconds == 1
    assert low.router_max_retries == 0
    assert low.router_failover_timeout_seconds == 0.001
    assert low.log_writer_batch_size == 1
    assert low.log_writer_flush_interval_ms == 50
    assert low.log_writer_claim_idle_ms == 100
    assert low.log_writer_autoclaim_interval_seconds == 1
    assert low.log_writer_max_deliveries == 1

    high = Settings(
        cb_window_seconds=MAX_TTL_SECONDS,
        cb_failure_threshold=MAX_CB_FAILURE_THRESHOLD,
        cb_open_cooldown_seconds=MAX_TTL_SECONDS,
        router_max_retries=MAX_ROUTER_RETRIES,
        router_failover_timeout_seconds=MAX_ROUTER_FAILOVER_TIMEOUT_SECONDS,
        log_writer_batch_size=MAX_LOG_WRITER_BATCH_SIZE,
        log_writer_flush_interval_ms=MAX_LOG_WRITER_FLUSH_INTERVAL_MS,
        log_writer_claim_idle_ms=MAX_LOG_WRITER_CLAIM_IDLE_MS,
        log_writer_autoclaim_interval_seconds=MAX_TTL_SECONDS,
        log_writer_max_deliveries=MAX_LOG_WRITER_DELIVERIES,
    )
    assert high.cb_window_seconds == MAX_TTL_SECONDS
    assert high.cb_failure_threshold == 10_000
    assert high.cb_open_cooldown_seconds == MAX_TTL_SECONDS
    assert high.router_max_retries == 10
    assert high.router_failover_timeout_seconds == 3600.0
    assert high.log_writer_batch_size == 2000
    assert high.log_writer_flush_interval_ms == 60_000
    assert high.log_writer_claim_idle_ms == 3_600_000
    assert high.log_writer_autoclaim_interval_seconds == MAX_TTL_SECONDS
    assert high.log_writer_max_deliveries == 100


@pytest.mark.parametrize(
    "invalid_kwargs",
    [
        {"cb_window_seconds": 0},
        {"cb_window_seconds": -1},
        {"cb_window_seconds": MAX_TTL_SECONDS + 1},
        {"cb_failure_threshold": 0},
        {"cb_failure_threshold": -1},
        {"cb_failure_threshold": MAX_CB_FAILURE_THRESHOLD + 1},
        {"cb_open_cooldown_seconds": 0},
        {"cb_open_cooldown_seconds": -1},
        {"cb_open_cooldown_seconds": MAX_TTL_SECONDS + 1},
        {"router_max_retries": -1},
        {"router_max_retries": MAX_ROUTER_RETRIES + 1},
        {"router_failover_timeout_seconds": 0},
        {"router_failover_timeout_seconds": 0.0},
        {"router_failover_timeout_seconds": -0.5},
        {"router_failover_timeout_seconds": MAX_ROUTER_FAILOVER_TIMEOUT_SECONDS + 0.001},
        {"router_failover_timeout_seconds": float("nan")},
        {"router_failover_timeout_seconds": float("inf")},
        {"log_writer_batch_size": 0},
        {"log_writer_batch_size": -1},
        {"log_writer_batch_size": MAX_LOG_WRITER_BATCH_SIZE + 1},
        {"log_writer_flush_interval_ms": MIN_LOG_WRITER_FLUSH_INTERVAL_MS - 1},
        {"log_writer_flush_interval_ms": 0},
        {"log_writer_flush_interval_ms": MAX_LOG_WRITER_FLUSH_INTERVAL_MS + 1},
        {"log_writer_claim_idle_ms": MIN_LOG_WRITER_CLAIM_IDLE_MS - 1},
        {"log_writer_claim_idle_ms": 0},
        {"log_writer_claim_idle_ms": MAX_LOG_WRITER_CLAIM_IDLE_MS + 1},
        {"log_writer_autoclaim_interval_seconds": 0},
        {"log_writer_autoclaim_interval_seconds": -1},
        {"log_writer_autoclaim_interval_seconds": MAX_TTL_SECONDS + 1},
        {"log_writer_max_deliveries": 0},
        {"log_writer_max_deliveries": -1},
        {"log_writer_max_deliveries": MAX_LOG_WRITER_DELIVERIES + 1},
    ],
)
def test_m5_settings_reject_out_of_range_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    invalid_kwargs: dict[str, object],
) -> None:
    _clear_m5_env(monkeypatch, tmp_path)
    with pytest.raises(ValidationError):
        Settings(**invalid_kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "field_name",
    [
        "cb_window_seconds",
        "cb_failure_threshold",
        "cb_open_cooldown_seconds",
        "router_max_retries",
        "router_failover_timeout_seconds",
        "log_writer_batch_size",
        "log_writer_flush_interval_ms",
        "log_writer_claim_idle_ms",
        "log_writer_autoclaim_interval_seconds",
        "log_writer_max_deliveries",
        "redis_socket_timeout",
        "redis_socket_connect_timeout",
        "upstream_keepalive_expiry_seconds",
        "upstream_pool_timeout_seconds",
        "upstream_stream_read_timeout_seconds",
        "upstream_client_write_timeout_seconds",
    ],
)
@pytest.mark.parametrize("bool_value", [True, False])
def test_m5_int_and_float_fields_reject_boolean_inputs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    field_name: str,
    bool_value: bool,
) -> None:
    """布尔值 True / False 严禁被静默提升为 1 / 0 或 1.0 / 0.0。"""
    _clear_m5_env(monkeypatch, tmp_path)
    with pytest.raises(ValidationError):
        Settings(**{field_name: bool_value})  # type: ignore[arg-type]


@pytest.mark.parametrize("env_name", ["CB_WINDOW_SECONDS", "ROUTER_FAILOVER_TIMEOUT_SECONDS"])
@pytest.mark.parametrize("raw_bool", ["true", "false", "True", "False"])
def test_m5_env_boolean_strings_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_name: str,
    raw_bool: str,
) -> None:
    _clear_m5_env(monkeypatch, tmp_path)
    monkeypatch.setenv(env_name, raw_bool)
    with pytest.raises(ValidationError):
        Settings()


def test_m5_settings_env_override_parsing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """全部 10 个 M5 配置项均支持通过环境变量覆盖并正确解析为对应类型。"""
    _clear_m5_env(monkeypatch, tmp_path)
    monkeypatch.setenv("CB_WINDOW_SECONDS", "120")
    monkeypatch.setenv("CB_FAILURE_THRESHOLD", "8")
    monkeypatch.setenv("CB_OPEN_COOLDOWN_SECONDS", "45")
    monkeypatch.setenv("ROUTER_MAX_RETRIES", "4")
    monkeypatch.setenv("ROUTER_FAILOVER_TIMEOUT_SECONDS", "12.5")
    monkeypatch.setenv("LOG_WRITER_BATCH_SIZE", "500")
    monkeypatch.setenv("LOG_WRITER_FLUSH_INTERVAL_MS", "250")
    monkeypatch.setenv("LOG_WRITER_CLAIM_IDLE_MS", "90000")
    monkeypatch.setenv("LOG_WRITER_AUTOCLAIM_INTERVAL_SECONDS", "15")
    monkeypatch.setenv("LOG_WRITER_MAX_DELIVERIES", "6")

    settings = Settings()
    assert settings.cb_window_seconds == 120
    assert settings.cb_failure_threshold == 8
    assert settings.cb_open_cooldown_seconds == 45
    assert settings.router_max_retries == 4
    assert settings.router_failover_timeout_seconds == 12.5
    assert settings.log_writer_batch_size == 500
    assert settings.log_writer_flush_interval_ms == 250
    assert settings.log_writer_claim_idle_ms == 90000
    assert settings.log_writer_autoclaim_interval_seconds == 15
    assert settings.log_writer_max_deliveries == 6


@pytest.mark.parametrize("env_name", M5_ENV_KEYS)
def test_m5_invalid_env_never_leaks_sensitive_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_name: str,
) -> None:
    """误将敏感密钥填入 M5 数值环境变量时，ValidationError 不回显原始输入。"""
    _clear_m5_env(monkeypatch, tmp_path)
    admin_secret = "admin-m5-secret-do-not-echo"
    fernet_secret = Fernet.generate_key().decode("ascii")
    accidental_secret = f"fg-accidental-secret-{env_name.lower()}-999"
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", admin_secret)
    monkeypatch.setenv("FERNET_KEY", fernet_secret)
    monkeypatch.setenv(env_name, accidental_secret)

    with pytest.raises(ValidationError) as exc_info:
        Settings()

    error_messages = "\n".join(err["msg"] for err in exc_info.value.errors())
    rendered = f"{exc_info.value}\n{exc_info.value!r}\n{error_messages}"
    assert accidental_secret not in rendered
    assert admin_secret not in rendered
    assert fernet_secret not in rendered


def test_itest_support_redis_prefixes_include_cb_and_metrics() -> None:
    assert "cb:" in REDIS_TEST_PREFIXES
    assert "metrics:" in REDIS_TEST_PREFIXES
