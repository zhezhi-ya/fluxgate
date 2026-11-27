"""M0 工程脚手架冒烟单元测试：验证 /healthz、Settings 加载与 JSON 日志格式化。"""

import json
import logging
from pathlib import Path

import httpx
import pytest

from fluxgate.config import Settings
from fluxgate.logging import JsonLogFormatter, request_id_ctx_var

pytestmark = pytest.mark.unit


async def test_healthz_returns_ok(client: httpx.AsyncClient) -> None:
    """GET /healthz 应返回 200 与 {"status": "ok"}。"""
    response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """未提供环境变量与 .env 时，Settings 应使用本地开发默认值。"""
    monkeypatch.chdir(tmp_path)
    for key in (
        "MYSQL_DSN",
        "REDIS_URL",
        "ADMIN_BOOTSTRAP_TOKEN",
        "FERNET_KEY",
        "LOG_LEVEL",
        "AUTH_L1_TTL_SECONDS",
        "AUTH_L2_TTL_SECONDS",
        "AUTH_NULL_TTL_SECONDS",
        "CONCURRENCY_LEASE_TTL_SECONDS",
        "QUOTA_RESERVATION_TTL_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)

    settings = Settings()
    assert "23306/fluxgate" in settings.mysql_dsn
    assert settings.redis_url == "redis://127.0.0.1:26379/0"
    assert settings.log_level == "INFO"
    assert settings.auth_l1_ttl_seconds == 5
    assert settings.auth_l2_ttl_seconds == 1800
    assert settings.auth_null_ttl_seconds == 60
    assert settings.concurrency_lease_ttl_seconds == 120
    assert settings.quota_reservation_ttl_seconds == 600


def test_settings_from_env_and_dotenv(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Settings 应支持从 .env 加载并由进程环境变量覆盖，且 SecretStr 不泄露明文。"""
    dotenv_file = tmp_path / ".env"
    dotenv_file.write_text(
        "\n".join(
            [
                "MYSQL_DSN=mysql+asyncmy://u:p@127.0.0.1:33306/fg?charset=utf8mb4",
                "REDIS_URL=redis://127.0.0.1:36379/1",
                "ADMIN_BOOTSTRAP_TOKEN=dotenv-admin-secret",
                "FERNET_KEY=dotenv-fernet-secret",
                "LOG_LEVEL=debug",
                "AUTH_L1_TTL_SECONDS=10",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    # 隔离外部环境（例如集成测试用的 MYSQL_DSN/REDIS_URL）：本用例只验证 .env 与显式 env 的优先级
    for key in ("MYSQL_DSN", "REDIS_URL", "FERNET_KEY", "LOG_LEVEL", "AUTH_L1_TTL_SECONDS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", "env-override-admin-secret")

    settings = Settings()
    assert settings.mysql_dsn == "mysql+asyncmy://u:p@127.0.0.1:33306/fg?charset=utf8mb4"
    assert settings.redis_url == "redis://127.0.0.1:36379/1"
    assert settings.admin_bootstrap_token.get_secret_value() == "env-override-admin-secret"
    assert settings.fernet_key.get_secret_value() == "dotenv-fernet-secret"
    assert "env-override-admin-secret" not in repr(settings)
    assert "dotenv-fernet-secret" not in repr(settings)
    assert settings.log_level == "DEBUG"
    assert settings.auth_l1_ttl_seconds == 10


def test_json_log_formatter_injects_request_id() -> None:
    """结构化日志应输出合法 JSON 并携带上下文中的 request_id。"""
    formatter = JsonLogFormatter()
    token = request_id_ctx_var.set("req-test-001")
    try:
        record = logging.LogRecord(
            name="fluxgate.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="hello %s",
            args=("fluxgate",),
            exc_info=None,
        )
        rendered = json.loads(formatter.format(record))
    finally:
        request_id_ctx_var.reset(token)

    assert rendered["level"] == "INFO"
    assert rendered["logger"] == "fluxgate.test"
    assert rendered["message"] == "hello fluxgate"
    assert rendered["request_id"] == "req-test-001"
    assert "timestamp" in rendered
