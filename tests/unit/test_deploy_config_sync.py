"""一般-6：数据面配置在 Settings、.env.example、compose gateway 环境、README 之间保持同步。"""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from fluxgate.config import Settings

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
DATA_PLANE_FIELDS = sorted(
    name
    for name in Settings.model_fields
    if name.startswith("upstream_") or name in {"max_request_body_bytes", "max_chat_body_bytes"}
)
M3_GOVERNANCE_FIELDS = sorted(
    name
    for name in Settings.model_fields
    if name.startswith(("auth_", "concurrency_lease_", "rate_limit_", "tokenizer_"))
)
EXPECTED_M3_FIELDS = {
    "auth_l1_ttl_seconds",
    "auth_l1_max_entries",
    "auth_l2_ttl_seconds",
    "auth_l2_jitter_seconds",
    "auth_null_ttl_seconds",
    "auth_fill_lock_ttl_seconds",
    "auth_tombstone_ttl_seconds",
    "concurrency_lease_ttl_seconds",
    "concurrency_lease_renew_interval_seconds",
    "rate_limit_default_max_tokens",
    "rate_limit_fail_open",
    "tokenizer_offload_threshold_chars",
}
M4_BILLING_WORKER_FIELDS = sorted(
    name for name in Settings.model_fields if name.startswith(("billing_", "reconciler_"))
)
EXPECTED_M4_BILLING_WORKER_FIELDS = {
    "billing_stream_batch_size",
    "billing_block_ms",
    "billing_claim_idle_ms",
    "billing_autoclaim_interval_seconds",
    "billing_max_deliveries",
    "reconciler_interval_seconds",
}
M5_ROUTER_AND_LOG_WRITER_FIELDS = sorted(
    name for name in Settings.model_fields if name.startswith(("cb_", "router_", "log_writer_"))
)
EXPECTED_M5_ROUTER_AND_LOG_WRITER_FIELDS = {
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
}
COMPOSE_DEFAULT = re.compile(r"^\$\{(?P<name>[A-Z0-9_]+):-(?P<default>[^}]*)\}$")


def _assert_raw_matches_default(raw_value: str, default: object) -> None:
    if isinstance(default, bool):
        normalized = raw_value.strip().lower()
        assert normalized in {"true", "false"}, f"Expected boolean literal, got {raw_value!r}"
        assert (normalized == "true") is default
    elif isinstance(default, int):
        assert int(raw_value) == default
    else:
        assert isinstance(default, float)
        assert float(raw_value) == default


def _env_example() -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key, _, value = stripped.partition("=")
            values[key.strip()] = value.strip()
    return values


def _gateway_environment() -> dict[str, Any]:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    environment = compose["services"]["gateway"]["environment"]
    assert isinstance(environment, dict)
    return environment


def _workers_service() -> dict[str, Any]:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    service = compose["services"]["workers"]
    assert isinstance(service, dict)
    return service


def _workers_environment() -> dict[str, Any]:
    environment = _workers_service()["environment"]
    assert isinstance(environment, dict)
    return environment


def test_the_data_plane_field_list_is_not_empty() -> None:
    assert "upstream_client_write_timeout_seconds" in DATA_PLANE_FIELDS
    assert "max_chat_body_bytes" in DATA_PLANE_FIELDS
    assert len(DATA_PLANE_FIELDS) >= 9


@pytest.mark.parametrize("field", DATA_PLANE_FIELDS)
def test_env_example_has_every_data_plane_setting_with_the_code_default(field: str) -> None:
    env_name = field.upper()
    values = _env_example()
    assert env_name in values, f"{env_name} missing from .env.example"
    default = Settings.model_fields[field].default
    assert float(values[env_name]) == float(default)


@pytest.mark.parametrize("field", DATA_PLANE_FIELDS)
def test_compose_gateway_passes_every_data_plane_setting_with_the_code_default(
    field: str,
) -> None:
    env_name = field.upper()
    environment = _gateway_environment()
    assert env_name in environment, f"{env_name} missing from docker-compose gateway.environment"
    match = COMPOSE_DEFAULT.match(str(environment[env_name]))
    assert match is not None and match["name"] == env_name
    assert float(match["default"]) == float(Settings.model_fields[field].default)


@pytest.mark.parametrize("field", DATA_PLANE_FIELDS)
def test_readme_documents_every_data_plane_setting(field: str) -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert f"`{field.upper()}`" in readme


def test_m3_governance_field_list_matches_spec_6_9_2() -> None:
    assert set(M3_GOVERNANCE_FIELDS) == EXPECTED_M3_FIELDS


@pytest.mark.parametrize("field", M3_GOVERNANCE_FIELDS)
def test_env_example_has_every_m3_setting_with_the_code_default(field: str) -> None:
    env_name = field.upper()
    values = _env_example()
    assert env_name in values, f"{env_name} missing from .env.example"
    _assert_raw_matches_default(values[env_name], Settings.model_fields[field].default)


@pytest.mark.parametrize("field", M3_GOVERNANCE_FIELDS)
def test_compose_gateway_passes_every_m3_setting_with_the_code_default(field: str) -> None:
    env_name = field.upper()
    environment = _gateway_environment()
    assert env_name in environment, f"{env_name} missing from docker-compose gateway.environment"
    match = COMPOSE_DEFAULT.match(str(environment[env_name]))
    assert match is not None and match["name"] == env_name
    _assert_raw_matches_default(match["default"], Settings.model_fields[field].default)


@pytest.mark.parametrize("field", M3_GOVERNANCE_FIELDS)
def test_readme_documents_every_m3_setting(field: str) -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert f"`{field.upper()}`" in readme


def test_m4_billing_worker_field_list_matches_spec_6_10_4() -> None:
    assert set(M4_BILLING_WORKER_FIELDS) == EXPECTED_M4_BILLING_WORKER_FIELDS


def test_compose_workers_service_command_and_healthcheck_are_configured() -> None:
    service = _workers_service()
    assert service["command"] == ["python", "-m", "fluxgate.workers"]
    assert "healthcheck" in service


@pytest.mark.parametrize("field", [*M4_BILLING_WORKER_FIELDS, "quota_reservation_ttl_seconds"])
def test_env_example_has_every_m4_setting_with_the_code_default(field: str) -> None:
    env_name = field.upper()
    values = _env_example()
    assert env_name in values, f"{env_name} missing from .env.example"
    _assert_raw_matches_default(values[env_name], Settings.model_fields[field].default)


@pytest.mark.parametrize("service_name", ["gateway", "workers"])
@pytest.mark.parametrize("field", [*M4_BILLING_WORKER_FIELDS, "quota_reservation_ttl_seconds"])
def test_compose_app_services_pass_every_m4_setting_with_the_code_default(
    service_name: str,
    field: str,
) -> None:
    env_name = field.upper()
    environment = _gateway_environment() if service_name == "gateway" else _workers_environment()
    assert env_name in environment, f"{env_name} missing from docker-compose {service_name}"
    match = COMPOSE_DEFAULT.match(str(environment[env_name]))
    assert match is not None and match["name"] == env_name
    _assert_raw_matches_default(match["default"], Settings.model_fields[field].default)


@pytest.mark.parametrize("field", [*M4_BILLING_WORKER_FIELDS, "quota_reservation_ttl_seconds"])
def test_readme_documents_every_m4_setting(field: str) -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert f"`{field.upper()}`" in readme


def test_readme_documents_m4_dataplane_billing_errors_and_ledger_endpoints() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "预冻结流式计费、分布式熔断与首包前故障转移分别在 M4 / M5 提供" not in readme
    for expected_token in (
        "`insufficient_quota`",
        "`pricing_not_configured`",
        "`PricingCache`",
        "`calc_token_cost_micros`",
        "`quota:recharge_watermark:{tid}`",
        "`GET /admin/tenants/{tenant_id}/ledgers`",
        "`GET /admin/ledgers`",
    ):
        assert expected_token in readme, f"Missing {expected_token} in README.md"


def test_m5_router_and_log_writer_field_list_matches_spec_6_11_5() -> None:
    assert len(M5_ROUTER_AND_LOG_WRITER_FIELDS) == 10
    assert set(M5_ROUTER_AND_LOG_WRITER_FIELDS) == EXPECTED_M5_ROUTER_AND_LOG_WRITER_FIELDS


@pytest.mark.parametrize("field", M5_ROUTER_AND_LOG_WRITER_FIELDS)
def test_env_example_has_every_m5_setting_with_the_code_default(field: str) -> None:
    env_name = field.upper()
    values = _env_example()
    assert env_name in values, f"{env_name} missing from .env.example"
    _assert_raw_matches_default(values[env_name], Settings.model_fields[field].default)


@pytest.mark.parametrize("service_name", ["gateway", "workers"])
@pytest.mark.parametrize("field", M5_ROUTER_AND_LOG_WRITER_FIELDS)
def test_compose_app_services_pass_every_m5_setting_with_the_code_default(
    service_name: str,
    field: str,
) -> None:
    env_name = field.upper()
    environment = _gateway_environment() if service_name == "gateway" else _workers_environment()
    assert env_name in environment, f"{env_name} missing from docker-compose {service_name}"
    match = COMPOSE_DEFAULT.match(str(environment[env_name]))
    assert match is not None and match["name"] == env_name
    _assert_raw_matches_default(match["default"], Settings.model_fields[field].default)


@pytest.mark.parametrize("field", M5_ROUTER_AND_LOG_WRITER_FIELDS)
def test_readme_documents_every_m5_setting(field: str) -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert f"`{field.upper()}`" in readme


def test_readme_documents_m5_redis_test_prefixes() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "`cb:`" in readme
    assert "`metrics:`" in readme
