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
COMPOSE_DEFAULT = re.compile(r"^\$\{(?P<name>[A-Z0-9_]+):-(?P<default>[^}]*)\}$")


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
