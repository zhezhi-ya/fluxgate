"""【一般-5】CI 工作流结构断言：mypy 覆盖 tests，且有真实 MySQL/Redis 的 integration 作业。"""

from pathlib import Path
from typing import Any

import pytest
import yaml

pytestmark = pytest.mark.unit

WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"


@pytest.fixture(scope="module")
def workflow() -> dict[str, Any]:
    loaded = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def _run_commands(job: dict[str, Any]) -> list[str]:
    return [str(step["run"]).strip() for step in job["steps"] if "run" in step]


def test_lint_job_type_checks_src_tests_and_mock_upstream(workflow: dict[str, Any]) -> None:
    commands = _run_commands(workflow["jobs"]["lint-and-unit"])
    assert "mypy src tests mock_upstream" in commands
    assert "mypy src tests" not in commands  # 位置参数会覆盖 pyproject 的 files，漏检 mock_upstream
    assert 'pytest -m "not integration and not e2e"' in commands


def test_integration_job_uses_mysql_and_redis_services_and_migrates_before_pytest(
    workflow: dict[str, Any],
) -> None:
    job = workflow["jobs"]["integration"]
    services = job["services"]
    assert services["mysql"]["image"] == "mysql:8.0"
    assert services["redis"]["image"] == "redis:7"
    assert "--health-cmd" in services["mysql"]["options"]
    assert "--health-cmd" in services["redis"]["options"]
    assert job["env"]["MYSQL_DSN"].startswith("mysql+asyncmy://")
    assert "charset=utf8mb4" in job["env"]["MYSQL_DSN"]
    assert job["env"]["REDIS_URL"].startswith("redis://")

    commands = _run_commands(job)
    upgrade = commands.index("alembic upgrade head")
    pytest_run = commands.index('pytest -m "integration or e2e"')
    assert upgrade < pytest_run
    assert any("appendonly" in command for command in commands[:upgrade])  # AOF 开启


def test_every_pytest_marker_is_executed_by_some_ci_job(workflow: dict[str, Any]) -> None:
    """严重-4：unit / integration / e2e 三类标记都必须被某个 CI 作业实际执行。"""
    pytest_commands = [
        command
        for job in workflow["jobs"].values()
        for command in _run_commands(job)
        if command.startswith("pytest")
    ]
    joined = " ".join(pytest_commands)
    assert "integration" in joined and "e2e" in joined
    integration_job = _run_commands(workflow["jobs"]["integration"])
    assert 'pytest -m "integration or e2e"' in integration_job
    assert "pytest -m integration" not in integration_job
