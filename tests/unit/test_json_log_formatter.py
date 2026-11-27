"""【严重-3】JsonLogFormatter：extra 输出为顶层 JSON 键、保留键不可覆盖、不可序列化值降级。"""

import json
import logging

import pytest

from fluxgate.logging import JsonLogFormatter, request_id_ctx_var

pytestmark = pytest.mark.unit

BUILTIN_LOGRECORD_KEYS = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "taskName",
}


def _record(msg: str = "hello", **extra: object) -> logging.LogRecord:
    record = logging.LogRecord("fluxgate.test", logging.INFO, __file__, 1, msg, None, None)
    for key, value in extra.items():
        record.__dict__[key] = value
    return record


def _render(record: logging.LogRecord) -> dict[str, object]:
    rendered = json.loads(JsonLogFormatter().format(record))
    assert isinstance(rendered, dict)
    return rendered


def test_extra_fields_become_top_level_json_keys() -> None:
    rendered = _render(_record(event="admin_audit", method="POST", status_code=201, tenant_id="7"))
    assert rendered["event"] == "admin_audit"
    assert rendered["method"] == "POST"
    assert rendered["status_code"] == 201
    assert rendered["tenant_id"] == "7"
    assert {"timestamp", "level", "logger", "message", "request_id"} <= set(rendered)


def test_builtin_logrecord_attributes_are_not_leaked() -> None:
    rendered = _render(_record(event="x"))
    assert not (BUILTIN_LOGRECORD_KEYS & set(rendered))


def test_reserved_keys_cannot_be_overridden_by_extra() -> None:
    rendered = _render(
        _record("real message", timestamp="forged", level="CRITICAL", logger="evil", message="x")
    )
    assert rendered["message"] == "real message"
    assert rendered["level"] == "INFO"
    assert rendered["logger"] == "fluxgate.test"
    assert rendered["timestamp"] != "forged"


def test_non_serializable_extra_values_are_stringified() -> None:
    sentinel = object()
    rendered = _render(_record(blob=sentinel, items={1, 2}, nested={"k": sentinel}))
    assert rendered["blob"] == repr(sentinel)
    assert isinstance(rendered["items"], str)
    assert isinstance(rendered["nested"], dict) and rendered["nested"]["k"] == repr(sentinel)


def test_context_request_id_is_used_unless_extra_supplies_one() -> None:
    token = request_id_ctx_var.set("ctx-id")
    try:
        assert _render(_record())["request_id"] == "ctx-id"
        assert _render(_record(request_id="explicit"))["request_id"] == "explicit"
    finally:
        request_id_ctx_var.reset(token)


def test_output_is_single_line_json_even_with_control_characters() -> None:
    line = JsonLogFormatter().format(_record("a\nb", path="x\ny\r"))
    assert "\n" not in line and "\r" not in line
    assert json.loads(line)["path"] == "x\ny\r"
