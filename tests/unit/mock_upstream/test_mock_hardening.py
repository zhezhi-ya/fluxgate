"""建议-3：Mock 故障概率之和校验、预期内 midstream_abort 堆栈日志抑制。"""

import asyncio
import logging
import sys
from collections.abc import AsyncIterator

import httpx
import pytest
from pydantic import ValidationError

from dataplane_support import serve_app
from mock_upstream.app import (
    MidstreamAbortError,
    _ExpectedAbortLogFilter,
    create_app,
)
from mock_upstream.config import MockConfigValidationError, MockFaultConfig, load_config_from_env

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "faults",
    [
        {"rate_limit_prob": 0.6, "server_error_prob": 0.6, "timeout_prob": 0.2},
        {"rate_limit_prob": 1.0, "midstream_abort_prob": 0.01},
        {"server_error_prob": 0.5, "timeout_prob": 0.5, "midstream_abort_prob": 0.5},
    ],
)
def test_fault_probabilities_summing_over_one_are_rejected(faults: dict[str, float]) -> None:
    with pytest.raises(ValidationError, match="must be <= 1.0"):
        MockFaultConfig.model_validate(faults)


@pytest.mark.parametrize(
    "faults",
    [
        {},
        {"rate_limit_prob": 1.0},
        {"rate_limit_prob": 0.5, "server_error_prob": 0.5},
        {"rate_limit_prob": 0.1, "server_error_prob": 0.2, "timeout_prob": 0.7},  # 浮点累加 ≈ 1
        {"rate_limit_prob": 0.25, "server_error_prob": 0.25, "midstream_abort_prob": 0.5},
    ],
)
def test_fault_probabilities_summing_to_at_most_one_are_accepted(faults: dict[str, float]) -> None:
    assert MockFaultConfig.model_validate(faults)


def test_env_defaults_with_oversubscribed_faults_are_rejected() -> None:
    with pytest.raises(MockConfigValidationError, match="must be <= 1.0"):
        load_config_from_env({"MOCK_RATE_LIMIT_PROB": "0.6", "MOCK_SERVER_ERROR_PROB": "0.6"})


async def test_api_rejects_oversubscribed_faults_with_422() -> None:
    faults = {"rate_limit_prob": 0.6, "server_error_prob": 0.6, "timeout_prob": 0.2}
    app = create_app({"MOCK_FIRST_TOKEN_DELAY_MS": "0", "MOCK_TOKENS_PER_SECOND": "0"})
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mock"
    ) as client:
        put = await client.put("/mock/config", json={"faults": faults})
        assert put.status_code == 422
        assert put.json()["error"]["code"] == "validation_error"
        assert (await client.get("/mock/config")).json()["faults"]["rate_limit_prob"] == 0.0

        chat = await client.post(
            "/v1/chat/completions",
            headers={"X-Mock-Config": '{"faults":{"rate_limit_prob":0.7,"server_error_prob":0.7}}'},
            json={"model": "m", "messages": [{"role": "user", "content": "hi"}]},
        )
        assert chat.status_code == 422
        assert chat.json()["error"]["param"].startswith("X-Mock-Config")
        ok = await client.put(
            "/mock/config",
            json={"faults": {"rate_limit_prob": 0.5, "server_error_prob": 0.5}},
        )
        assert ok.status_code == 200


# --------------------------------------------------------------------------- 日志抑制


def _record(exc: BaseException | None) -> logging.LogRecord:
    exc_info = (type(exc), exc, exc.__traceback__) if exc is not None else None
    return logging.LogRecord(
        "uvicorn.error", logging.ERROR, __file__, 1, "Exception in ASGI application\n", (), exc_info
    )


def test_filter_drops_only_the_expected_midstream_abort() -> None:
    log_filter = _ExpectedAbortLogFilter()
    assert not log_filter.filter(_record(MidstreamAbortError("expected")))
    assert log_filter.filter(_record(RuntimeError("a real bug")))
    assert log_filter.filter(_record(None))
    try:
        raise ValueError("wrapped")
    except ValueError:
        assert log_filter.filter(
            logging.LogRecord("x", logging.ERROR, __file__, 1, "m", (), sys.exc_info())
        )


@pytest.fixture
async def live_mock() -> AsyncIterator[str]:
    app = create_app({"MOCK_FIRST_TOKEN_DELAY_MS": "0", "MOCK_TOKENS_PER_SECOND": "0"})
    async with serve_app(app) as url:
        yield url


async def test_injected_abort_is_still_a_real_disconnect_without_a_traceback_log(
    live_mock: str,
) -> None:
    records: list[logging.LogRecord] = []

    class Collect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    handler = Collect(level=logging.DEBUG)
    watched = [logging.getLogger(), logging.getLogger("uvicorn.error")]  # 应用日志 + uvicorn 日志
    for target in watched:
        target.addHandler(handler)
    try:
        async with httpx.AsyncClient(base_url=live_mock, timeout=5.0) as client:
            for _ in range(3):
                with pytest.raises(httpx.RemoteProtocolError):  # 仍是真实 TCP 级断流
                    async with client.stream(
                        "POST",
                        "/v1/chat/completions",
                        headers={
                            "X-Mock-Config": '{"faults":{"midstream_abort_prob":1,'
                            '"abort_after_tokens":1}}'
                        },
                        json={
                            "model": "m",
                            "stream": True,
                            "messages": [{"role": "user", "content": "hi"}],
                        },
                    ) as resp:
                        async for _ in resp.aiter_raw():
                            pass
            stats = (await client.get("/mock/stats")).json()
        assert stats["faults_injected"]["midstream_abort"] == 3
        await asyncio.sleep(0.3)  # 留出服务端记录异常日志的时间
    finally:
        for target in watched:
            target.removeHandler(handler)
    assert not [r for r in records if r.exc_info and isinstance(r.exc_info[1], MidstreamAbortError)]
    assert not [r for r in records if "Unhandled exception" in r.getMessage()]


async def test_genuine_unexpected_errors_are_still_logged_with_a_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = create_app({"MOCK_FIRST_TOKEN_DELAY_MS": "0", "MOCK_TOKENS_PER_SECOND": "0"})

    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError("a real bug")

    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://mock") as client:
        with caplog.at_level(logging.ERROR, logger="mock_upstream.app"):
            response = await client.get("/boom")
    assert response.status_code == 500
    assert any(
        "Unhandled exception" in r.getMessage()
        and r.exc_info
        and "a real bug" in str(r.exc_info[1])
        for r in caplog.records
    )
