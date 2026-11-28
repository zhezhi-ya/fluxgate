"""Mock LLM 真实 TCP Socket 端到端测试（不依赖 MySQL/Redis）。

覆盖契约 6.7.1 关键验收项：
- SSE 流式完整性（role -> token -> finish_reason -> usage -> [DONE]）
- 首字延迟（TTFT）与吐字速率符合配置（带防 CI 抖动容差）
- midstream_abort 强制断开 TCP 连接且不发 [DONE]，客户端捕获协议连接异常
- timeout 挂起及客户端断连及时释放协程与套接字
- 流式期间客户端关闭连接，≤ 1s 内 active_streams 回落且 streams_closed_by_client +1
- 50 条并发流同时在途时统计准确，POST /mock/reset 清零
- python -m mock_upstream 命令行启动可用
"""

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
import uvicorn
from fastapi import FastAPI

from mock_upstream.app import create_app

pytestmark = pytest.mark.e2e


def _bind_ephemeral_socket() -> tuple[socket.socket, int]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(256)
    sock.setblocking(False)
    port = int(sock.getsockname()[1])
    return sock, port


@pytest.fixture
def live_mock_server() -> Iterator[tuple[str, FastAPI]]:
    """在独立后台线程与真实 TCP 套接字上运行 Uvicorn，不触碰任何外部存储。"""
    sock, port = _bind_ephemeral_socket()
    app = create_app(
        {
            "MOCK_FIRST_TOKEN_DELAY_MS": "0",
            "MOCK_TOKENS_PER_SECOND": "0",
            "MOCK_OUTPUT_TOKENS": "10",
        }
    )
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)

    def _run() -> None:
        asyncio.run(server.serve(sockets=[sock]))

    thread = threading.Thread(target=_run, name="mock-upstream-uvicorn", daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        try:
            resp = httpx.get(f"{base_url}/healthz", timeout=0.5)
            if resp.status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.02)
    else:
        server.should_exit = True
        thread.join(timeout=2.0)
        sock.close()
        pytest.fail("Timed out waiting for live mock_upstream Uvicorn server to start")

    try:
        yield base_url, app
    finally:
        shutdown_start = time.perf_counter()
        server.should_exit = True
        thread.join(timeout=3.0)
        sock.close()
        assert not thread.is_alive(), (
            "Uvicorn server hung during shutdown (possible leaked request)"
        )
        assert time.perf_counter() - shutdown_start < 3.0


@pytest.fixture
async def live_client(live_mock_server: tuple[str, FastAPI]) -> AsyncIterator[httpx.AsyncClient]:
    base_url, _ = live_mock_server
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=base_url, limits=limits, timeout=10.0) as client:
        await client.post("/mock/reset")
        yield client


async def test_live_sse_stream_completeness_and_usage(live_client: httpx.AsyncClient) -> None:
    """验证真实 socket 上完整 SSE 事件序列、截断 length 与 usage 块。"""
    payload = {
        "model": "gpt-4o-mini",
        "messages": [{"role": "user", "content": "alpha beta gamma"}],  # 3 + 3 = 6
        "stream": True,
        "max_tokens": 6,
        "stream_options": {"include_usage": True},
    }
    data_lines: list[str] = []
    async with live_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"X-Mock-Config": json.dumps({"output_tokens": 10, "include_usage": True})},
        json=payload,
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        async for line in resp.aiter_lines():
            if line:
                assert line.startswith("data: ")
                data_lines.append(line[len("data: ") :])

    assert data_lines[-1] == "[DONE]"
    chunks = [json.loads(item) for item in data_lines[:-1]]
    # role(1) + tokens(6) + finish(1) + usage(1) = 9
    assert len(chunks) == 9
    assert chunks[0]["choices"][0]["delta"] == {"role": "assistant", "content": ""}
    assembled = "".join(c["choices"][0]["delta"]["content"] for c in chunks[1:7])
    assert assembled == "tok0 tok1 tok2 tok3 tok4 tok5"
    assert chunks[7]["choices"][0]["finish_reason"] == "length"
    assert chunks[8]["choices"] == []
    assert chunks[8]["usage"] == {
        "prompt_tokens": 6,
        "completion_tokens": 6,
        "total_tokens": 12,
    }

    stats = (await live_client.get("/mock/stats")).json()
    assert stats["requests_total"] == 1
    assert stats["active_streams"] == 0
    assert stats["streams_completed"] == 1
    assert stats["streams_closed_by_client"] == 0


async def test_live_ttft_and_tokens_per_second_pacing(live_client: httpx.AsyncClient) -> None:
    """验证首字延迟与吐字速率大致符合配置（留合理容差避免调度抖动）。"""
    # 首字延迟 180ms；之后 12 个间隔按 40 tok/s 约耗时 300ms
    cfg_override = {
        "first_token_delay_ms": 180,
        "first_token_jitter_ms": 0,
        "tokens_per_second": 40,
        "output_tokens": 13,
    }
    t_start = time.perf_counter()
    t_first_chunk: float | None = None
    t_last_token: float | None = None
    token_count = 0

    async with live_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"X-Mock-Config": json.dumps(cfg_override)},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "pacing test"}],
            "stream": True,
        },
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if not line.startswith("data: "):
                continue
            raw = line[len("data: ") :]
            if raw == "[DONE]":
                break
            now = time.perf_counter()
            if t_first_chunk is None:
                t_first_chunk = now
            parsed = json.loads(raw)
            choices = parsed.get("choices", [])
            if choices and "content" in choices[0]["delta"] and choices[0]["delta"]["content"]:
                token_count += 1
                t_last_token = now

    assert t_first_chunk is not None and t_last_token is not None
    assert token_count == 13
    ttft_s = t_first_chunk - t_start
    pacing_s = t_last_token - t_first_chunk

    # 目标 TTFT ~0.18s（容差 [0.11s, 0.50s]）；目标流式间隔 12/40 = 0.30s（容差 [0.18s, 0.70s]）
    assert 0.11 <= ttft_s <= 0.50, f"TTFT {ttft_s:.3f}s out of expected range around 0.18s"
    assert 0.18 <= pacing_s <= 0.70, (
        f"Token pacing {pacing_s:.3f}s out of expected range around 0.30s"
    )


async def test_live_midstream_abort_observed_as_transport_error_without_done(
    live_client: httpx.AsyncClient,
) -> None:
    """验证 midstream_abort 发完 N 个 token 后强制断开 TCP 且不发 [DONE]，客户端捕获连接异常。"""
    cfg_override = {
        "first_token_delay_ms": 10,
        "tokens_per_second": 200,
        "output_tokens": 20,
        "include_usage": True,
        "faults": {
            "midstream_abort_prob": 1.0,
            "abort_after_tokens": 4,
        },
    }
    received_events: list[str] = []

    with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
        async with live_client.stream(
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Config": json.dumps(cfg_override)},
            json={
                "model": "gpt-4o",
                "messages": [{"role": "user", "content": "abort me"}],
                "stream": True,
                "stream_options": {"include_usage": True},
            },
        ) as resp:
            assert resp.status_code == 200
            async for line in resp.aiter_lines():
                if line.startswith("data: "):
                    received_events.append(line[len("data: ") :])

    assert "[DONE]" not in received_events
    parsed_chunks = [json.loads(ev) for ev in received_events]
    # 收到首块 role + 4 个 token 块后连接被异常断开，无 finish_reason 与 usage
    assert len(parsed_chunks) == 1 + 4
    content_tokens = [
        c["choices"][0]["delta"]["content"]
        for c in parsed_chunks[1:]
        if c.get("choices") and "content" in c["choices"][0]["delta"]
    ]
    assert content_tokens == ["tok0", " tok1", " tok2", " tok3"]

    stats = (await live_client.get("/mock/stats")).json()
    assert stats["faults_injected"]["midstream_abort"] == 1
    assert stats["active_streams"] == 0
    assert stats["streams_completed"] == 0
    assert stats["streams_closed_by_client"] == 0


async def test_live_client_disconnect_detected_within_one_second(
    live_client: httpx.AsyncClient,
) -> None:
    """验证客户端中途关闭流式连接后 ≤ 1s 内 active_streams 回落且 streams_closed_by_client +1。"""
    slow_cfg = {
        "first_token_delay_ms": 10,
        "tokens_per_second": 2,  # 若不断连需 20s 才能结束
        "output_tokens": 40,
    }

    # 场景 A：已收到若干 chunk 后客户端主动退出 stream 上下文关闭连接
    seen_chunks = 0
    async with live_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"X-Mock-Config": json.dumps(slow_cfg)},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "disconnect midstream"}],
            "stream": True,
        },
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if not line.startswith("data: "):
                continue
            seen_chunks += 1
            if seen_chunks == 2:
                in_flight_stats = (await live_client.get("/mock/stats")).json()
                assert in_flight_stats["active_streams"] == 1
                break

    disconnect_ts = time.perf_counter()
    while time.perf_counter() - disconnect_ts <= 1.0:
        stats = (await live_client.get("/mock/stats")).json()
        if stats["active_streams"] == 0 and stats["streams_closed_by_client"] == 1:
            break
        await asyncio.sleep(0.02)
    elapsed_midstream = time.perf_counter() - disconnect_ts
    stats = (await live_client.get("/mock/stats")).json()
    assert elapsed_midstream <= 1.0, f"Disconnect detection took {elapsed_midstream:.3f}s (> 1s)"
    assert stats["active_streams"] == 0
    assert stats["streams_closed_by_client"] == 1
    assert stats["streams_completed"] == 0

    # 场景 B：首包延迟期间客户端超时断开连接，同样在 ≤ 1s 内回收
    with pytest.raises(httpx.ReadTimeout):
        await live_client.post(
            "/v1/chat/completions",
            headers={
                "X-Mock-Config": json.dumps({"first_token_delay_ms": 15_000, "output_tokens": 5})
            },
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "disconnect before first chunk"}],
                "stream": True,
            },
            timeout=0.15,
        )

    pre_chunk_ts = time.perf_counter()
    while time.perf_counter() - pre_chunk_ts <= 1.0:
        stats = (await live_client.get("/mock/stats")).json()
        if stats["active_streams"] == 0 and stats["streams_closed_by_client"] == 2:
            break
        await asyncio.sleep(0.02)
    elapsed_pre_chunk = time.perf_counter() - pre_chunk_ts
    stats = (await live_client.get("/mock/stats")).json()
    assert elapsed_pre_chunk <= 1.0
    assert stats["active_streams"] == 0
    assert stats["streams_closed_by_client"] == 2


async def test_live_timeout_fault_hangs_and_releases_on_disconnect(
    live_mock_server: tuple[str, FastAPI],
    live_client: httpx.AsyncClient,
) -> None:
    """验证 timeout 故障挂起连接不响应，且客户端超时断开后 ≤ 1s 立即释放挂起协程。"""
    _, app = live_mock_server
    timeout_cfg = {
        "faults": {
            "timeout_prob": 1.0,
            "timeout_hold_ms": 60_000,
        }
    }

    with pytest.raises(httpx.ReadTimeout):
        await live_client.post(
            "/v1/chat/completions",
            headers={"X-Mock-Config": json.dumps(timeout_cfg)},
            json={
                "model": "gpt-4o",
                "messages": [{"role": "user", "content": "hang me"}],
                "stream": True,
            },
            timeout=0.2,
        )

    release_ts = time.perf_counter()
    while time.perf_counter() - release_ts <= 1.0:
        if app.state.stats.active_timeout_holds == 0:
            break
        await asyncio.sleep(0.02)

    elapsed = time.perf_counter() - release_ts
    assert elapsed <= 1.0, f"Timeout hold did not release within 1s (took {elapsed:.3f}s)"
    assert app.state.stats.active_timeout_holds == 0

    stats = (await live_client.get("/mock/stats")).json()
    assert stats["faults_injected"]["timeout"] == 1
    assert stats["active_streams"] == 0


async def test_live_50_concurrent_streams_and_reset(live_client: httpx.AsyncClient) -> None:
    """验证 50 条并发流同时在途时 active_streams==50，混合正常结束与断连统计精准，reset 清零。"""
    total_streams = 50
    disconnect_count = 10
    complete_count = total_streams - disconnect_count

    all_started = asyncio.Event()
    proceed = asyncio.Event()
    started_counter = 0

    stream_cfg = json.dumps(
        {
            "first_token_delay_ms": 5,
            "tokens_per_second": 30,
            "output_tokens": 12,
        }
    )

    async def _worker(idx: int) -> None:
        nonlocal started_counter
        should_disconnect = idx < disconnect_count
        async with live_client.stream(
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Config": stream_cfg},
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": f"concurrent {idx}"}],
                "stream": True,
            },
        ) as resp:
            assert resp.status_code == 200
            seen_first = False
            async for line in resp.aiter_lines():
                if not line.startswith("data: "):
                    continue
                if not seen_first:
                    seen_first = True
                    # 每个客户端读到首个 SSE 块后汇合，确保服务端 50 条流全部同时处于活跃状态
                    started_counter += 1
                    if started_counter == total_streams:
                        all_started.set()
                    await proceed.wait()
                    if should_disconnect:
                        break

    tasks = [asyncio.create_task(_worker(i)) for i in range(total_streams)]
    try:
        await asyncio.wait_for(all_started.wait(), timeout=5.0)
        mid_stats = (await live_client.get("/mock/stats")).json()
        assert mid_stats["requests_total"] == total_streams
        assert mid_stats["active_streams"] == total_streams
    finally:
        proceed.set()
        await asyncio.gather(*tasks)

    settle_ts = time.perf_counter()
    while time.perf_counter() - settle_ts <= 1.0:
        final_stats = (await live_client.get("/mock/stats")).json()
        if (
            final_stats["active_streams"] == 0
            and final_stats["streams_completed"] == complete_count
            and final_stats["streams_closed_by_client"] == disconnect_count
        ):
            break
        await asyncio.sleep(0.02)

    final_stats = (await live_client.get("/mock/stats")).json()
    assert final_stats["requests_total"] == total_streams
    assert final_stats["active_streams"] == 0
    assert final_stats["streams_completed"] == complete_count
    assert final_stats["streams_closed_by_client"] == disconnect_count

    # reset 后所有统计与 last_request 归零
    reset_resp = await live_client.post("/mock/reset")
    assert reset_resp.status_code == 200
    after_reset = (await live_client.get("/mock/stats")).json()
    assert after_reset == {
        "requests_total": 0,
        "active_streams": 0,
        "streams_completed": 0,
        "streams_closed_by_client": 0,
        "faults_injected": {
            "rate_limit": 0,
            "server_error": 0,
            "timeout": 0,
            "midstream_abort": 0,
        },
        "last_request": None,
    }


async def test_cli_python_m_mock_upstream_entrypoint() -> None:
    """验证 ``python -m mock_upstream`` 读取 MOCK_HOST / MOCK_PORT 正常提供服务。"""
    probe_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe_sock.bind(("127.0.0.1", 0))
    port = int(probe_sock.getsockname()[1])
    probe_sock.close()

    env = os.environ.copy()
    env["MOCK_HOST"] = "127.0.0.1"
    env["MOCK_PORT"] = str(port)
    env["MOCK_FIRST_TOKEN_DELAY_MS"] = "0"
    env["MOCK_TOKENS_PER_SECOND"] = "0"
    env["MOCK_OUTPUT_TOKENS"] = "3"

    proc = subprocess.Popen(
        [sys.executable, "-m", "mock_upstream"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    base_url = f"http://127.0.0.1:{port}"
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=2.0) as client:
            deadline = time.perf_counter() + 8.0
            while time.perf_counter() < deadline:
                if proc.poll() is not None:
                    stderr_out = (
                        proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
                    )
                    pytest.fail(f"mock_upstream exited prematurely: {stderr_out}")
                try:
                    r = await client.get("/healthz")
                    if r.status_code == 200:
                        break
                except httpx.HTTPError:
                    await asyncio.sleep(0.05)
            else:
                pytest.fail("Timed out waiting for python -m mock_upstream subprocess")

            chat_resp = await client.post(
                "/v1/chat/completions",
                json={"model": "cli-model", "messages": [{"role": "user", "content": "ping"}]},
            )
            assert chat_resp.status_code == 200
            assert chat_resp.json()["choices"][0]["message"]["content"] == "tok0 tok1 tok2"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2.0)
