"""M5 真实网关、独立上游及异步账务链路验收。"""

import asyncio
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from itertools import islice
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from dp_gateway import Gateway, chat_body, run_gateway
from prometheus_client.parser import text_string_to_metric_families
from test_adversarial_m4 import ADMIN, check_books, consumer, recharge
from test_circuit_breaker_lua import cb_acquire, cb_record
from test_failover_m5 import _wait_settled

from dataplane_support import (
    Behavior,
    FakeUpstream,
    make_chunk,
    make_sse_stream,
    parse_sse_data,
    seed_api_key,
    seed_channel,
    seed_pricing,
    seed_tenant,
    sse_event,
)
from fluxgate.core.billing.tokenizer import estimate_text_tokens
from fluxgate.core.proxy.stream_proxy import UPSTREAM_INTERRUPTED_EVENT
from fluxgate.core.router.circuit_breaker import cb_channel_key, cb_failures_key
from fluxgate.storage.mysql.repositories.request_logs import RequestLogRepository
from fluxgate.workers.log_batch_writer import LOG_GROUP_NAME, LOG_STREAM_KEY, LogBatchWriter

pytestmark = pytest.mark.integration
CREDIT = 1_000_000
OK = (
    b'{"choices":[{"message":{"content":"ok"}}],'
    b'"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}'
)
STREAM = make_sse_stream(["one", "two"], prompt_tokens=5)


@dataclass
class Pair:
    gw: Gateway
    backup: FakeUpstream
    tid: int
    primary_id: int
    backup_id: int
    headers: dict[str, str]

    async def post(self, stream: bool = False) -> httpx.Response:
        return await self.gw.client.post(
            "/v1/chat/completions",
            headers=self.headers,
            json=chat_body(stream=stream, max_tokens=64),
        )

    async def report(self, path: str) -> dict[str, Any]:
        r = await self.gw.client.get(f"/admin/tenants/{self.tid}/{path}", headers=ADMIN)
        return dict(r.raise_for_status().json())


@pytest.fixture
async def pair(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pair]:
    backup = FakeUpstream()
    await backup.start()
    try:
        async with run_gateway(
            monkeypatch, env={"CB_FAILURE_THRESHOLD": "3", "CB_OPEN_COOLDOWN_SECONDS": "1"}
        ) as gw:
            tid = await seed_tenant(gw.settings, concurrency_limit=100, balance_micros=0)
            await recharge(gw, tid, CREDIT, "initial")
            key = await seed_api_key(gw.settings, tid, rpm_limit=1000, tpm_limit=1_000_000)
            primary = await seed_channel(
                gw.settings, base_url=gw.upstream.base_url, timeout_ms=5000
            )
            secondary = await seed_channel(
                gw.settings, base_url=backup.base_url, priority=1, name="backup"
            )
            await seed_pricing(
                gw.settings, input_micros_per_1m=1_000_000, output_micros_per_1m=1_000_000
            )
            backup.behavior = Behavior(body=OK)
            yield Pair(gw, backup, tid, primary, secondary, {"Authorization": f"Bearer {key.raw}"})
    finally:
        await backup.stop()


def writer_for(pair: Pair) -> LogBatchWriter:
    gw = pair.gw
    settings = gw.settings.model_copy(
        update={
            "log_writer_batch_size": 100,
            "log_writer_claim_idle_ms": 1,
            "log_writer_flush_interval_ms": 30000,
        }
    )
    return LogBatchWriter(gw.app.state.mysql_sessionmaker, gw.app.state.redis, settings)


async def test_failover_recovery_books_and_reports(
    pair: Pair, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = pair.gw
    redis = gw.app.state.redis
    for fault, stream in [
        (Behavior(status=500), True),
        (Behavior(status=429), False),
        (Behavior(hang_before_headers=True), True),
    ]:
        gw.upstream.behavior = fault
        pair.backup.behavior = Behavior(pieces=[STREAM]) if stream else Behavior(body=OK)
        reply = (await pair.post(stream)).raise_for_status()
        if stream:
            assert parse_sse_data(reply.content) == parse_sse_data(STREAM)
        else:
            assert reply.json()["choices"][0]["message"]["content"] == "ok"

    cb = cb_channel_key(pair.primary_id)
    assert await redis.hget(cb, "state") == "open"
    pair.backup.behavior = Behavior(body=OK)
    (await pair.post()).raise_for_status()
    assert len(gw.upstream.requests) == 3
    await asyncio.sleep(1.05)

    # 保持探测响应未提交，直到其余 29 个 HTTP 客户端都已收到结果。
    release = asyncio.Event()
    respond = gw.upstream._respond_inner

    async def gated(
        behavior: Behavior, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        await release.wait()
        return bool(await respond(behavior, reader, writer))

    gw.upstream.behavior = Behavior(body=OK)
    monkeypatch.setattr(gw.upstream, "_respond_inner", gated)
    tasks = [asyncio.create_task(pair.post()) for _ in range(30)]
    try:
        async with asyncio.timeout(4):
            for completed in islice(asyncio.as_completed(tasks), 29):
                assert (await completed).status_code == 200
        assert len(gw.upstream.requests) == 4
        assert len(pair.backup.requests) == 33
        assert await redis.hget(cb, "state") == "half_open"
    finally:
        release.set()
        replies = await asyncio.gather(*tasks)
    assert all(r.status_code == 200 for r in replies)
    assert await redis.hget(cb, "state") == "closed"
    (await pair.post()).raise_for_status()
    assert len(gw.upstream.requests) == 5
    await _wait_settled(redis, pair.tid)
    qm = gw.app.state.quota_manager
    assert qm.stats.prefreeze_ok == qm.stats.settle_applied == 35
    worker = consumer(gw)
    await worker.ensure_group()
    assert (await worker.read_and_process_once(block_ms=100)).persisted == 35
    await check_books(gw, pair.tid, CREDIT, [7] * 35, 100)

    writer = writer_for(pair)
    await writer.ensure_group()
    traces = {
        fields["request_id"]: "consume:" + fields["internal_request_id"]
        for _, fields in await redis.xrange(LOG_STREAM_KEY)
    }
    charges = {
        row["request_id"]: row["amount_micros"]
        for row in (await pair.report("ledgers?limit=100"))["items"]
        if row["change_type"] == "CONSUME"
    }
    await redis.xadd(LOG_STREAM_KEY, {"request_id": "invalid"})
    assert (await writer.read_and_process_once(block_ms=50)).malformed_dropped == 1
    with monkeypatch.context() as patch:
        patch.setattr(
            RequestLogRepository,
            "bulk_insert",
            AsyncMock(side_effect=ConnectionError("transient DB outage")),
        )
        assert (await writer.flush_buffer()).retried == 35
    assert (await redis.xpending(LOG_STREAM_KEY, LOG_GROUP_NAME))["pending"] == 35
    await asyncio.sleep(0.02)
    assert (await writer.reclaim_pending()).persisted == 35
    assert (await redis.xpending(LOG_STREAM_KEY, LOG_GROUP_NAME))["pending"] == 0
    logs = (await pair.report("request-logs?limit=100"))["items"]
    assert len({row["request_id"] for row in logs}) == len(logs) == 35
    assert [row["fallback_count"] for row in logs] == [0] * 32 + [1] * 3
    assert sum(row["channel_id"] == pair.primary_id for row in logs) == 2
    assert sum(row["channel_id"] == pair.backup_id for row in logs) == 33
    assert all(row["cost_micros"] == 7 for row in logs)
    assert {traces[row["request_id"]]: row["cost_micros"] for row in logs} == charges
    summary = (await pair.report("analytics/usage"))["summary"]
    assert (
        summary["total_requests"],
        summary["fallback_requests"],
        summary["total_cost_micros"],
    ) == (35, 3, 245)
    await redis.incrby(f"quota:balance:{pair.tid}", 103)
    proc = await asyncio.create_subprocess_exec(sys.executable, "-c", DRIFT_WORKER)
    assert await asyncio.wait_for(proc.wait(), 20) == 0
    assert int(await redis.get(f"quota:balance:{pair.tid}")) == CREDIT - 245
    paths = [f"/missing-{uuid4().hex}" for _ in range(6)]
    for path in paths:
        assert (await gw.client.get(path)).status_code == 404
    metrics = (await gw.client.get("/metrics")).raise_for_status().text
    samples = [s for f in text_string_to_metric_families(metrics) for s in f.samples]
    values = {s.name: s.value for s in samples}
    assert (
        values["fluxgate_reconciler_drift_detected_total"]
        == values["fluxgate_reconciler_drift_repaired_total"]
        == 1
    )
    assert {
        "fluxgate_stream_backlog_entries",
        "fluxgate_circuit_breaker_state",
        "fluxgate_router_failover_total",
    } <= values.keys()
    assert all(path not in metrics for path in paths)
    assert any(
        s.name == "fluxgate_http_requests_total"
        and s.labels.get("route") == "unmatched"
        and s.value >= 6
        for s in samples
    )


DRIFT_WORKER = """
import asyncio
from fluxgate.config import Settings
from fluxgate.storage.mysql.session import create_mysql_engine, create_sessionmaker
from fluxgate.storage.redis import create_redis_client, close_redis
from fluxgate.workers.reconciler import Reconciler

async def main():
    settings = Settings()
    engine = create_mysql_engine(settings)
    redis = create_redis_client(settings)
    try:
        stats = await Reconciler(create_sessionmaker(engine), redis, settings).run_once()
        assert stats.drift_repaired_count == stats.drift_detected_count == 1
    finally:
        await close_redis(redis)
        await engine.dispose()

asyncio.run(main())
"""


@pytest.mark.parametrize("status", [400, 422])
async def test_client_error_and_orphan_probe(pair: Pair, status: int) -> None:
    gw, cid = pair.gw, pair.primary_id
    redis = gw.app.state.redis
    gw.upstream.behavior = Behavior(status=status)
    assert (await pair.post()).status_code == status
    assert await redis.zcard(cb_failures_key(cid)) == 0
    _, mode, epoch, _ = await cb_acquire(redis, cid=cid, attempt_id="old")
    assert await cb_record(
        redis,
        cid=cid,
        attempt_id="trip",
        mode=mode,
        acquire_epoch=epoch,
        event="failure",
        failure_threshold=1,
        open_cooldown_ms=10,
    ) == ("open", 1)
    await asyncio.sleep(0.03)
    assert (await cb_acquire(redis, cid=cid, attempt_id="crashed", probe_lease_ms=100))[0] == 2
    assert (await cb_acquire(redis, cid=cid))[0] == 0
    await asyncio.sleep(0.13)
    assert (await pair.post()).status_code == status
    assert await redis.hget(cb_channel_key(cid), "state") == "half_open"
    assert await redis.hget(cb_channel_key(cid), "probe_id") == ""
    gw.upstream.behavior = Behavior(body=OK)
    assert (await pair.post()).status_code == 200
    assert pair.backup.requests == []
    assert await cb_record(
        redis,
        cid=cid,
        attempt_id="old",
        mode=mode,
        acquire_epoch=epoch,
        event="failure",
        failure_threshold=1,
    ) == ("closed", 0)
    assert await redis.zcard(cb_failures_key(cid)) == 0


async def test_rst_then_all_open_shutdown_rows(pair: Pair) -> None:
    gw = pair.gw
    redis = gw.app.state.redis
    text = "partial reply"
    gw.upstream.behavior = Behavior(
        pieces=[sse_event(make_chunk(text)), sse_event(make_chunk(None, finish="stop"))],
        chunk_interval=0.1,
        abort_after_pieces=1,
    )
    reply = await pair.post(True)
    assert reply.status_code == 200 and UPSTREAM_INTERRUPTED_EVENT in reply.content
    assert text.encode() in reply.content and not pair.backup.requests
    await _wait_settled(redis, pair.tid)
    balance = await redis.get(f"quota:balance:{pair.tid}")
    for cid in (pair.primary_id, pair.backup_id):
        await cb_record(
            redis,
            cid=cid,
            attempt_id="trip",
            mode="closed",
            acquire_epoch=0,
            event="failure",
            failure_threshold=1,
            open_cooldown_ms=60000,
        )
    response = await pair.post()
    assert (
        response.status_code == 503 and response.json()["error"]["code"] == "upstream_circuit_open"
    )
    assert int(response.headers["Retry-After"]) > 0
    await _wait_settled(redis, pair.tid)
    assert await redis.get(f"quota:balance:{pair.tid}") == balance
    _, raw = (await redis.xrevrange(LOG_STREAM_KEY, count=1))[0]
    assert (raw["channel_id"], raw["ttft_ms"], raw["usage_source"], raw["cost_micros"]) == (
        "",
        "",
        "none",
        "0",
    )
    writer = writer_for(pair)
    await writer.ensure_group()
    await writer.read_and_process_once(block_ms=50)
    assert writer.buffered_count == 2
    stop = asyncio.Event()
    stop.set()
    await writer.run(stop)
    assert (await redis.xpending(LOG_STREAM_KEY, LOG_GROUP_NAME))["pending"] == 0
    failed, partial = (await pair.report("request-logs"))["items"]
    assert (
        failed["channel_id"],
        failed["ttft_ms"],
        failed["usage_source"],
        failed["cost_micros"],
    ) == (None, None, "none", 0)
    assert partial["usage_source"] == "estimated"
    assert partial["completion_tokens"] == await estimate_text_tokens(text)
    assert (
        CREDIT - int(balance)
        == partial["cost_micros"]
        == partial["prompt_tokens"] + partial["completion_tokens"]
    )
