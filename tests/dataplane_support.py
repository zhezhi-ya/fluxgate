"""数据面测试支撑：可控的“假上游”（真实 socket）、uvicorn 同循环启动器、SSE 构造/解析、DB 造数。

假上游是一个 asyncio 原生 HTTP/1.1 服务器（只支持测试所需的子集），可控：
首包延迟（头前/头后）、逐 chunk 间隔、任意切分的 SSE 字节、usage、429/500、首包前 hang、
首包后 RST/FIN 断流、无限流（用于断连测试），并记录收到的请求头/体与“客户端断开”事件。
断开检测用轮询 ``reader.at_eof()``（不消耗读缓冲，因此支持 keep-alive 连接复用）。
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import uvicorn
from cryptography.fernet import Fernet
from sqlalchemy import insert
from sqlalchemy.dialects.mysql import insert as mysql_insert
from starlette.types import ASGIApp

from fluxgate.config import Settings
from fluxgate.core.auth.key_hasher import generate_api_key
from fluxgate.core.crypto import encrypt_secret
from fluxgate.storage.mysql.models import (
    ApiKey,
    ChannelModel,
    ModelPricing,
    Tenant,
    UpstreamChannel,
    utcnow,
)
from fluxgate.storage.mysql.repositories.pricings import PricingRepository
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker

DEFAULT_TEST_TENANT_BALANCE_MICROS = 100_000_000
DEFAULT_TEST_INPUT_MICROS_PER_1M = 100_000
DEFAULT_TEST_OUTPUT_MICROS_PER_1M = 200_000
DEFAULT_TEST_MAX_TOKENS = 1024

# --------------------------------------------------------------------------- SSE 辅助


def sse_event(obj: object) -> bytes:
    return b"data: " + json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode() + b"\n\n"


def make_chunk(
    content: str | None, *, model: str = "mock-model", role: bool = False, finish: str | None = None
) -> dict[str, Any]:
    delta: dict[str, Any] = {}
    if role:
        delta = {"role": "assistant", "content": ""}
    elif content is not None:
        delta = {"content": content}
    return {
        "id": "chatcmpl-mock-1",
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }


def make_sse_stream(
    tokens: Sequence[str],
    *,
    model: str = "mock-model",
    prompt_tokens: int = 7,
    include_usage: bool = True,
    done: bool = True,
    comment_heartbeat: bool = False,
) -> bytes:
    """完整的 OpenAI 风格 SSE 字节流（角色块 → token 块 → 结束块 → usage 块 → [DONE]）。"""
    out = bytearray()
    if comment_heartbeat:
        out += b": keep-alive\n\n"
    out += sse_event(make_chunk(None, model=model, role=True))
    for token in tokens:
        out += sse_event(make_chunk(token, model=model))
        if comment_heartbeat:
            out += b": ping\r\n\r\n"
    out += sse_event(make_chunk(None, model=model, finish="stop"))
    if include_usage:
        out += sse_event(
            {
                "id": "chatcmpl-mock-1",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": len(tokens),
                    "total_tokens": prompt_tokens + len(tokens),
                },
            }
        )
    if done:
        out += b"data: [DONE]\n\n"
    return bytes(out)


def split_every(data: bytes, size: int) -> list[bytes]:
    """按固定字节数任意切分（会切进事件中间、CRLF 中间、多字节 UTF-8 字符中间）。"""
    return [data[i : i + size] for i in range(0, len(data), size)]


def parse_sse_data(raw: bytes) -> list[str]:
    """标准 SSE 客户端视角：返回每个事件的 data 负载（忽略注释行）。"""
    events: list[str] = []
    lines: list[str] = []
    for line in raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if line == "":
            if lines:
                events.append("\n".join(lines))
                lines = []
        elif line.startswith("data:"):
            value = line[5:]
            lines.append(value[1:] if value.startswith(" ") else value)
    return events


# --------------------------------------------------------------------------- 假上游


@dataclass
class Behavior:
    """一次上游响应的行为脚本。"""

    status: int = 200
    # --- 流式 ---
    pieces: list[bytes] = field(default_factory=list)  # 每个元素写成一个 HTTP chunk
    content_type: str = "text/event-stream"
    header_delay: float = 0.0  # 收到请求后、发送响应头之前的等待
    first_chunk_delay: float = 0.0  # 响应头之后、第一个 chunk 之前的等待
    chunk_interval: float = 0.0  # 相邻 chunk 的间隔
    hang_before_headers: bool = False  # 接受连接后不响应，直到客户端断开
    hang_after_pieces: bool = False  # 写完 pieces 后不结束也不关闭，直到客户端断开
    abort_after_pieces: int | None = None  # 写出 n 个 chunk 后 RST 断连
    close_after_pieces: int | None = None  # 写出 n 个 chunk 后正常关闭 TCP（不发终止块）
    endless_event: bytes | None = None  # 无限发送该事件（直到客户端断开）
    # --- 非流式 / 错误 ---
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    keep_alive: bool = True


@dataclass
class RecordedRequest:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes
    received_at: float

    def json(self) -> dict[str, Any]:
        loaded: Any = json.loads(self.body)
        assert isinstance(loaded, dict)
        return loaded


class FakeUpstream:
    """可控 OpenAI 兼容假上游（真实 TCP 监听 127.0.0.1 随机端口）。"""

    def __init__(self) -> None:
        self.behavior = Behavior()
        self.behavior_factory: Callable[[RecordedRequest], Behavior] | None = None
        self.requests: list[RecordedRequest] = []
        self.connections_total = 0
        self.active_connections = 0
        self.active_streams = 0
        self.streams_completed = 0
        self.client_disconnects = 0
        self.last_disconnect_at: float | None = None
        self.disconnect_event = asyncio.Event()
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.port = 0

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        for writer in list(self._writers):
            writer.transport.abort()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def wait_disconnect(self, timeout: float = 1.0) -> bool:
        try:
            await asyncio.wait_for(self.disconnect_event.wait(), timeout)
        except TimeoutError:
            return False
        return True

    # ---- 连接处理
    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections_total += 1
        self.active_connections += 1
        self._writers.add(writer)
        try:
            while True:
                request = await self._read_request(reader)
                if request is None:
                    break
                self.requests.append(request)
                behavior = (
                    self.behavior_factory(request) if self.behavior_factory else self.behavior
                )
                keep = await self._respond(behavior, reader, writer)
                if not keep:
                    break
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.active_connections -= 1
            self._writers.discard(writer)
            writer.close()

    @staticmethod
    async def _read_request(reader: asyncio.StreamReader) -> RecordedRequest | None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except asyncio.IncompleteReadError:
            return None
        lines = head.decode("latin-1").split("\r\n")
        method, path, _ = lines[0].split(" ", 2)
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if line:
                name, _, value = line.partition(":")
                headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length", "0"))
        body = await reader.readexactly(length) if length else b""
        return RecordedRequest(method, path, headers, body, time.monotonic())

    @staticmethod
    def _gone(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
        return reader.at_eof() or reader.exception() is not None or writer.transport.is_closing()

    def _mark_disconnect(self) -> None:
        self.client_disconnects += 1
        self.last_disconnect_at = time.monotonic()
        self.disconnect_event.set()

    async def _sleep(
        self, seconds: float, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        """可被客户端断开打断的等待；返回 False 表示客户端已断开。"""
        deadline = time.monotonic() + seconds
        while True:
            if self._gone(reader, writer):
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            await asyncio.sleep(min(0.005, remaining))

    async def _respond(
        self, behavior: Behavior, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        if behavior.hang_before_headers:
            self.active_streams += 1
            try:
                alive = await self._sleep(600.0, reader, writer)
            finally:
                self.active_streams -= 1
            if not alive:
                self._mark_disconnect()
            return False

        self.active_streams += 1
        try:
            return await self._respond_inner(behavior, reader, writer)
        finally:
            self.active_streams -= 1

    async def _respond_inner(
        self, behavior: Behavior, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        if behavior.header_delay and not await self._sleep(behavior.header_delay, reader, writer):
            self._mark_disconnect()
            return False

        streaming = bool(behavior.pieces) or behavior.endless_event is not None
        connection = "keep-alive" if behavior.keep_alive else "close"
        head = [f"HTTP/1.1 {behavior.status} X"]
        if streaming:
            head.append(f"Content-Type: {behavior.content_type}")
            head.append("Transfer-Encoding: chunked")
        else:
            head.append("Content-Type: application/json")
            head.append(f"Content-Length: {len(behavior.body)}")
        head.extend(f"{k}: {v}" for k, v in behavior.headers.items())
        head.append(f"Connection: {connection}")
        try:
            writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1"))
            if not streaming:
                writer.write(behavior.body)
            await writer.drain()
        except ConnectionError:
            self._mark_disconnect()
            return False
        if not streaming:
            return behavior.keep_alive

        if behavior.first_chunk_delay and not await self._sleep(
            behavior.first_chunk_delay, reader, writer
        ):
            self._mark_disconnect()
            return False

        sent = 0
        try:
            if behavior.endless_event is not None:
                while True:
                    writer.write(_http_chunk(behavior.endless_event))
                    await writer.drain()
                    if not await self._sleep(behavior.chunk_interval or 0.01, reader, writer):
                        self._mark_disconnect()
                        return False
            for piece in behavior.pieces:
                if behavior.abort_after_pieces is not None and sent >= behavior.abort_after_pieces:
                    await asyncio.sleep(
                        0.1
                    )  # 让客户端先读走已发数据（Windows 上 RST 会丢弃未读数据）
                    writer.transport.abort()
                    return False
                if behavior.close_after_pieces is not None and sent >= behavior.close_after_pieces:
                    writer.close()
                    return False
                writer.write(_http_chunk(piece))
                await writer.drain()
                sent += 1
                if behavior.chunk_interval and not await self._sleep(
                    behavior.chunk_interval, reader, writer
                ):
                    self._mark_disconnect()
                    return False
                if self._gone(reader, writer):
                    self._mark_disconnect()
                    return False
            if behavior.abort_after_pieces is not None:
                await asyncio.sleep(0.1)  # 让客户端先读走已发数据（Windows 上 RST 会丢弃未读数据）
                writer.transport.abort()
                return False
            if behavior.close_after_pieces is not None:
                writer.close()
                return False
            if behavior.hang_after_pieces:
                if not await self._sleep(600.0, reader, writer):
                    self._mark_disconnect()
                return False
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        except ConnectionError:
            self._mark_disconnect()
            return False
        self.streams_completed += 1
        return behavior.keep_alive


def _http_chunk(data: bytes) -> bytes:
    return f"{len(data):x}\r\n".encode() + data + b"\r\n"


# --------------------------------------------------------------------------- uvicorn 同循环启动


@asynccontextmanager
async def serve_app(app: ASGIApp, *, lifespan: str = "off") -> AsyncIterator[str]:
    """在当前事件循环里用真实 uvicorn 监听 127.0.0.1 随机端口，产出 ``http://127.0.0.1:port``。"""
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=0,
        log_level="warning",
        access_log=False,
        lifespan=lifespan,  # type: ignore[arg-type]
        timeout_graceful_shutdown=3,
    )
    server = uvicorn.Server(config)
    task = asyncio.ensure_future(server.serve())
    while not server.started:
        if task.done():
            task.result()
            raise RuntimeError("uvicorn exited before starting")
        await asyncio.sleep(0.01)
    port = int(server.servers[0].sockets[0].getsockname()[1])
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


async def wait_until(
    predicate: Callable[[], bool], *, timeout: float = 2.0, interval: float = 0.01
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return predicate()


# --------------------------------------------------------------------------- DB 造数


@dataclass(slots=True)
class SeededKey:
    raw: str
    key_id: int
    tenant_id: int


def rec(record: object, name: str) -> Any:
    """读取日志记录上的 extra 字段。"""
    return getattr(record, name)


def new_fernet_key() -> str:
    return Fernet.generate_key().decode()


async def seed_tenant(
    settings: Settings,
    *,
    status: str = "active",
    name: str = "dp-tenant",
    concurrency_limit: int | None = None,
    balance_micros: int = DEFAULT_TEST_TENANT_BALANCE_MICROS,
) -> int:
    engine = create_mysql_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    try:
        async with sessionmaker() as session:
            tenant = Tenant(name=name, status=status, balance_micros=balance_micros)
            if concurrency_limit is not None:
                tenant.concurrency_limit = concurrency_limit
            session.add(tenant)
            await session.commit()
            return tenant.id
    finally:
        await close_mysql(engine)


async def seed_pricing(
    settings: Settings,
    *,
    model_name: str = "gpt-x",
    input_micros_per_1m: int = DEFAULT_TEST_INPUT_MICROS_PER_1M,
    output_micros_per_1m: int = DEFAULT_TEST_OUTPUT_MICROS_PER_1M,
    default_max_tokens: int = DEFAULT_TEST_MAX_TOKENS,
) -> int:
    engine = create_mysql_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    try:
        async with sessionmaker() as session:
            pricing = await PricingRepository(session).upsert(
                model_name=model_name,
                input_micros_per_1m=input_micros_per_1m,
                output_micros_per_1m=output_micros_per_1m,
                default_max_tokens=default_max_tokens,
            )
            await session.commit()
            return pricing.id
    finally:
        await close_mysql(engine)


async def seed_api_key(
    settings: Settings,
    tenant_id: int,
    *,
    is_active: bool = True,
    expires_at: datetime | None = None,
    rpm_limit: int = 60,
    tpm_limit: int = 100_000,
) -> SeededKey:
    generated = generate_api_key()
    engine = create_mysql_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    try:
        async with sessionmaker() as session:
            key = ApiKey(
                tenant_id=tenant_id,
                name="dp-key",
                key_prefix=generated.key_prefix,
                key_hash=generated.key_hash,
                rpm_limit=rpm_limit,
                tpm_limit=tpm_limit,
                expires_at=expires_at,
                is_active=is_active,
            )
            session.add(key)
            await session.commit()
            return SeededKey(raw=generated.raw_key, key_id=key.id, tenant_id=tenant_id)
    finally:
        await close_mysql(engine)


async def seed_channel(
    settings: Settings,
    *,
    base_url: str,
    api_key: str = "sk-upstream-channel-secret-9999",
    mappings: Sequence[tuple[str, str]] = (("gpt-x", "mock-gpt-x"),),
    provider_type: str = "openai_compat",
    priority: int = 0,
    weight: int = 100,
    is_enabled: bool = True,
    timeout_ms: int = 5000,
    name: str = "dp-channel",
    api_key_enc: str | None = None,
    seed_default_pricing: bool = True,
) -> int:
    engine = create_mysql_engine(settings)
    sessionmaker = create_sessionmaker(engine)
    try:
        async with sessionmaker() as session:
            channel = UpstreamChannel(
                name=name,
                provider_type=provider_type,
                base_url=base_url,
                api_key_enc=api_key_enc
                if api_key_enc is not None
                else encrypt_secret(api_key, settings=settings),
                priority=priority,
                weight=weight,
                is_enabled=is_enabled,
                timeout_ms=timeout_ms,
            )
            session.add(channel)
            await session.flush()
            if mappings:
                await session.execute(
                    insert(ChannelModel),
                    [
                        {
                            "channel_id": channel.id,
                            "logical_model": logical,
                            "upstream_model": upstream,
                        }
                        for logical, upstream in mappings
                    ],
                )
                if seed_default_pricing:
                    now = utcnow()
                    unique_logical = list(dict.fromkeys(logical for logical, _ in mappings))
                    ignore_stmt = (
                        mysql_insert(ModelPricing)
                        .prefix_with("IGNORE")
                        .values(
                            [
                                {
                                    "model_name": logical_model,
                                    "input_micros_per_1m": DEFAULT_TEST_INPUT_MICROS_PER_1M,
                                    "output_micros_per_1m": DEFAULT_TEST_OUTPUT_MICROS_PER_1M,
                                    "default_max_tokens": DEFAULT_TEST_MAX_TOKENS,
                                    "created_at": now,
                                    "updated_at": now,
                                }
                                for logical_model in unique_logical
                            ]
                        )
                    )
                    await session.execute(ignore_stmt)
            await session.commit()
            return channel.id
    finally:
        await close_mysql(engine)
