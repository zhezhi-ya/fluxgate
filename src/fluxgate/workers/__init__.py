"""后台异步消费、日志批写与对账 Worker 包（对应 DEV_SPEC 第 3、5、6.3、6.5、6.10.4、6.11.3 节）。

将进程编排逻辑置于包级模块，使 ``python -m fluxgate.workers`` 执行 ``__main__.py`` 时不会触发
``sys.modules`` 预加载 ``RuntimeWarning``。
"""

import asyncio
import contextlib
import logging
import signal
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

from redis.asyncio import BlockingConnectionPool, Redis

from fluxgate.config import Settings, get_settings
from fluxgate.logging import setup_logging
from fluxgate.storage.mysql.session import close_mysql, init_mysql
from fluxgate.storage.redis.client import (
    POOL_WAIT_TIMEOUT_CAP_SECONDS,
    close_redis,
    create_redis_client,
    init_redis,
)
from fluxgate.storage.redis.lua_registry import get_lua_registry
from fluxgate.workers.billing_consumer import (
    BILLING_DLQ_STREAM_KEY,
    BILLING_GROUP_NAME,
    BILLING_STREAM_KEY,
    BillingConsumer,
    ConsumerBatchStats,
    InvalidBillingMessageError,
    ParsedBillingMessage,
    compute_safe_trim_minid,
    parse_billing_message,
)
from fluxgate.workers.log_batch_writer import (
    LOG_GROUP_NAME,
    LOG_STREAM_KEY,
    InvalidLogMessageError,
    LogBatchWriter,
    LogWriterBatchStats,
    parse_request_log_message,
)
from fluxgate.workers.reconciler import (
    QUOTA_RECLAIM_SCRIPT,
    QUOTA_REPAIR_BALANCE_SCRIPT,
    RECONCILER_LOCK_KEY,
    RECONCILER_METRICS_KEY,
    Reconciler,
    ReconcileRunStats,
    TenantRedisFingerprint,
)

logger = logging.getLogger(__name__)

WORKER_READY_FILENAME: Final[str] = "fluxgate_workers.ready"


def get_worker_ready_path() -> Path:
    """返回供容器健康检查与进程管理探测的 Worker 就绪文件路径。"""
    return Path(tempfile.gettempdir()) / WORKER_READY_FILENAME


def _touch_ready_file(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.write_text("ready\n", encoding="utf-8")


def _remove_ready_file(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _create_stream_reader_redis(settings: Settings) -> Redis:
    """为账务 ``XREADGROUP BLOCK`` 创建独立连接池，防止长阻塞被 ``redis_socket_timeout`` 误中断。"""
    min_socket_timeout = settings.billing_block_ms / 1000.0 + 5.0
    effective_socket_timeout = max(settings.redis_socket_timeout, min_socket_timeout)
    pool_timeout = min(settings.redis_socket_timeout, POOL_WAIT_TIMEOUT_CAP_SECONDS)
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=4,
        timeout=pool_timeout,
        socket_timeout=effective_socket_timeout,
        socket_connect_timeout=settings.redis_socket_connect_timeout,
        decode_responses=True,
    )
    return create_redis_client(settings, pool=pool)


def _create_log_stream_reader_redis(settings: Settings) -> Redis:
    """为 ``LogBatchWriter`` 的 ``XREADGROUP BLOCK`` 创建独立连接池，与账务消费连接池隔离。"""
    min_socket_timeout = settings.log_writer_flush_interval_ms / 1000.0 + 5.0
    effective_socket_timeout = max(settings.redis_socket_timeout, min_socket_timeout)
    pool_timeout = min(settings.redis_socket_timeout, POOL_WAIT_TIMEOUT_CAP_SECONDS)
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=4,
        timeout=pool_timeout,
        socket_timeout=effective_socket_timeout,
        socket_connect_timeout=settings.redis_socket_connect_timeout,
        decode_responses=True,
    )
    return create_redis_client(settings, pool=pool)


def install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
) -> Callable[[], None]:
    """跨平台（Linux + Windows）注册优雅停机信号，返回卸载恢复回调。"""
    restorers: list[Callable[[], None]] = []

    def _trigger_stop() -> None:
        if not stop_event.is_set():
            logger.info(
                "Received shutdown signal; draining active worker tasks",
                extra={"event": "workers_stopping"},
            )
            stop_event.set()

    candidate_signals: list[signal.Signals] = [signal.SIGINT, signal.SIGTERM]
    sigbreak = getattr(signal, "SIGBREAK", None)
    if isinstance(sigbreak, signal.Signals):
        candidate_signals.append(sigbreak)

    for sig in candidate_signals:
        try:
            loop.add_signal_handler(sig, _trigger_stop)

            def _make_loop_restorer(target_sig: signal.Signals) -> Callable[[], None]:
                def _restore() -> None:
                    loop.remove_signal_handler(target_sig)

                return _restore

            restorers.append(_make_loop_restorer(sig))
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                previous = signal.getsignal(sig)
                signal.signal(
                    sig,
                    lambda _signum, _frame: loop.call_soon_threadsafe(_trigger_stop),
                )

                def _make_sig_restorer(
                    target_sig: signal.Signals,
                    prev_handler: Any,
                ) -> Callable[[], None]:
                    def _restore() -> None:
                        signal.signal(target_sig, prev_handler)

                    return _restore

                restorers.append(_make_sig_restorer(sig, previous))
            except (ValueError, OSError):
                continue

    def _restore_all() -> None:
        for restore in restorers:
            with contextlib.suppress(Exception):
                restore()

    return _restore_all


async def run_workers(
    settings: Settings | None = None,
    *,
    stop_event: asyncio.Event | None = None,
    install_signals: bool = True,
) -> None:
    """初始化存储资源并并发运行 ``BillingConsumer``、``LogBatchWriter`` 与 ``Reconciler``。"""
    cfg = settings if settings is not None else get_settings()
    setup_logging(cfg.log_level)

    stopper = stop_event if stop_event is not None else asyncio.Event()
    loop = asyncio.get_running_loop()
    restore_signals = install_signal_handlers(loop, stopper) if install_signals else (lambda: None)

    ready_path = get_worker_ready_path()
    _remove_ready_file(ready_path)

    mysql_engine, session_factory = init_mysql(cfg)
    redis_client = init_redis(cfg)
    stream_redis = _create_stream_reader_redis(cfg)
    log_stream_redis = _create_log_stream_reader_redis(cfg)

    try:
        registry = get_lua_registry(redis_client)
        await registry.preload()

        consumer = BillingConsumer(
            session_factory,
            redis_client,
            cfg,
            stream_redis=stream_redis,
        )
        await consumer.ensure_group()

        log_writer = LogBatchWriter(
            session_factory,
            redis_client,
            cfg,
            stream_redis=log_stream_redis,
        )
        await log_writer.ensure_group()

        reconciler = Reconciler(
            session_factory,
            redis_client,
            cfg,
            registry=registry,
        )

        _touch_ready_file(ready_path)
        logger.info(
            "FluxGate background workers started",
            extra={
                "event": "workers_started",
                "consumer_name": consumer.consumer_name,
                "log_writer_consumer_name": log_writer.consumer_name,
                "billing_batch_size": cfg.billing_stream_batch_size,
                "billing_block_ms": cfg.billing_block_ms,
                "billing_claim_idle_ms": cfg.billing_claim_idle_ms,
                "log_writer_batch_size": cfg.log_writer_batch_size,
                "log_writer_flush_interval_ms": cfg.log_writer_flush_interval_ms,
                "reconciler_interval_seconds": cfg.reconciler_interval_seconds,
            },
        )

        consumer_task = asyncio.create_task(consumer.run(stopper), name="fluxgate-billing-consumer")
        log_writer_task = asyncio.create_task(
            log_writer.run(stopper),
            name="fluxgate-log-batch-writer",
        )
        reconciler_task = asyncio.create_task(reconciler.run(stopper), name="fluxgate-reconciler")

        done, pending = await asyncio.wait(
            {consumer_task, log_writer_task, reconciler_task},
            return_when=asyncio.FIRST_COMPLETED,
        )

        stopper.set()
        drain_timeout = max(
            10.0,
            cfg.billing_block_ms / 1000.0 + 5.0,
            cfg.log_writer_flush_interval_ms / 1000.0 + 5.0,
        )
        if pending:
            _done_rest, still_pending = await asyncio.wait(pending, timeout=drain_timeout)
            for task in still_pending:
                task.cancel()
            if still_pending:
                await asyncio.gather(*still_pending, return_exceptions=True)

        for finished in done:
            exc = finished.exception()
            if exc is not None:
                raise exc

        logger.info(
            "FluxGate background workers stopped cleanly",
            extra={"event": "workers_stopped"},
        )
    finally:
        _remove_ready_file(ready_path)
        restore_signals()
        await close_redis(log_stream_redis)
        await close_redis(stream_redis)
        await close_redis(redis_client)
        await close_mysql(mysql_engine)


def main() -> None:
    """CLI 同步入口（``python -m fluxgate.workers``）。"""
    asyncio.run(run_workers())


__all__ = [
    "BILLING_DLQ_STREAM_KEY",
    "BILLING_GROUP_NAME",
    "BILLING_STREAM_KEY",
    "LOG_GROUP_NAME",
    "LOG_STREAM_KEY",
    "QUOTA_RECLAIM_SCRIPT",
    "QUOTA_REPAIR_BALANCE_SCRIPT",
    "RECONCILER_LOCK_KEY",
    "RECONCILER_METRICS_KEY",
    "WORKER_READY_FILENAME",
    "BillingConsumer",
    "ConsumerBatchStats",
    "InvalidBillingMessageError",
    "InvalidLogMessageError",
    "LogBatchWriter",
    "LogWriterBatchStats",
    "ParsedBillingMessage",
    "ReconcileRunStats",
    "Reconciler",
    "TenantRedisFingerprint",
    "compute_safe_trim_minid",
    "get_worker_ready_path",
    "install_signal_handlers",
    "main",
    "parse_billing_message",
    "parse_request_log_message",
    "run_workers",
]
