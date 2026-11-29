"""FluxGate 独立后台 Worker CLI 入口（``python -m fluxgate.workers``）。"""

from fluxgate.workers import (
    WORKER_READY_FILENAME,
    get_worker_ready_path,
    install_signal_handlers,
    main,
    run_workers,
)

__all__ = [
    "WORKER_READY_FILENAME",
    "get_worker_ready_path",
    "install_signal_handlers",
    "main",
    "run_workers",
]


if __name__ == "__main__":
    main()
