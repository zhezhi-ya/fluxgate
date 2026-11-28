"""统一 CLI 入口：``python -m mock_upstream``（读取 ``MOCK_HOST`` 与 ``MOCK_PORT``）。"""

import uvicorn

from mock_upstream.config import parse_server_host_port


def main() -> None:
    """启动 Mock LLM 上游 Uvicorn 服务进程。"""
    host, port = parse_server_host_port()
    uvicorn.run("mock_upstream.app:app", host=host, port=port)


if __name__ == "__main__":
    main()
