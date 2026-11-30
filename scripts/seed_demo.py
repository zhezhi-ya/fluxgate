"""FluxGate 控制面一键初始化与造数 CLI（对应 DEV_SPEC 第 5、6.12.2 节）。

用法示例：
    python scripts/seed_demo.py --gateway-url http://127.0.0.1:8000 --output-json seed.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from benchmarks import (  # noqa: E402
    SeedConfig,
    SeedError,
    SeedManifest,
    SeedTenantRecord,
    mask_api_key,
    seed_environment,
    validate_seed_config,
)


@dataclass(slots=True, frozen=True)
class SeedCLIOptions:
    """``seed_demo.py`` 命令行解析结果。"""

    config: SeedConfig
    output_json: Path | None
    print_raw_key: bool


def build_arg_parser() -> argparse.ArgumentParser:
    """构造 ``seed_demo.py`` 标准命令行参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="seed_demo.py",
        description="Initialize FluxGate pricing, primary/backup channels, tenants, and API keys.",
    )
    parser.add_argument(
        "--gateway-url",
        default="http://127.0.0.1:8000",
        help="FluxGate gateway base URL (default: http://127.0.0.1:8000)",
    )
    parser.add_argument(
        "--admin-token",
        default=None,
        help="Admin bootstrap token (defaults to ADMIN_BOOTSTRAP_TOKEN env var)",
    )
    parser.add_argument(
        "--primary-upstream-url",
        default="http://127.0.0.1:8001",
        help="Primary upstream base URL with priority=0 (default: http://127.0.0.1:8001)",
    )
    parser.add_argument(
        "--backup-upstream-url",
        default=None,
        help="Optional backup upstream base URL with priority=1",
    )
    parser.add_argument(
        "--logical-model",
        default="gpt-4o-mini",
        help="Downstream logical model name (default: gpt-4o-mini)",
    )
    parser.add_argument(
        "--upstream-model",
        default="mock-gpt-4o-mini",
        help="Upstream mapped model identifier (default: mock-gpt-4o-mini)",
    )
    parser.add_argument(
        "--tenants",
        type=int,
        default=1,
        help="Number of tenants to create and fund (default: 1)",
    )
    parser.add_argument(
        "--balance-micros",
        type=int,
        default=100_000_000,
        help="Initial recharge per tenant in micros (default: 100_000_000 = 100 CNY)",
    )
    parser.add_argument(
        "--rpm-limit",
        type=int,
        default=6000,
        help="API key RPM limit (default: 6000)",
    )
    parser.add_argument(
        "--tpm-limit",
        type=int,
        default=10_000_000,
        help="API key TPM limit (default: 10_000_000)",
    )
    parser.add_argument(
        "--concurrency-limit",
        type=int,
        default=200,
        help="Tenant active stream concurrency limit (default: 200)",
    )
    parser.add_argument(
        "--input-micros-per-1m",
        type=int,
        default=150_000,
        help="Input token price in micros per 1M tokens (default: 150_000)",
    )
    parser.add_argument(
        "--output-micros-per-1m",
        type=int,
        default=600_000,
        help="Output token price in micros per 1M tokens (default: 600_000)",
    )
    parser.add_argument(
        "--default-max-tokens",
        type=int,
        default=256,
        help="Model default max output tokens when omitted by client (default: 256)",
    )
    parser.add_argument(
        "--provider-type",
        choices=("mock", "openai_compat"),
        default="mock",
        help="Channel provider adapter type (default: mock)",
    )
    parser.add_argument(
        "--output-json",
        default=None,
        help="Optional file path to write raw SeedManifest JSON for Locust/benchmarks",
    )
    parser.add_argument(
        "--print-raw-key",
        action="store_true",
        default=False,
        help="Print unmasked raw API keys to stdout for local interactive debugging",
    )
    return parser


def parse_cli_options(
    argv: Sequence[str] | None = None,
    *,
    environ: dict[str, str] | None = None,
) -> SeedCLIOptions:
    """解析并校验命令行参数与环境变量回退值。"""
    env = environ if environ is not None else dict(os.environ)
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    raw_token = (
        args.admin_token if args.admin_token is not None else env.get("ADMIN_BOOTSTRAP_TOKEN", "")
    )
    cfg = validate_seed_config(
        SeedConfig(
            gateway_url=str(args.gateway_url),
            admin_token=str(raw_token),
            primary_upstream_url=str(args.primary_upstream_url),
            backup_upstream_url=(
                str(args.backup_upstream_url) if args.backup_upstream_url else None
            ),
            logical_model=str(args.logical_model),
            upstream_model=str(args.upstream_model),
            tenants=int(args.tenants),
            balance_micros=int(args.balance_micros),
            rpm_limit=int(args.rpm_limit),
            tpm_limit=int(args.tpm_limit),
            concurrency_limit=int(args.concurrency_limit),
            input_micros_per_1m=int(args.input_micros_per_1m),
            output_micros_per_1m=int(args.output_micros_per_1m),
            default_max_tokens=int(args.default_max_tokens),
            provider_type=str(args.provider_type),
        )
    )
    out_path = Path(str(args.output_json)) if args.output_json else None
    return SeedCLIOptions(
        config=cfg,
        output_json=out_path,
        print_raw_key=bool(args.print_raw_key),
    )


def format_console_manifest(manifest: SeedManifest, *, print_raw_key: bool = False) -> str:
    """生成标准输出文本（默认对 ``api_key`` 做前缀脱敏，传 ``print_raw_key=True`` 才输出明文）。"""
    payload = manifest.to_dict(mask_keys=not print_raw_key)
    return json.dumps(payload, indent=2, ensure_ascii=False)


async def async_main(argv: Sequence[str] | None = None) -> int:
    """异步主入口：执行控制面初始化并按需落盘 JSON 清单。"""
    try:
        opts = parse_cli_options(argv)
        manifest = await seed_environment(opts.config)
    except (ValueError, SeedError) as exc:
        print(f"[seed_demo] error: {exc}", file=sys.stderr)
        return 1

    if opts.output_json is not None:
        opts.output_json.parent.mkdir(parents=True, exist_ok=True)
        opts.output_json.write_text(
            json.dumps(manifest.to_dict(mask_keys=False), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

    print(format_console_manifest(manifest, print_raw_key=opts.print_raw_key))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 同步入口。"""
    return asyncio.run(async_main(argv))


__all__ = [
    "SeedCLIOptions",
    "SeedConfig",
    "SeedError",
    "SeedManifest",
    "SeedTenantRecord",
    "async_main",
    "build_arg_parser",
    "format_console_manifest",
    "main",
    "mask_api_key",
    "parse_cli_options",
    "seed_environment",
    "validate_seed_config",
]


if __name__ == "__main__":
    raise SystemExit(main())
