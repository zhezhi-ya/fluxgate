"""FluxGate M6 压测与实测工具包：控制面造数契约、SSE 流式解析器、Locust CSV 聚合与零超扣审计。

本包同时为 ``benchmarks/locustfile.py``、``scripts/seed_demo.py``、``scripts/run_benchmark.py``
及单元/端到端测试提供纯类型化复用组件（对应 DEV_SPEC 第 1.3、5、6.12.2、6.12.3、9 节）。
"""

from __future__ import annotations

import contextlib
import csv
import io
import itertools
import json
import os
import random
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

MAX_SEED_TENANTS = 10_000
MAX_SEED_RECHARGE_MICROS = 10**15
MAX_SEED_MICROS_PER_1M = 1_000_000_000_000
MAX_SEED_DEFAULT_MAX_TOKENS = 1_000_000
MAX_SEED_RPM_LIMIT = 1_000_000
MAX_SEED_TPM_LIMIT = 1_000_000_000
MAX_SEED_CONCURRENCY_LIMIT = 10_000

_PERCENTILE_COLUMNS: tuple[tuple[float, str], ...] = (
    (0.50, "50%"),
    (0.66, "66%"),
    (0.75, "75%"),
    (0.80, "80%"),
    (0.90, "90%"),
    (0.95, "95%"),
    (0.98, "98%"),
    (0.99, "99%"),
    (0.999, "99.9%"),
    (0.9999, "99.99%"),
    (1.00, "100%"),
)


class SeedError(RuntimeError):
    """控制面初始化造数调用失败异常（不回显任何管理员 Token 或 API Key 明文）。"""


def _require_strict_int(value: object, field_name: str, *, min_value: int, max_value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer, got {type(value).__name__}")
    if value < min_value or value > max_value:
        raise ValueError(f"{field_name} must be between {min_value} and {max_value}, got {value}")
    return value


def _normalize_http_url(raw_url: str, field_name: str) -> str:
    cleaned = raw_url.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"{field_name} must be a valid http(s) URL, got {raw_url!r}")
    return cleaned.rstrip("/")


def mask_api_key(raw_key: str) -> str:
    """对租户 ``fg-...`` API Key 做前缀脱敏展示（仅保留至多前 8 位前缀，严禁暴露尾部明文）。"""
    cleaned = raw_key.strip()
    if not cleaned:
        return "****"
    if len(cleaned) <= 8:
        if len(cleaned) <= 3:
            return "****"
        return f"{cleaned[:3]}...****"
    return f"{cleaned[:8]}...****"


@dataclass(slots=True, frozen=True)
class SeedTenantRecord:
    """单个初始化租户及其签发凭证记录。"""

    tenant_id: int
    api_key: str
    key_id: int
    balance_micros: int

    def to_dict(self, *, mask_key: bool = False) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "api_key": mask_api_key(self.api_key) if mask_key else self.api_key,
            "key_id": self.key_id,
            "balance_micros": self.balance_micros,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SeedTenantRecord:
        api_key = data.get("api_key")
        if not isinstance(api_key, str) or not api_key.strip():
            raise ValueError("SeedTenantRecord.api_key must be a non-empty string")
        return cls(
            tenant_id=_require_strict_int(
                data.get("tenant_id"), "tenant_id", min_value=1, max_value=2**63 - 1
            ),
            api_key=api_key.strip(),
            key_id=_require_strict_int(
                data.get("key_id"), "key_id", min_value=1, max_value=2**63 - 1
            ),
            balance_micros=_require_strict_int(
                data.get("balance_micros"),
                "balance_micros",
                min_value=0,
                max_value=MAX_SEED_RECHARGE_MICROS,
            ),
        )


@dataclass(slots=True, frozen=True)
class SeedManifest:
    """``seed_demo.py`` 生成的控制面凭证清单（供 Locust 与实测运行器读取）。"""

    gateway_url: str
    logical_model: str
    primary_channel_id: int
    backup_channel_id: int | None
    tenants: list[SeedTenantRecord]

    def to_dict(self, *, mask_keys: bool = False) -> dict[str, Any]:
        return {
            "gateway_url": self.gateway_url,
            "logical_model": self.logical_model,
            "primary_channel_id": self.primary_channel_id,
            "backup_channel_id": self.backup_channel_id,
            "tenants": [item.to_dict(mask_key=mask_keys) for item in self.tenants],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SeedManifest:
        gateway_url = data.get("gateway_url")
        logical_model = data.get("logical_model")
        if not isinstance(gateway_url, str) or not gateway_url.strip():
            raise ValueError("SeedManifest.gateway_url must be a non-empty string")
        if not isinstance(logical_model, str) or not logical_model.strip():
            raise ValueError("SeedManifest.logical_model must be a non-empty string")
        primary_id = _require_strict_int(
            data.get("primary_channel_id"),
            "primary_channel_id",
            min_value=1,
            max_value=2**63 - 1,
        )
        raw_backup = data.get("backup_channel_id")
        backup_id = (
            None
            if raw_backup is None
            else _require_strict_int(
                raw_backup,
                "backup_channel_id",
                min_value=1,
                max_value=2**63 - 1,
            )
        )
        raw_tenants = data.get("tenants")
        if not isinstance(raw_tenants, Sequence) or isinstance(raw_tenants, (str, bytes)):
            raise ValueError("SeedManifest.tenants must be a list")
        tenants = [
            SeedTenantRecord.from_dict(item) for item in raw_tenants if isinstance(item, Mapping)
        ]
        if not tenants:
            raise ValueError("SeedManifest.tenants must contain at least one tenant entry")
        return cls(
            gateway_url=_normalize_http_url(gateway_url, "gateway_url"),
            logical_model=logical_model.strip(),
            primary_channel_id=primary_id,
            backup_channel_id=backup_id,
            tenants=tenants,
        )


@dataclass(slots=True, frozen=True)
class SeedConfig:
    """控制面初始化配置参数（对应 DEV_SPEC 6.12.2）。"""

    gateway_url: str = "http://127.0.0.1:8000"
    admin_token: str = ""
    primary_upstream_url: str = "http://127.0.0.1:8001"
    backup_upstream_url: str | None = None
    logical_model: str = "gpt-4o-mini"
    upstream_model: str = "mock-gpt-4o-mini"
    tenants: int = 1
    balance_micros: int = 100_000_000
    rpm_limit: int = 6000
    tpm_limit: int = 10_000_000
    concurrency_limit: int = 200
    input_micros_per_1m: int = 150_000
    output_micros_per_1m: int = 600_000
    default_max_tokens: int = 256
    provider_type: str = "mock"
    channel_api_key: str = "sk-mock-upstream-key"
    channel_timeout_ms: int = 30_000
    tenant_name_prefix: str = "demo-tenant"


def validate_seed_config(config: SeedConfig) -> SeedConfig:
    """校验并归一化 ``SeedConfig`` 参数边界，非法时抛出 ``ValueError``。"""
    gateway_url = _normalize_http_url(config.gateway_url, "gateway_url")
    admin_token = config.admin_token.strip()
    if not admin_token:
        raise ValueError(
            "admin_token must not be empty (pass --admin-token or set ADMIN_BOOTSTRAP_TOKEN)"
        )
    primary_url = _normalize_http_url(config.primary_upstream_url, "primary_upstream_url")
    backup_url = (
        _normalize_http_url(config.backup_upstream_url, "backup_upstream_url")
        if config.backup_upstream_url is not None and config.backup_upstream_url.strip()
        else None
    )
    logical_model = config.logical_model.strip()
    if not logical_model or len(logical_model) > 128:
        raise ValueError("logical_model must be between 1 and 128 characters")
    upstream_model = config.upstream_model.strip()
    if not upstream_model or len(upstream_model) > 128:
        raise ValueError("upstream_model must be between 1 and 128 characters")

    tenants = _require_strict_int(
        config.tenants, "tenants", min_value=1, max_value=MAX_SEED_TENANTS
    )
    balance_micros = _require_strict_int(
        config.balance_micros,
        "balance_micros",
        min_value=0,
        max_value=MAX_SEED_RECHARGE_MICROS,
    )
    rpm_limit = _require_strict_int(
        config.rpm_limit, "rpm_limit", min_value=1, max_value=MAX_SEED_RPM_LIMIT
    )
    tpm_limit = _require_strict_int(
        config.tpm_limit, "tpm_limit", min_value=1, max_value=MAX_SEED_TPM_LIMIT
    )
    concurrency_limit = _require_strict_int(
        config.concurrency_limit,
        "concurrency_limit",
        min_value=1,
        max_value=MAX_SEED_CONCURRENCY_LIMIT,
    )
    input_micros = _require_strict_int(
        config.input_micros_per_1m,
        "input_micros_per_1m",
        min_value=0,
        max_value=MAX_SEED_MICROS_PER_1M,
    )
    output_micros = _require_strict_int(
        config.output_micros_per_1m,
        "output_micros_per_1m",
        min_value=0,
        max_value=MAX_SEED_MICROS_PER_1M,
    )
    default_max_tokens = _require_strict_int(
        config.default_max_tokens,
        "default_max_tokens",
        min_value=1,
        max_value=MAX_SEED_DEFAULT_MAX_TOKENS,
    )
    timeout_ms = _require_strict_int(
        config.channel_timeout_ms,
        "channel_timeout_ms",
        min_value=1,
        max_value=600_000,
    )
    provider_type = config.provider_type.strip()
    if provider_type not in {"mock", "openai_compat"}:
        raise ValueError(f"provider_type must be 'mock' or 'openai_compat', got {provider_type!r}")
    channel_api_key = config.channel_api_key.strip()
    if not channel_api_key:
        raise ValueError("channel_api_key must not be empty")
    tenant_prefix = config.tenant_name_prefix.strip() or "demo-tenant"

    return SeedConfig(
        gateway_url=gateway_url,
        admin_token=admin_token,
        primary_upstream_url=primary_url,
        backup_upstream_url=backup_url,
        logical_model=logical_model,
        upstream_model=upstream_model,
        tenants=tenants,
        balance_micros=balance_micros,
        rpm_limit=rpm_limit,
        tpm_limit=tpm_limit,
        concurrency_limit=concurrency_limit,
        input_micros_per_1m=input_micros,
        output_micros_per_1m=output_micros,
        default_max_tokens=default_max_tokens,
        provider_type=provider_type,
        channel_api_key=channel_api_key,
        channel_timeout_ms=timeout_ms,
        tenant_name_prefix=tenant_prefix,
    )


def _extract_admin_error_detail(response: httpx.Response) -> str:
    try:
        body = response.json()
        if isinstance(body, Mapping):
            err = body.get("error")
            if isinstance(err, Mapping):
                code = err.get("code")
                msg = err.get("message")
                return f"code={code!r} message={msg!r}"
    except ValueError:
        pass
    return f"status={response.status_code}"


def _expect_status(response: httpx.Response, expected: set[int], step: str) -> Any:
    if response.status_code not in expected:
        detail = _extract_admin_error_detail(response)
        raise SeedError(
            f"Admin API step '{step}' failed with HTTP {response.status_code} ({detail})"
        )
    try:
        return response.json()
    except ValueError as exc:
        raise SeedError(f"Admin API step '{step}' returned non-JSON body") from exc


async def _create_channel_with_mapping(
    http: httpx.AsyncClient,
    *,
    headers: dict[str, str],
    name: str,
    provider_type: str,
    base_url: str,
    api_key: str,
    priority: int,
    timeout_ms: int,
    logical_model: str,
    upstream_model: str,
) -> int:
    ch_resp = await http.post(
        "/admin/channels",
        headers=headers,
        json={
            "name": name,
            "provider_type": provider_type,
            "base_url": base_url,
            "api_key": api_key,
            "priority": priority,
            "weight": 100,
            "is_enabled": True,
            "timeout_ms": timeout_ms,
        },
    )
    ch_data = _expect_status(ch_resp, {201}, f"POST /admin/channels ({name})")
    channel_id = int(ch_data["id"])

    map_resp = await http.put(
        f"/admin/channels/{channel_id}/models",
        headers=headers,
        json=[{"logical_model": logical_model, "upstream_model": upstream_model}],
    )
    _expect_status(map_resp, {200}, f"PUT /admin/channels/{channel_id}/models")
    return channel_id


async def seed_environment(
    config: SeedConfig | None = None,
    *,
    client: httpx.AsyncClient | None = None,
    gateway_url: str | None = None,
    admin_token: str | None = None,
    primary_upstream_url: str | None = None,
    backup_upstream_url: str | None = None,
    logical_model: str | None = None,
    upstream_model: str | None = None,
    tenants: int | None = None,
    balance_micros: int | None = None,
    rpm_limit: int | None = None,
    tpm_limit: int | None = None,
    concurrency_limit: int | None = None,
    input_micros_per_1m: int | None = None,
    output_micros_per_1m: int | None = None,
    default_max_tokens: int | None = None,
    provider_type: str | None = None,
    channel_api_key: str | None = None,
    channel_timeout_ms: int | None = None,
    tenant_name_prefix: str | None = None,
) -> SeedManifest:
    """经 ``/admin/*`` HTTP 接口完成定价、主备渠道映射、租户开户、幂等充值与 Key 签发。"""
    base = (
        config
        if config is not None
        else SeedConfig(admin_token=os.environ.get("ADMIN_BOOTSTRAP_TOKEN", ""))
    )
    merged = SeedConfig(
        gateway_url=gateway_url if gateway_url is not None else base.gateway_url,
        admin_token=admin_token if admin_token is not None else base.admin_token,
        primary_upstream_url=(
            primary_upstream_url if primary_upstream_url is not None else base.primary_upstream_url
        ),
        backup_upstream_url=(
            backup_upstream_url if backup_upstream_url is not None else base.backup_upstream_url
        ),
        logical_model=logical_model if logical_model is not None else base.logical_model,
        upstream_model=upstream_model if upstream_model is not None else base.upstream_model,
        tenants=tenants if tenants is not None else base.tenants,
        balance_micros=balance_micros if balance_micros is not None else base.balance_micros,
        rpm_limit=rpm_limit if rpm_limit is not None else base.rpm_limit,
        tpm_limit=tpm_limit if tpm_limit is not None else base.tpm_limit,
        concurrency_limit=(
            concurrency_limit if concurrency_limit is not None else base.concurrency_limit
        ),
        input_micros_per_1m=(
            input_micros_per_1m if input_micros_per_1m is not None else base.input_micros_per_1m
        ),
        output_micros_per_1m=(
            output_micros_per_1m if output_micros_per_1m is not None else base.output_micros_per_1m
        ),
        default_max_tokens=(
            default_max_tokens if default_max_tokens is not None else base.default_max_tokens
        ),
        provider_type=provider_type if provider_type is not None else base.provider_type,
        channel_api_key=channel_api_key if channel_api_key is not None else base.channel_api_key,
        channel_timeout_ms=(
            channel_timeout_ms if channel_timeout_ms is not None else base.channel_timeout_ms
        ),
        tenant_name_prefix=(
            tenant_name_prefix if tenant_name_prefix is not None else base.tenant_name_prefix
        ),
    )
    cfg = validate_seed_config(merged)
    headers = {"Authorization": f"Bearer {cfg.admin_token}"}
    run_tag = uuid.uuid4().hex[:8]

    async def _execute(http: httpx.AsyncClient) -> SeedManifest:
        encoded_model = quote(cfg.logical_model, safe="/")
        pricing_resp = await http.put(
            f"/admin/pricings/{encoded_model}",
            headers=headers,
            json={
                "input_micros_per_1m": cfg.input_micros_per_1m,
                "output_micros_per_1m": cfg.output_micros_per_1m,
                "default_max_tokens": cfg.default_max_tokens,
            },
        )
        _expect_status(pricing_resp, {200}, f"PUT /admin/pricings/{cfg.logical_model}")

        primary_channel_id = await _create_channel_with_mapping(
            http,
            headers=headers,
            name=f"primary-{cfg.logical_model}-{run_tag}"[:128],
            provider_type=cfg.provider_type,
            base_url=cfg.primary_upstream_url,
            api_key=cfg.channel_api_key,
            priority=0,
            timeout_ms=cfg.channel_timeout_ms,
            logical_model=cfg.logical_model,
            upstream_model=cfg.upstream_model,
        )

        backup_channel_id: int | None = None
        if cfg.backup_upstream_url is not None:
            backup_channel_id = await _create_channel_with_mapping(
                http,
                headers=headers,
                name=f"backup-{cfg.logical_model}-{run_tag}"[:128],
                provider_type=cfg.provider_type,
                base_url=cfg.backup_upstream_url,
                api_key=cfg.channel_api_key,
                priority=1,
                timeout_ms=cfg.channel_timeout_ms,
                logical_model=cfg.logical_model,
                upstream_model=cfg.upstream_model,
            )

        tenant_records: list[SeedTenantRecord] = []
        for idx in range(1, cfg.tenants + 1):
            tenant_name = f"{cfg.tenant_name_prefix}-{run_tag}-{idx}"[:128]
            t_resp = await http.post(
                "/admin/tenants",
                headers=headers,
                json={
                    "name": tenant_name,
                    "concurrency_limit": cfg.concurrency_limit,
                },
            )
            t_data = _expect_status(t_resp, {201}, f"POST /admin/tenants ({idx})")
            tenant_id = int(t_data["id"])
            final_balance = int(t_data["balance_micros"])

            if cfg.balance_micros > 0:
                idem_key = f"seed-{run_tag}-t{tenant_id}"
                r_resp = await http.post(
                    f"/admin/tenants/{tenant_id}/recharges",
                    headers={**headers, "Idempotency-Key": idem_key},
                    json={"amount_micros": cfg.balance_micros},
                )
                r_data = _expect_status(
                    r_resp, {200, 201}, f"POST /admin/tenants/{tenant_id}/recharges"
                )
                final_balance = int(r_data["balance_after_micros"])

            k_resp = await http.post(
                f"/admin/tenants/{tenant_id}/api-keys",
                headers=headers,
                json={
                    "name": f"key-{run_tag}-{idx}"[:64],
                    "rpm_limit": cfg.rpm_limit,
                    "tpm_limit": cfg.tpm_limit,
                },
            )
            k_data = _expect_status(k_resp, {201}, f"POST /admin/tenants/{tenant_id}/api-keys")
            tenant_records.append(
                SeedTenantRecord(
                    tenant_id=tenant_id,
                    api_key=str(k_data["key"]),
                    key_id=int(k_data["id"]),
                    balance_micros=final_balance,
                )
            )

        return SeedManifest(
            gateway_url=cfg.gateway_url,
            logical_model=cfg.logical_model,
            primary_channel_id=primary_channel_id,
            backup_channel_id=backup_channel_id,
            tenants=tenant_records,
        )

    if client is not None:
        return await _execute(client)

    async with httpx.AsyncClient(base_url=cfg.gateway_url, timeout=15.0) as owned_client:
        return await _execute(owned_client)


# ============================================================================
# SSE 流式行解析与 TTFT 首包延迟提取器（供 Locust 与单测共用）
# ============================================================================


@dataclass(slots=True, frozen=True)
class SSEStreamParseResult:
    """SSE 流式消费完整解析结果。"""

    ok: bool
    saw_done: bool
    ttft_ms: float | None
    total_ms: float
    data_event_count: int
    content_piece_count: int
    total_bytes: int
    error_code: str | None = None
    error_message: str | None = None


class _IncrementalSSEConsumer:
    """逐行增量解析 SSE 事件并在收到首个合法非空 ``data:`` 事件瞬间触发回调。"""

    def __init__(
        self,
        *,
        t0: float,
        clock: Callable[[], float],
        on_first_data: Callable[[float], None] | None,
    ) -> None:
        self._t0 = t0
        self._clock = clock
        self._on_first_data = on_first_data
        self.saw_done = False
        self.ttft_ms: float | None = None
        self.data_event_count = 0
        self.content_piece_count = 0
        self.total_bytes = 0
        self.error_code: str | None = None
        self.error_message: str | None = None

    def feed_line(self, raw_line: str) -> None:
        if self.saw_done or self.error_code is not None:
            return
        line = raw_line.rstrip("\r\n")
        if not line or line.startswith(":"):
            return
        if not line.startswith("data:"):
            return
        payload = line[5:].strip()
        if not payload:
            return
        if payload == "[DONE]":
            self.saw_done = True
            return

        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            self.error_code = "invalid_sse_json"
            self.error_message = "Malformed JSON in SSE data event"
            return

        if not isinstance(parsed, Mapping):
            self.error_code = "invalid_sse_object"
            self.error_message = "SSE data payload is not a JSON object"
            return

        err_obj = parsed.get("error")
        if err_obj is not None:
            if isinstance(err_obj, Mapping):
                self.error_code = str(err_obj.get("code") or "upstream_error")
                self.error_message = str(err_obj.get("message") or "SSE error event received")
            else:
                self.error_code = "upstream_error"
                self.error_message = str(err_obj)
            return

        if self.ttft_ms is None:
            measured = max(0.0, (self._clock() - self._t0) * 1000.0)
            self.ttft_ms = measured
            if self._on_first_data is not None:
                self._on_first_data(measured)

        self.data_event_count += 1
        choices = parsed.get("choices")
        if isinstance(choices, Sequence) and choices:
            first_choice = choices[0]
            if isinstance(first_choice, Mapping):
                delta = first_choice.get("delta")
                if isinstance(delta, Mapping):
                    content = delta.get("content")
                    if isinstance(content, str) and content:
                        self.content_piece_count += 1

    def finalize(self) -> SSEStreamParseResult:
        total_ms = max(0.0, (self._clock() - self._t0) * 1000.0)
        if self.error_code is not None:
            return SSEStreamParseResult(
                ok=False,
                saw_done=self.saw_done,
                ttft_ms=self.ttft_ms,
                total_ms=total_ms,
                data_event_count=self.data_event_count,
                content_piece_count=self.content_piece_count,
                total_bytes=self.total_bytes,
                error_code=self.error_code,
                error_message=self.error_message,
            )
        if not self.saw_done:
            return SSEStreamParseResult(
                ok=False,
                saw_done=False,
                ttft_ms=self.ttft_ms,
                total_ms=total_ms,
                data_event_count=self.data_event_count,
                content_piece_count=self.content_piece_count,
                total_bytes=self.total_bytes,
                error_code="missing_done",
                error_message="SSE stream ended without data: [DONE]",
            )
        if self.data_event_count == 0:
            return SSEStreamParseResult(
                ok=False,
                saw_done=True,
                ttft_ms=self.ttft_ms,
                total_ms=total_ms,
                data_event_count=0,
                content_piece_count=0,
                total_bytes=self.total_bytes,
                error_code="empty_sse_stream",
                error_message="SSE stream contained [DONE] without any chunk events",
            )
        return SSEStreamParseResult(
            ok=True,
            saw_done=True,
            ttft_ms=self.ttft_ms,
            total_ms=total_ms,
            data_event_count=self.data_event_count,
            content_piece_count=self.content_piece_count,
            total_bytes=self.total_bytes,
        )


def consume_sse_lines(
    lines: Iterable[bytes | str],
    *,
    t0: float,
    clock: Callable[[], float] = time.perf_counter,
    on_first_data: Callable[[float], None] | None = None,
) -> SSEStreamParseResult:
    """消费按行切分的 SSE 流（兼容 ``bytes`` 与 ``str`` 行输入）并提取 TTFT 与完整性结果。"""
    consumer = _IncrementalSSEConsumer(t0=t0, clock=clock, on_first_data=on_first_data)
    for item in lines:
        if isinstance(item, bytes):
            consumer.total_bytes += len(item)
            text_line = item.decode("utf-8", errors="replace")
        else:
            consumer.total_bytes += len(item.encode("utf-8"))
            text_line = item
        consumer.feed_line(text_line)
    return consumer.finalize()


def consume_sse_chunks(
    chunks: Iterable[bytes | str],
    *,
    t0: float,
    clock: Callable[[], float] = time.perf_counter,
    on_first_data: Callable[[float], None] | None = None,
) -> SSEStreamParseResult:
    """消费原始 HTTP chunk 字节流（零额外缓冲、完整读尽 chunked EOF 以复用连接池）。"""
    consumer = _IncrementalSSEConsumer(t0=t0, clock=clock, on_first_data=on_first_data)
    pending = b""
    for raw_chunk in chunks:
        if not raw_chunk:
            continue
        chunk_bytes = raw_chunk if isinstance(raw_chunk, bytes) else raw_chunk.encode("utf-8")
        consumer.total_bytes += len(chunk_bytes)
        pending += chunk_bytes
        while b"\n" in pending:
            raw_line, _, pending = pending.partition(b"\n")
            consumer.feed_line(raw_line.rstrip(b"\r").decode("utf-8", errors="replace"))
    if pending:
        consumer.feed_line(pending.rstrip(b"\r").decode("utf-8", errors="replace"))
    return consumer.finalize()


# ============================================================================
# Locust *_stats.csv 百分位与吞吐精确解析器
# ============================================================================


@dataclass(slots=True, frozen=True)
class LatencyPercentiles:
    """毫秒级延迟统计分布摘要。"""

    avg: float
    p50: float
    p95: float
    p99: float
    max: float
    min: float = 0.0

    def to_dict(self) -> dict[str, float]:
        return {
            "min": round(self.min, 3),
            "avg": round(self.avg, 3),
            "p50": round(self.p50, 3),
            "p95": round(self.p95, 3),
            "p99": round(self.p99, 3),
            "max": round(self.max, 3),
        }


@dataclass(slots=True, frozen=True)
class LocustEndpointStats:
    """Locust CSV 单行统计结构（附原始百分位节点供混合经验分布插值）。"""

    method: str
    name: str
    request_count: int
    failure_count: int
    requests_per_s: float
    failures_per_s: float
    latency_ms: LatencyPercentiles
    cdf_knots: tuple[tuple[float, float], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "method": self.method,
            "name": self.name,
            "request_count": self.request_count,
            "failure_count": self.failure_count,
            "requests_per_s": round(self.requests_per_s, 3),
            "failures_per_s": round(self.failures_per_s, 3),
            "latency_ms": self.latency_ms.to_dict(),
        }


@dataclass(slots=True, frozen=True)
class LocustStatsSummary:
    """排除自定义 ``SSE/chat_sse_ttft`` 双重计数后的真实 HTTP 压测汇总与独立 TTFT 分布。"""

    total_requests: int
    failure_count: int
    failure_rate: float
    actual_qps: float
    latency_ms: LatencyPercentiles
    chat_sse_ttft_ms: LatencyPercentiles | None
    chat_sse_ttft_count: int
    expected_429_count: int
    expected_402_count: int
    endpoints: dict[str, LocustEndpointStats]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_requests": self.total_requests,
            "failure_count": self.failure_count,
            "failure_rate": round(self.failure_rate, 6),
            "actual_qps": round(self.actual_qps, 3),
            "latency_ms": self.latency_ms.to_dict(),
            "chat_sse_ttft_count": self.chat_sse_ttft_count,
            "chat_sse_ttft_ms": (
                self.chat_sse_ttft_ms.to_dict() if self.chat_sse_ttft_ms is not None else None
            ),
            "expected_429_count": self.expected_429_count,
            "expected_402_count": self.expected_402_count,
            "endpoints": {key: val.to_dict() for key, val in self.endpoints.items()},
        }


def _parse_csv_float(raw: str | None, default: float = 0.0) -> float:
    if raw is None:
        return default
    cleaned = raw.strip()
    if not cleaned or cleaned.upper() == "N/A":
        return default
    return float(cleaned)


def _parse_csv_int(raw: str | None, default: int = 0) -> int:
    if raw is None:
        return default
    cleaned = raw.strip()
    if not cleaned or cleaned.upper() == "N/A":
        return default
    return int(float(cleaned))


def _extract_row_knots(
    row: Mapping[str, str],
    *,
    min_ms: float,
    max_ms: float,
) -> tuple[tuple[float, float], ...]:
    knots: list[tuple[float, float]] = [(0.0, min_ms)]
    last_val = min_ms
    for q, col_name in _PERCENTILE_COLUMNS:
        raw_cell = row.get(col_name)
        if raw_cell is None or not raw_cell.strip() or raw_cell.strip().upper() == "N/A":
            continue
        val = max(last_val, float(raw_cell.strip()))
        knots.append((q, val))
        last_val = val
    if knots[-1][0] < 1.0:
        knots.append((1.0, max(last_val, max_ms)))
    return tuple(knots)


def _eval_single_cdf(knots: Sequence[tuple[float, float]], x: float) -> float:
    if x < knots[0][1]:
        return 0.0
    if x >= knots[-1][1]:
        return 1.0
    best_q = 0.0
    for idx in range(len(knots) - 1):
        q0, v0 = knots[idx]
        q1, v1 = knots[idx + 1]
        if v1 <= x:
            best_q = q1
            continue
        if x < v0:
            break
        if v1 == v0:
            best_q = q1
        else:
            frac = (x - v0) / (v1 - v0)
            best_q = max(best_q, q0 + frac * (q1 - q0))
            break
    return min(1.0, max(0.0, best_q))


def _mixture_quantile(rows: Sequence[LocustEndpointStats], target_q: float) -> float:
    active = [r for r in rows if r.request_count > 0]
    if not active:
        return 0.0
    if len(active) == 1:
        single = active[0]
        for q, v in single.cdf_knots:
            if abs(q - target_q) <= 1e-9:
                return v

    total_n = sum(r.request_count for r in active)
    low = min(r.latency_ms.min for r in active)
    high = max(r.latency_ms.max for r in active)
    if high <= low:
        return low

    for _ in range(60):
        mid = (low + high) * 0.5
        cdf_val = (
            sum(r.request_count * _eval_single_cdf(r.cdf_knots, mid) for r in active) / total_n
        )
        if cdf_val >= target_q:
            high = mid
        else:
            low = mid
    return high


def parse_locust_stats_csv(csv_source: Path | str) -> LocustStatsSummary:
    """解析 Locust ``*_stats.csv`` 文件路径或 CSV 文本，分离真实 HTTP 吞吐与 ``chat_sse_ttft``。"""
    if isinstance(csv_source, Path):
        content = csv_source.read_text(encoding="utf-8")
    elif "\n" not in csv_source and Path(csv_source).is_file():
        content = Path(csv_source).read_text(encoding="utf-8")
    else:
        content = csv_source

    reader = csv.DictReader(io.StringIO(content))
    http_rows: list[LocustEndpointStats] = []
    ttft_stats: LatencyPercentiles | None = None
    ttft_count = 0

    for row in reader:
        method = (row.get("Type") or "").strip()
        name = (row.get("Name") or "").strip()
        if not name or name == "Aggregated":
            continue

        req_count = _parse_csv_int(row.get("Request Count"))
        fail_count = _parse_csv_int(row.get("Failure Count"))
        avg_ms = _parse_csv_float(row.get("Average Response Time"))
        min_ms = _parse_csv_float(row.get("Min Response Time"))
        max_ms = _parse_csv_float(row.get("Max Response Time"))
        p50 = _parse_csv_float(
            row.get("50%"),
            default=_parse_csv_float(row.get("Median Response Time")),
        )
        p95 = _parse_csv_float(row.get("95%"), default=max_ms)
        p99 = _parse_csv_float(row.get("99%"), default=max_ms)
        rps = _parse_csv_float(row.get("Requests/s"))
        fps = _parse_csv_float(row.get("Failures/s"))

        lat = LatencyPercentiles(
            min=min_ms,
            avg=avg_ms,
            p50=p50,
            p95=p95,
            p99=p99,
            max=max_ms,
        )

        if method.upper() == "SSE" and name == "chat_sse_ttft":
            ttft_count = req_count
            ttft_stats = lat if req_count > 0 else None
            continue

        knots = _extract_row_knots(row, min_ms=min_ms, max_ms=max_ms)
        http_rows.append(
            LocustEndpointStats(
                method=method,
                name=name,
                request_count=req_count,
                failure_count=fail_count,
                requests_per_s=rps,
                failures_per_s=fps,
                latency_ms=lat,
                cdf_knots=knots,
            )
        )

    total_requests = sum(r.request_count for r in http_rows)
    failure_count = sum(r.failure_count for r in http_rows)
    failure_rate = (failure_count / total_requests) if total_requests > 0 else 0.0
    actual_qps = sum(r.requests_per_s for r in http_rows)

    if total_requests > 0:
        weighted_avg = sum(r.latency_ms.avg * r.request_count for r in http_rows) / total_requests
        overall_min = min(r.latency_ms.min for r in http_rows if r.request_count > 0)
        overall_max = max(r.latency_ms.max for r in http_rows if r.request_count > 0)
        overall_latency = LatencyPercentiles(
            min=overall_min,
            avg=weighted_avg,
            p50=_mixture_quantile(http_rows, 0.50),
            p95=_mixture_quantile(http_rows, 0.95),
            p99=_mixture_quantile(http_rows, 0.99),
            max=overall_max,
        )
    else:
        overall_latency = LatencyPercentiles(min=0.0, avg=0.0, p50=0.0, p95=0.0, p99=0.0, max=0.0)

    expected_429 = sum(r.request_count for r in http_rows if r.name.endswith("[429]"))
    expected_402 = sum(r.request_count for r in http_rows if r.name.endswith("[402]"))
    endpoints_map = {f"{r.method} {r.name}".strip(): r for r in http_rows}

    return LocustStatsSummary(
        total_requests=total_requests,
        failure_count=failure_count,
        failure_rate=failure_rate,
        actual_qps=actual_qps,
        latency_ms=overall_latency,
        chat_sse_ttft_ms=ttft_stats,
        chat_sse_ttft_count=ttft_count,
        expected_429_count=expected_429,
        expected_402_count=expected_402,
        endpoints=endpoints_map,
    )


# ============================================================================
# 紧预算“零超扣”与 DEV_SPEC 1.3 节资金不变式数学核验器
# ============================================================================


@dataclass(slots=True, frozen=True)
class TenantTightBudgetRecord:
    """单个紧预算租户排空落库后的三方（MySQL 余额、Redis 余额、流水/日志汇总）核对快照。"""

    tenant_id: int
    initial_balance_micros: int
    final_mysql_balance_micros: int
    final_redis_balance_micros: int | None
    consume_ledger_sum_micros: int
    consume_ledger_count: int
    request_log_cost_sum_micros: int
    request_log_count: int


@dataclass(slots=True, frozen=True)
class TightBudgetAuditReport:
    """多租户高并发紧预算零超扣与 1.3 不变式审计结论。"""

    passed: bool
    min_sampled_redis_balance_micros: int
    negative_sample_count: int
    reconciler_drift_count: int
    max_discrepancy_micros: int
    violations: list[str]
    tenants: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "min_sampled_redis_balance_micros": self.min_sampled_redis_balance_micros,
            "negative_sample_count": self.negative_sample_count,
            "reconciler_drift_count": self.reconciler_drift_count,
            "max_discrepancy_micros": self.max_discrepancy_micros,
            "violations": list(self.violations),
            "tenants": list(self.tenants),
        }


def verify_tight_budget_invariants(
    records: Sequence[TenantTightBudgetRecord],
    *,
    sampled_redis_balances: Sequence[int],
    reconciler_drift_count: int,
) -> TightBudgetAuditReport:
    """严格核验零超扣与 DEV_SPEC 1.3 节资金不变式（账实偏差须精确等于 0 微元）。"""
    violations: list[str] = []
    if not records:
        violations.append("No tenant audit records provided")

    negative_samples = [val for val in sampled_redis_balances if val < 0]
    min_sampled = min(sampled_redis_balances) if sampled_redis_balances else 0
    if negative_samples:
        violations.append(
            f"Detected {len(negative_samples)} negative in-flight Redis balance sample(s): "
            f"min={min_sampled}"
        )

    if reconciler_drift_count != 0:
        violations.append(
            f"Reconciler detected {reconciler_drift_count} drifted tenant(s), expected 0"
        )

    max_discrepancy = 0
    tenant_reports: list[dict[str, Any]] = []

    for rec in records:
        deducted = rec.initial_balance_micros - rec.final_mysql_balance_micros
        ledger_diff = abs(deducted - rec.consume_ledger_sum_micros)
        reqlog_diff = abs(deducted - rec.request_log_cost_sum_micros)
        redis_diff = (
            abs(rec.final_mysql_balance_micros - rec.final_redis_balance_micros)
            if rec.final_redis_balance_micros is not None
            else abs(rec.final_mysql_balance_micros) + 1
        )
        tenant_discrepancy = max(ledger_diff, reqlog_diff, redis_diff)
        max_discrepancy = max(max_discrepancy, tenant_discrepancy)

        if rec.final_mysql_balance_micros < 0:
            violations.append(
                f"tenant_id={rec.tenant_id}: final MySQL balance is negative "
                f"({rec.final_mysql_balance_micros})"
            )
        if deducted < 0:
            violations.append(
                f"tenant_id={rec.tenant_id}: final MySQL balance "
                f"({rec.final_mysql_balance_micros}) exceeds initial balance "
                f"({rec.initial_balance_micros})"
            )
        if rec.final_redis_balance_micros is None:
            violations.append(f"tenant_id={rec.tenant_id}: missing Redis quota:balance key")
        elif rec.final_redis_balance_micros != rec.final_mysql_balance_micros:
            violations.append(
                f"tenant_id={rec.tenant_id}: MySQL balance ({rec.final_mysql_balance_micros}) != "
                f"Redis balance ({rec.final_redis_balance_micros})"
            )
        if deducted != rec.consume_ledger_sum_micros:
            violations.append(
                f"tenant_id={rec.tenant_id}: deducted ({deducted}) != "
                f"SUM(CONSUME ledgers) ({rec.consume_ledger_sum_micros})"
            )
        if rec.consume_ledger_sum_micros != rec.request_log_cost_sum_micros:
            violations.append(
                f"tenant_id={rec.tenant_id}: SUM(CONSUME ledgers) "
                f"({rec.consume_ledger_sum_micros}) != SUM(request_logs.cost_micros) "
                f"({rec.request_log_cost_sum_micros})"
            )

        tenant_reports.append(
            {
                "tenant_id": rec.tenant_id,
                "initial_balance_micros": rec.initial_balance_micros,
                "final_mysql_balance_micros": rec.final_mysql_balance_micros,
                "final_redis_balance_micros": rec.final_redis_balance_micros,
                "mysql_deducted_micros": deducted,
                "consume_ledger_sum_micros": rec.consume_ledger_sum_micros,
                "consume_ledger_count": rec.consume_ledger_count,
                "request_log_cost_sum_micros": rec.request_log_cost_sum_micros,
                "request_log_count": rec.request_log_count,
                "discrepancy_micros": tenant_discrepancy,
            }
        )

    return TightBudgetAuditReport(
        passed=(len(violations) == 0),
        min_sampled_redis_balance_micros=min_sampled,
        negative_sample_count=len(negative_samples),
        reconciler_drift_count=reconciler_drift_count,
        max_discrepancy_micros=max_discrepancy,
        violations=violations,
        tenants=tenant_reports,
    )


# ============================================================================
# Locust 运行期配置与响应辅助函数（置于无 gevent 依赖模块，严防污染 asyncio 单测进程）
# ============================================================================

STREAM_ENDPOINT_NAME = "/v1/chat/completions [stream]"
SYNC_ENDPOINT_NAME = "/v1/chat/completions [sync]"
MODELS_ENDPOINT_NAME = "/v1/models"
SSE_TTFT_METRIC_TYPE = "SSE"
SSE_TTFT_METRIC_NAME = "chat_sse_ttft"

_KEY_COUNTER = itertools.count()


def _parse_bool_env(raw: str | None, *, default: bool = False) -> bool:
    if raw is None or not raw.strip():
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean environment variable value: {raw!r}")


def _parse_non_negative_float(raw: str | None, *, default: float, name: str) -> float:
    if raw is None or not raw.strip():
        return default
    val = float(raw.strip())
    if val < 0.0:
        raise ValueError(f"{name} must be >= 0.0, got {val}")
    return val


def _parse_positive_int(raw: str | None, *, default: int, name: str) -> int:
    if raw is None or not raw.strip():
        return default
    val = int(raw.strip())
    if val < 1:
        raise ValueError(f"{name} must be >= 1, got {val}")
    return val


def _parse_non_negative_int(raw: str | None, *, default: int, name: str) -> int:
    if raw is None or not raw.strip():
        return default
    val = int(raw.strip())
    if val < 0:
        raise ValueError(f"{name} must be >= 0, got {val}")
    return val


@dataclass(slots=True, frozen=True)
class BenchRuntimeConfig:
    """Locust 运行期环境变量解析结果。"""

    api_keys: tuple[str, ...]
    key_strategy: str
    model: str
    max_tokens: int
    wait_min_s: float
    wait_max_s: float
    allow_429: bool
    allow_402: bool
    weight_stream: int
    weight_sync: int
    weight_models: int

    def pick_api_key(self) -> str:
        if not self.api_keys:
            raise RuntimeError(
                "No API keys configured for Locust: set BENCH_SEED_FILE or BENCH_API_KEYS"
            )
        if len(self.api_keys) == 1:
            return self.api_keys[0]
        if self.key_strategy == "random":
            return random.choice(self.api_keys)
        idx = next(_KEY_COUNTER) % len(self.api_keys)
        return self.api_keys[idx]


def load_bench_config(environ: Mapping[str, str] | None = None) -> BenchRuntimeConfig:
    """从环境变量与可选 ``BENCH_SEED_FILE`` 解析压测运行时配置。"""
    env = environ if environ is not None else os.environ
    keys: list[str] = []
    manifest_model: str | None = None

    seed_file_raw = env.get("BENCH_SEED_FILE")
    if seed_file_raw is not None and seed_file_raw.strip():
        seed_path = Path(seed_file_raw.strip())
        manifest_data = json.loads(seed_path.read_text(encoding="utf-8"))
        if not isinstance(manifest_data, Mapping):
            raise ValueError("BENCH_SEED_FILE must contain a JSON object")
        manifest = SeedManifest.from_dict(manifest_data)
        manifest_model = manifest.logical_model
        keys.extend(t.api_key for t in manifest.tenants)

    raw_keys_csv = env.get("BENCH_API_KEYS")
    if raw_keys_csv is not None and raw_keys_csv.strip():
        explicit_keys = [k.strip() for k in raw_keys_csv.split(",") if k.strip()]
        if explicit_keys:
            keys = explicit_keys

    raw_model = env.get("BENCH_MODEL")
    model = (
        raw_model.strip()
        if raw_model is not None and raw_model.strip()
        else (manifest_model or "gpt-4o-mini")
    )

    strategy = (env.get("BENCH_KEY_STRATEGY") or "round_robin").strip().lower()
    if strategy not in {"round_robin", "random"}:
        raise ValueError(f"BENCH_KEY_STRATEGY must be 'round_robin' or 'random', got {strategy!r}")

    wait_min_s = _parse_non_negative_float(
        env.get("BENCH_WAIT_MIN_S"), default=0.0, name="BENCH_WAIT_MIN_S"
    )
    wait_max_s = _parse_non_negative_float(
        env.get("BENCH_WAIT_MAX_S"), default=0.0, name="BENCH_WAIT_MAX_S"
    )
    if wait_max_s < wait_min_s:
        raise ValueError(
            f"BENCH_WAIT_MAX_S ({wait_max_s}) must be >= BENCH_WAIT_MIN_S ({wait_min_s})"
        )

    max_tokens = _parse_positive_int(
        env.get("BENCH_MAX_TOKENS"), default=32, name="BENCH_MAX_TOKENS"
    )
    weight_stream = _parse_non_negative_int(
        env.get("BENCH_WEIGHT_STREAM"), default=70, name="BENCH_WEIGHT_STREAM"
    )
    weight_sync = _parse_non_negative_int(
        env.get("BENCH_WEIGHT_SYNC"), default=25, name="BENCH_WEIGHT_SYNC"
    )
    weight_models = _parse_non_negative_int(
        env.get("BENCH_WEIGHT_MODELS"), default=5, name="BENCH_WEIGHT_MODELS"
    )
    if weight_stream + weight_sync + weight_models <= 0:
        raise ValueError("At least one task weight must be > 0")

    return BenchRuntimeConfig(
        api_keys=tuple(keys),
        key_strategy=strategy,
        model=model,
        max_tokens=max_tokens,
        wait_min_s=wait_min_s,
        wait_max_s=wait_max_s,
        allow_429=_parse_bool_env(env.get("BENCH_ALLOW_429"), default=False),
        allow_402=_parse_bool_env(env.get("BENCH_ALLOW_402"), default=False),
        weight_stream=weight_stream,
        weight_sync=weight_sync,
        weight_models=weight_models,
    )


def set_locust_request_meta(
    response: Any,
    *,
    name: str | None = None,
    elapsed_ms: float | None = None,
    length: int | None = None,
) -> None:
    """更新 Locust ``ResponseContextManager.request_meta`` 统计字段。"""
    meta = getattr(response, "request_meta", None)
    if isinstance(meta, MutableMapping):
        if name is not None:
            meta["name"] = name
        if elapsed_ms is not None:
            meta["response_time"] = elapsed_ms
        if length is not None:
            meta["response_length"] = length


def drain_and_close_stream_response(response: Any) -> None:
    """排空非流式错误体并显式关闭响应，防止 Locust stream=True 下连接池句柄泄漏。"""
    with contextlib.suppress(Exception):
        _ = response.content
    with contextlib.suppress(Exception):
        response.close()


def format_locust_status_failure(response: Any) -> str:
    """格式化非 200 响应失败原因（含底层传输层异常信息）。"""
    status_code = int(getattr(response, "status_code", 0) or 0)
    err = getattr(response, "error", None)
    if status_code == 0 and err is not None:
        return f"Transport error: {type(err).__name__}: {err}"
    return f"HTTP {status_code}"


def handle_expected_locust_rejection(
    response: Any,
    *,
    base_name: str,
    cfg: BenchRuntimeConfig,
) -> bool:
    """在压测显式开启 429/402 容忍时将其归类为独立成功统计桶。"""
    status_code = int(getattr(response, "status_code", 0) or 0)
    if status_code == 429 and cfg.allow_429:
        set_locust_request_meta(response, name=f"{base_name} [429]")
        response.success()
        return True
    if status_code == 402 and cfg.allow_402:
        set_locust_request_meta(response, name=f"{base_name} [402]")
        response.success()
        return True
    return False


__all__ = [
    "BenchRuntimeConfig",
    "LatencyPercentiles",
    "LocustEndpointStats",
    "LocustStatsSummary",
    "MODELS_ENDPOINT_NAME",
    "SSEStreamParseResult",
    "SSE_TTFT_METRIC_NAME",
    "SSE_TTFT_METRIC_TYPE",
    "STREAM_ENDPOINT_NAME",
    "SYNC_ENDPOINT_NAME",
    "SeedConfig",
    "SeedError",
    "SeedManifest",
    "SeedTenantRecord",
    "TenantTightBudgetRecord",
    "TightBudgetAuditReport",
    "consume_sse_chunks",
    "consume_sse_lines",
    "drain_and_close_stream_response",
    "format_locust_status_failure",
    "handle_expected_locust_rejection",
    "load_bench_config",
    "mask_api_key",
    "parse_locust_stats_csv",
    "seed_environment",
    "set_locust_request_meta",
    "validate_seed_config",
    "verify_tight_budget_invariants",
]
