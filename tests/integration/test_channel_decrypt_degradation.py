"""【一般-4】渠道密文无法解密（篡改 / 主密钥轮换 / 主密钥缺失）时读与 PATCH 的降级行为。"""

import logging

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from sqlalchemy import text
from test_m1_acceptance import FERNET_KEY, UPSTREAM_SECRET
from test_m1_acceptance import admin as admin
from test_m1_acceptance import app as app

from fluxgate.config import get_settings
from fluxgate.core.crypto import decrypt_secret

pytestmark = pytest.mark.integration

UNREADABLE = "****(unreadable)"
TAMPERED = "TAMPERED-CIPHERTEXT-DO-NOT-LOG-9f3a"


async def _create_channel(admin: httpx.AsyncClient, name: str, secret: str) -> int:
    resp = await admin.post(
        "/admin/channels",
        json={
            "name": name,
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": secret,
        },
    )
    assert resp.status_code == 201, resp.text
    return int(resp.json()["id"])


async def _sql(app: FastAPI, sql: str, **params: object) -> list[tuple[object, ...]]:
    async with app.state.mysql_engine.begin() as conn:
        result = await conn.execute(text(sql), params)
        return [tuple(r) for r in result.all()] if result.returns_rows else []


def _swap_master_key(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    monkeypatch.setenv("FERNET_KEY", key)
    get_settings.cache_clear()


def _unreadable_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and "unreadable" in r.getMessage().lower()
    ]


async def test_tampered_ciphertext_degrades_list_get_and_patch(
    admin: httpx.AsyncClient, app: FastAPI, caplog: pytest.LogCaptureFixture
) -> None:
    good = await _create_channel(admin, "good", "sk-good-secret-aaaa1111")
    bad = await _create_channel(admin, "bad", "sk-bad-secret-bbbb2222")
    await _sql(app, "UPDATE upstream_channels SET api_key_enc=:c WHERE id=:i", c=TAMPERED, i=bad)
    caplog.set_level(logging.INFO)

    listing = await admin.get("/admin/channels")
    assert listing.status_code == 200, listing.text
    masks = {item["id"]: item["api_key_masked"] for item in listing.json()["items"]}
    assert masks == {good: "****1111", bad: UNREADABLE}

    detail = await admin.get(f"/admin/channels/{bad}")
    assert detail.status_code == 200 and detail.json()["api_key_masked"] == UNREADABLE
    assert (await admin.get(f"/admin/channels/{good}")).json()["api_key_masked"] == "****1111"

    # 紧急下线：库已提交且 HTTP 结果一致（200），而不是“已提交却 503”
    off = await admin.patch(f"/admin/channels/{bad}", json={"is_enabled": False, "weight": 7})
    assert off.status_code == 200, off.text
    assert off.json()["is_enabled"] is False and off.json()["api_key_masked"] == UNREADABLE
    row = (await _sql(app, "SELECT is_enabled, weight FROM upstream_channels WHERE id=:i", i=bad))[
        0
    ]
    assert (int(row[0]), int(row[1])) == (0, 7)  # type: ignore[call-overload]

    warnings = _unreadable_warnings(caplog)
    assert warnings and all(str(bad) in r.getMessage() for r in warnings[:1])
    everything = caplog.text + listing.text + detail.text + off.text
    assert TAMPERED not in everything  # 日志与响应均不含密文

    # 轮换新密钥可修复该渠道：响应直接用新明文脱敏
    fixed = await admin.patch(f"/admin/channels/{bad}", json={"api_key": "sk-new-secret-cccc3333"})
    assert fixed.status_code == 200 and fixed.json()["api_key_masked"] == "****3333"
    enc = (await _sql(app, "SELECT api_key_enc FROM upstream_channels WHERE id=:i", i=bad))[0][0]
    assert decrypt_secret(str(enc)) == "sk-new-secret-cccc3333"
    assert (await admin.get(f"/admin/channels/{bad}")).json()["api_key_masked"] == "****3333"


async def test_master_key_rotation_does_not_break_reads_or_patch(
    admin: httpx.AsyncClient,
    app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    ids = [await _create_channel(admin, f"c{i}", f"sk-rotating-{i}{i}{i}{i}") for i in range(3)]
    caplog.set_level(logging.INFO)
    new_key = Fernet.generate_key().decode()
    assert new_key != FERNET_KEY
    _swap_master_key(monkeypatch, new_key)

    listing = await admin.get("/admin/channels")
    assert listing.status_code == 200
    assert {i["api_key_masked"] for i in listing.json()["items"]} == {UNREADABLE}
    assert len(_unreadable_warnings(caplog)) >= 3

    off = await admin.patch(f"/admin/channels/{ids[0]}", json={"is_enabled": False})
    assert off.status_code == 200 and off.json()["api_key_masked"] == UNREADABLE
    assert (await _sql(app, "SELECT is_enabled FROM upstream_channels WHERE id=:i", i=ids[0]))[0][
        0
    ] in (0, False)

    # 用新主密钥重新写入后恢复正常
    rewritten = await admin.patch(f"/admin/channels/{ids[1]}", json={"api_key": UPSTREAM_SECRET})
    assert rewritten.status_code == 200 and rewritten.json()["api_key_masked"] == "****1234"
    assert (await admin.get(f"/admin/channels/{ids[1]}")).json()["api_key_masked"] == "****1234"
    assert UPSTREAM_SECRET not in caplog.text


async def test_missing_master_key_only_blocks_paths_that_need_plaintext(
    admin: httpx.AsyncClient, app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    cid = await _create_channel(admin, "keep", "sk-keep-secret-dddd4444")
    before = await _sql(app, "SELECT api_key_enc, weight FROM upstream_channels WHERE id=:i", i=cid)
    _swap_master_key(monkeypatch, "")

    # 只读与不改密钥的 PATCH 仍可用（降级展示）
    assert (await admin.get("/admin/channels")).status_code == 200
    detail = await admin.get(f"/admin/channels/{cid}")
    assert detail.status_code == 200 and detail.json()["api_key_masked"] == UNREADABLE
    off = await admin.patch(f"/admin/channels/{cid}", json={"is_enabled": False})
    assert off.status_code == 200 and off.json()["api_key_masked"] == UNREADABLE

    # 需要明文/加密的路径才返回 503，且库状态不变（不会半提交）
    created = await admin.post(
        "/admin/channels",
        json={
            "name": "new",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": "sk-never-saved-plaintext",
        },
    )
    assert created.status_code == 503
    rotate = await admin.patch(
        f"/admin/channels/{cid}", json={"api_key": "sk-never-saved-plaintext", "weight": 55}
    )
    assert rotate.status_code == 503
    assert "sk-never-saved-plaintext" not in created.text + rotate.text
    after = await _sql(app, "SELECT api_key_enc, weight FROM upstream_channels WHERE id=:i", i=cid)
    assert after == before
    assert (await _sql(app, "SELECT COUNT(*) FROM upstream_channels"))[0][0] == 1
