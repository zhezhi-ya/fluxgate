"""M1 任务 3 控制面（API Key / 渠道 / 定价 CRUD）真实 MySQL 8.0 + Redis 7 集成测试。

测试装配说明：
- 管理员鉴权由并行任务 2 实现，当前 worktree 尚无 ``api/admin/auth.py``。
- 按任务规范，本测试自建 FastAPI 应用，挂载 ``TraceMiddleware``、``UnhandledErrorMiddleware``
  与 ``register_exception_handlers``，并将 ``api_keys``、``channels``、``pricing`` 三个子路由
  直接以 ``prefix="/admin"`` 注入测试应用（不经过 ``api/admin/__init__.py`` 聚合器）。
"""

import json
import logging
import subprocess
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from fluxgate.api.admin.api_keys import (
    CACHE_INVALIDATE_CHANNEL,
    build_apikey_cache_key,
)
from fluxgate.api.admin.api_keys import router as api_keys_router
from fluxgate.api.admin.channels import router as channels_router
from fluxgate.api.admin.pricing import router as pricing_router
from fluxgate.api.middlewares import (
    TraceMiddleware,
    UnhandledErrorMiddleware,
    register_exception_handlers,
)
from fluxgate.config import get_settings
from fluxgate.core.auth.key_hasher import hash_api_key
from fluxgate.core.crypto import decrypt_secret, mask_secret
from fluxgate.storage.mysql.models import (
    ChannelModel,
    ModelPricing,
    Tenant,
    UpstreamChannel,
)
from fluxgate.storage.mysql.repositories.channels import (
    ChannelModelMapping,
    ChannelRepository,
)
from fluxgate.storage.mysql.session import close_mysql, create_mysql_engine, create_sessionmaker
from fluxgate.storage.redis.client import close_redis, create_redis_client

pytestmark = pytest.mark.integration

_MIGRATED_ONCE = False


def _ensure_migrated_head() -> None:
    global _MIGRATED_ONCE
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"alembic upgrade head failed:\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    _MIGRATED_ONCE = True


_ADMIN_TOKEN = "crud-it-admin-token-0123456789"


def _build_subrouter_test_app(
    *,
    engine: AsyncEngine,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Any,
) -> FastAPI:
    """构建挂载业务中间件与三个管理子路由（无鉴权依赖）的测试 FastAPI 实例。"""
    app = FastAPI(title="FluxGate-Task3-Integration")
    register_exception_handlers(app)
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(TraceMiddleware)

    app.state.mysql_engine = engine
    app.state.mysql_sessionmaker = session_factory
    app.state.redis = redis_client

    app.include_router(api_keys_router, prefix="/admin")
    app.include_router(channels_router, prefix="/admin")
    app.include_router(pricing_router, prefix="/admin")
    return app


@pytest.fixture
async def integration_ctx(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str]]:
    """初始化真实 MySQL 表结构、Redis 客户端、合法 Fernet 主密钥与 HTTP 测试客户端。"""
    fernet_key = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("FERNET_KEY", fernet_key)
    monkeypatch.setenv("ADMIN_BOOTSTRAP_TOKEN", _ADMIN_TOKEN)
    get_settings.cache_clear()

    _ensure_migrated_head()

    settings = get_settings()
    engine = create_mysql_engine(settings)
    session_factory = create_sessionmaker(engine)
    redis_client = create_redis_client(settings)

    async with engine.begin() as conn:
        for table_name in (
            "request_logs",
            "quota_ledgers",
            "channel_models",
            "upstream_channels",
            "api_keys",
            "model_pricings",
            "tenants",
        ):
            await conn.execute(text(f"TRUNCATE TABLE {table_name}"))
    await redis_client.flushdb()

    app = _build_subrouter_test_app(
        engine=engine,
        session_factory=session_factory,
        redis_client=redis_client,
    )

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
            headers={"Authorization": f"Bearer {_ADMIN_TOKEN}"},
        ) as ac:
            yield ac, app, session_factory, redis_client, fernet_key
    finally:
        await close_redis(redis_client)
        await close_mysql(engine)
        get_settings.cache_clear()


async def _seed_tenant(
    session_factory: async_sessionmaker[AsyncSession],
    name: str = "acme-corp",
) -> int:
    async with session_factory() as session:
        tenant = Tenant(name=name)
        session.add(tenant)
        await session.commit()
        await session.refresh(tenant)
        return tenant.id


# ============================================================================
# 1. API Key 签发、库内无明文核验、游标分页、PATCH、吊销缓存清理与 Pub/Sub、幂等与容错
# ============================================================================


async def test_api_key_lifecycle_db_no_plaintext_cursor_and_revoke_pubsub(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """完整验证签发→直接查表无明文→列表无明文/无哈希→PATCH→吊销删缓存并发 Pub/Sub→重复吊销幂等。"""
    ac, _app, session_factory, redis_client, _fernet_key = integration_ctx
    tenant_id = await _seed_tenant(session_factory)
    caplog.set_level(logging.INFO)

    future_exp = (datetime.now(UTC) + timedelta(days=15)).isoformat()
    create_resp = await ac.post(
        f"/admin/tenants/{tenant_id}/api-keys",
        json={
            "name": "primary-gateway-key",
            "rpm_limit": 120,
            "tpm_limit": 250_000,
            "expires_at": future_exp,
        },
    )
    assert create_resp.status_code == 201
    created = create_resp.json()

    raw_key: str = created["key"]
    key_id: int = created["id"]
    expected_prefix = raw_key[:8]
    expected_hash = hash_api_key(raw_key)

    assert raw_key.startswith("fg-")
    assert created["key_prefix"] == expected_prefix
    assert created["name"] == "primary-gateway-key"
    assert created["rpm_limit"] == 120
    assert created["tpm_limit"] == 250_000
    assert created["is_active"] is True
    assert "key_hash" not in created

    # 直接以原生 SQL 查询 api_keys 全列，断言库内只存前缀与 SHA-256 哈希，绝不含明文
    async with session_factory() as session:
        raw_row = (
            (
                await session.execute(
                    text("SELECT * FROM api_keys WHERE id = :id"),
                    {"id": key_id},
                )
            )
            .mappings()
            .one()
        )
        assert raw_row["key_prefix"] == expected_prefix
        assert raw_row["key_hash"] == expected_hash
        for col_name, col_val in raw_row.items():
            if col_val is not None:
                assert raw_key not in str(col_val), f"Column {col_name} leaked raw_key!"

    # 再签发 2 把 Key 测试游标分页与列表响应脱敏
    extra_raw_keys: list[str] = [raw_key]
    for idx in range(2):
        r = await ac.post(
            f"/admin/tenants/{tenant_id}/api-keys",
            json={"name": f"extra-key-{idx}", "rpm_limit": 60, "tpm_limit": 100_000},
        )
        assert r.status_code == 201
        extra_raw_keys.append(r.json()["key"])

    page1_resp = await ac.get(f"/admin/tenants/{tenant_id}/api-keys?limit=2")
    assert page1_resp.status_code == 200
    page1 = page1_resp.json()
    assert len(page1["items"]) == 2
    assert page1["has_more"] is True
    assert page1["next_cursor"] == page1["items"][-1]["id"]

    page2_resp = await ac.get(
        f"/admin/tenants/{tenant_id}/api-keys",
        params={"limit": 2, "cursor": page1["next_cursor"]},
    )
    assert page2_resp.status_code == 200
    page2 = page2_resp.json()
    assert len(page2["items"]) == 1
    assert page2["has_more"] is False
    assert page2["next_cursor"] is None

    # 列表序列化文本中永不包含任何明文或哈希
    combined_list_text = page1_resp.text + page2_resp.text
    for rk in extra_raw_keys:
        assert rk not in combined_list_text
        assert hash_api_key(rk) not in combined_list_text
    for item in [*page1["items"], *page2["items"]]:
        assert "key" not in item
        assert "key_hash" not in item

    # PATCH 修改 name / rpm_limit / tpm_limit 并清除 expires_at
    patch_resp = await ac.patch(
        f"/admin/api-keys/{key_id}",
        json={
            "name": "renamed-key",
            "rpm_limit": 300,
            "tpm_limit": 600_000,
            "expires_at": None,
        },
    )
    assert patch_resp.status_code == 200
    patched = patch_resp.json()
    assert patched["name"] == "renamed-key"
    assert patched["rpm_limit"] == 300
    assert patched["tpm_limit"] == 600_000
    assert patched["expires_at"] is None
    assert raw_key not in patch_resp.text
    assert expected_hash not in patch_resp.text

    # 预先写入 Redis auth:apikey:{hash} 并订阅 channel:cache_invalidate，验证吊销行为
    cache_key = build_apikey_cache_key(expected_hash)
    await redis_client.set(cache_key, json.dumps({"tenant_id": tenant_id}), ex=1800)
    assert await redis_client.exists(cache_key) == 1

    pubsub = redis_client.pubsub()
    await pubsub.subscribe(CACHE_INVALIDATE_CHANNEL)
    try:
        ack = await pubsub.get_message(timeout=2.0)
        assert ack is not None and ack["type"] == "subscribe"

        revoke_resp = await ac.post(f"/admin/api-keys/{key_id}/revoke")
        assert revoke_resp.status_code == 200
        revoked = revoke_resp.json()
        assert revoked["is_active"] is False
        assert raw_key not in revoke_resp.text

        # Redis 二级缓存已被删除
        assert await redis_client.exists(cache_key) == 0

        # Pub/Sub 订阅者收到失效广播消息
        pub_msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=2.0)
        assert pub_msg is not None
        assert pub_msg["channel"] == CACHE_INVALIDATE_CHANNEL
        msg_payload = json.loads(pub_msg["data"])
        assert msg_payload == {"type": "api_key", "key_hash": expected_hash}

        # 重复吊销幂等：第二次调用同样返回 HTTP 200 且 is_active=false 不报错
        second_revoke = await ac.post(f"/admin/api-keys/{key_id}/revoke")
        assert second_revoke.status_code == 200
        assert second_revoke.json()["is_active"] is False
    finally:
        await pubsub.unsubscribe(CACHE_INVALIDATE_CHANNEL)
        await pubsub.aclose()

    # 日志中不得出现任何 API Key 明文
    for rk in extra_raw_keys:
        assert rk not in caplog.text


async def test_api_key_revoke_succeeds_200_when_redis_raises(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """注入会抛异常的故障 Redis 时，吊销 API Key 仍必须落库并返回 HTTP 200（仅记录告警）。"""
    ac, app, session_factory, _redis_client, _fernet_key = integration_ctx
    tenant_id = await _seed_tenant(session_factory)

    create_resp = await ac.post(
        f"/admin/tenants/{tenant_id}/api-keys",
        json={"name": "redis-outage-key", "rpm_limit": 50, "tpm_limit": 50_000},
    )
    assert create_resp.status_code == 201
    key_id = create_resp.json()["id"]
    raw_key = create_resp.json()["key"]

    class _FailingRedis:
        async def delete(self, *_args: object, **_kwargs: object) -> int:
            raise ConnectionError("Simulated Redis cluster connection refused on DELETE")

        async def publish(self, *_args: object, **_kwargs: object) -> int:
            raise TimeoutError("Simulated Redis timeout on PUBLISH")

    app.state.redis = _FailingRedis()
    caplog.set_level(logging.WARNING)

    revoke_resp = await ac.post(f"/admin/api-keys/{key_id}/revoke")
    assert revoke_resp.status_code == 200
    assert revoke_resp.json()["is_active"] is False

    # 校验数据库内确实已更新为 is_active=False，且告警日志已记录且未泄漏明文
    async with session_factory() as session:
        db_active = await session.scalar(
            text("SELECT is_active FROM api_keys WHERE id = :id"),
            {"id": key_id},
        )
        assert bool(db_active) is False

    assert "Failed to delete Redis auth cache key" in caplog.text
    assert "Failed to publish API key invalidation message" in caplog.text
    assert raw_key not in caplog.text


# ============================================================================
# 2. 渠道 CRUD、Fernet 落库验证、全响应脱敏、模型映射事务性与唯一键测试
# ============================================================================


async def test_channel_crud_fernet_encryption_masking_and_missing_key_503(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证渠道创建→库内 Fernet 密文可解密→POST/GET/PATCH 不含明文/密文→空主密钥拒绝落库。"""
    ac, _app, session_factory, _redis_client, _fernet_key = integration_ctx
    caplog.set_level(logging.INFO)

    plain_secret_v1 = "sk-live-deepseek-secret-key-abcd1234"
    create_resp = await ac.post(
        "/admin/channels",
        json={
            "name": "deepseek-primary",
            "provider_type": "openai_compat",
            "base_url": "https://api.deepseek.com/v1///",
            "api_key": plain_secret_v1,
            "priority": 1,
            "weight": 80,
            "timeout_ms": 25_000,
        },
    )
    assert create_resp.status_code == 201
    created = create_resp.json()
    channel_id = created["id"]

    assert created["base_url"] == "https://api.deepseek.com/v1"
    assert created["api_key_masked"] == mask_secret(plain_secret_v1)
    assert created["api_key_masked"] == "****1234"
    assert "api_key" not in created
    assert "api_key_enc" not in created
    assert plain_secret_v1 not in create_resp.text

    # 直接查库验证 api_key_enc != 明文，且用 Fernet 可完整解密还原明文
    async with session_factory() as session:
        db_channel = await session.get(UpstreamChannel, channel_id)
        assert db_channel is not None
        ciphertext_v1 = db_channel.api_key_enc
        assert ciphertext_v1 != plain_secret_v1
        assert plain_secret_v1 not in ciphertext_v1
        assert decrypt_secret(ciphertext_v1) == plain_secret_v1

    assert ciphertext_v1 not in create_resp.text

    # GET 详情与 GET 列表均只含脱敏值，不含明文与密文
    get_resp = await ac.get(f"/admin/channels/{channel_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["api_key_masked"] == "****1234"
    assert plain_secret_v1 not in get_resp.text
    assert ciphertext_v1 not in get_resp.text

    list_resp = await ac.get("/admin/channels?limit=10")
    assert list_resp.status_code == 200
    assert len(list_resp.json()["items"]) == 1
    assert plain_secret_v1 not in list_resp.text
    assert ciphertext_v1 not in list_resp.text

    # PATCH 不传 api_key（软禁用 is_enabled=false）：密钥保持不变
    disable_resp = await ac.patch(
        f"/admin/channels/{channel_id}",
        json={"is_enabled": False, "weight": 50},
    )
    assert disable_resp.status_code == 200
    assert disable_resp.json()["is_enabled"] is False
    assert disable_resp.json()["weight"] == 50
    assert disable_resp.json()["api_key_masked"] == "****1234"
    assert plain_secret_v1 not in disable_resp.text
    assert ciphertext_v1 not in disable_resp.text

    # PATCH 轮换短密钥（长度 < 8，脱敏应仅返回 ****）
    plain_secret_v2 = "short77"
    rotate_resp = await ac.patch(
        f"/admin/channels/{channel_id}",
        json={"api_key": plain_secret_v2, "is_enabled": True},
    )
    assert rotate_resp.status_code == 200
    assert rotate_resp.json()["api_key_masked"] == "****"
    assert plain_secret_v2 not in rotate_resp.text

    async with session_factory() as session:
        rotated_channel = await session.get(UpstreamChannel, channel_id)
        assert rotated_channel is not None
        assert rotated_channel.api_key_enc != ciphertext_v1
        assert rotated_channel.api_key_enc != plain_secret_v2
        assert decrypt_secret(rotated_channel.api_key_enc) == plain_secret_v2
        assert rotated_channel.api_key_enc not in rotate_resp.text

    # 不提供物理删除端点（DELETE 返回 405）
    del_resp = await ac.delete(f"/admin/channels/{channel_id}")
    assert del_resp.status_code == 405

    # 日志中不得出现任何渠道上游明文密钥
    assert plain_secret_v1 not in caplog.text
    assert plain_secret_v2 not in caplog.text

    # 主密钥为空时创建渠道：绝不静默明文存储，返回 503 service_unavailable
    monkeypatch.setenv("FERNET_KEY", "")
    get_settings.cache_clear()
    unconfigured_secret = "sk-must-never-be-saved-plaintext"
    no_key_resp = await ac.post(
        "/admin/channels",
        json={
            "name": "should-fail-503",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": unconfigured_secret,
        },
    )
    assert no_key_resp.status_code == 503
    assert no_key_resp.json()["error"]["type"] == "service_unavailable"
    assert unconfigured_secret not in no_key_resp.text

    async with session_factory() as session:
        total_channels = (await session.scalar(text("SELECT COUNT(*) FROM upstream_channels"))) or 0
        assert int(total_channels) == 1


async def test_channel_models_replacement_atomicity_and_unique_constraint(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证渠道模型整体替换、唯一键 (channel_id, logical_model) 与中途失败时旧映射不丢。"""
    ac, _app, session_factory, _redis_client, _fernet_key = integration_ctx

    ch_resp = await ac.post(
        "/admin/channels",
        json={
            "name": "router-channel-a",
            "provider_type": "openai_compat",
            "base_url": "https://api.openai.com/v1",
            "api_key": "sk-channel-a-secret-0001",
        },
    )
    assert ch_resp.status_code == 201
    channel_id = ch_resp.json()["id"]

    # 1) 初次写入两条模型映射
    put1 = await ac.put(
        f"/admin/channels/{channel_id}/models",
        json=[
            {"logical_model": "gpt-4o", "upstream_model": "gpt-4o-2024-08-06"},
            {"logical_model": "gpt-4o-mini", "upstream_model": "gpt-4o-mini-2024-07-18"},
        ],
    )
    assert put1.status_code == 200
    assert [(m["logical_model"], m["upstream_model"]) for m in put1.json()] == [
        ("gpt-4o", "gpt-4o-2024-08-06"),
        ("gpt-4o-mini", "gpt-4o-mini-2024-07-18"),
    ]

    # 2) 正常整体替换：旧映射被删，新映射生效
    put2 = await ac.put(
        f"/admin/channels/{channel_id}/models",
        json=[
            {"logical_model": "deepseek-chat", "upstream_model": "deepseek-v3"},
            {"logical_model": "qwen-plus", "upstream_model": "qwen-plus-latest"},
        ],
    )
    assert put2.status_code == 200

    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(ChannelModel)
                .where(ChannelModel.channel_id == channel_id)
                .order_by(ChannelModel.logical_model.asc())
            )
        ).all()
        assert [(r.logical_model, r.upstream_model) for r in rows] == [
            ("deepseek-chat", "deepseek-v3"),
            ("qwen-plus", "qwen-plus-latest"),
        ]

    # 3) 验证数据库唯一键 uk_channel_logical_model (channel_id, logical_model) 暨仓储层事务回滚：
    #    绕过 HTTP Schema 校验向 replace_models 传入重复 logical_model，使得先执行 DELETE，
    #    随后 INSERT 撞击 MySQL 唯一索引抛出 IntegrityError；回滚后原 2 条映射必须完好无损。
    async with session_factory() as session:
        repo = ChannelRepository(session)
        with pytest.raises(IntegrityError):
            await repo.replace_models(
                channel_id,
                [
                    ChannelModelMapping(logical_model="claude-sonnet", upstream_model="sonnet-v1"),
                    ChannelModelMapping(logical_model="claude-sonnet", upstream_model="sonnet-v2"),
                ],
            )
        await session.rollback()

    async with session_factory() as session:
        preserved = (
            await session.scalars(
                select(ChannelModel)
                .where(ChannelModel.channel_id == channel_id)
                .order_by(ChannelModel.logical_model.asc())
            )
        ).all()
        assert [(r.logical_model, r.upstream_model) for r in preserved] == [
            ("deepseek-chat", "deepseek-v3"),
            ("qwen-plus", "qwen-plus-latest"),
        ]

    # 4) 验证 HTTP 端点级事务回滚：在 DELETE flush 成功后、INSERT flush 时注入运行时故障，
    #    断言 get_db_session 自动回滚，旧映射仍一条不少。
    original_replace = ChannelRepository.replace_models

    async def _crash_after_delete(
        self: ChannelRepository,
        cid: int,
        mappings: Any,
    ) -> list[ChannelModel]:
        _ = mappings
        await self.get_for_update(cid)
        await self.session.execute(
            text("DELETE FROM channel_models WHERE channel_id = :cid"),
            {"cid": cid},
        )
        await self.session.flush()
        # 确认当前未提交事务内旧记录确实已被删除
        in_tx_cnt = await self.session.scalar(
            text("SELECT COUNT(*) FROM channel_models WHERE channel_id = :cid"),
            {"cid": cid},
        )
        assert int(in_tx_cnt or 0) == 0
        raise RuntimeError("Simulated mid-replacement crash after DELETE")

    monkeypatch.setattr(ChannelRepository, "replace_models", _crash_after_delete)
    crash_resp = await ac.put(
        f"/admin/channels/{channel_id}/models",
        json=[{"logical_model": "new-model", "upstream_model": "new-upstream"}],
    )
    assert crash_resp.status_code == 500
    monkeypatch.setattr(ChannelRepository, "replace_models", original_replace)

    async with session_factory() as session:
        after_crash = (
            await session.scalars(
                select(ChannelModel)
                .where(ChannelModel.channel_id == channel_id)
                .order_by(ChannelModel.logical_model.asc())
            )
        ).all()
        assert [(r.logical_model, r.upstream_model) for r in after_crash] == [
            ("deepseek-chat", "deepseek-v3"),
            ("qwen-plus", "qwen-plus-latest"),
        ]


# ============================================================================
# 3. 定价 Upsert（ON DUPLICATE KEY UPDATE）与游标分页查询测试
# ============================================================================


async def test_pricing_upsert_updates_same_row_and_cursor_pagination(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
) -> None:
    """验证 PUT /pricings/{model_name} 连续 upsert 两次落在同一主键行且单价被更新，并验证分页。"""
    ac, _app, session_factory, _redis_client, _fernet_key = integration_ctx

    r1 = await ac.put(
        "/admin/pricings/gpt-4o",
        json={
            "input_micros_per_1m": 2_500_000,
            "output_micros_per_1m": 10_000_000,
            "default_max_tokens": 4096,
        },
    )
    assert r1.status_code == 200
    first = r1.json()
    assert first["model_name"] == "gpt-4o"
    assert first["input_micros_per_1m"] == 2_500_000
    assert first["output_micros_per_1m"] == 10_000_000
    assert first["default_max_tokens"] == 4096

    r2 = await ac.put(
        "/admin/pricings/gpt-4o",
        json={
            "input_micros_per_1m": 1_250_000,
            "output_micros_per_1m": 5_000_000,
            "default_max_tokens": 8192,
        },
    )
    assert r2.status_code == 200
    second = r2.json()

    # 同一行更新：id 与 created_at 不变，单价与 default_max_tokens 更新
    assert second["id"] == first["id"]
    assert second["created_at"] == first["created_at"]
    assert second["input_micros_per_1m"] == 1_250_000
    assert second["output_micros_per_1m"] == 5_000_000
    assert second["default_max_tokens"] == 8192

    async with session_factory() as session:
        count = await session.scalar(
            select(ModelPricing.id).where(ModelPricing.model_name == "gpt-4o")
        )
        assert count == first["id"]
        total = await session.scalar(text("SELECT COUNT(*) FROM model_pricings"))
        assert int(total or 0) == 1

    get_one = await ac.get("/admin/pricings/gpt-4o")
    assert get_one.status_code == 200
    assert get_one.json()["output_micros_per_1m"] == 5_000_000

    # 插入更多定价验证 GET /pricings 游标分页
    for model_idx in range(3):
        resp = await ac.put(
            f"/admin/pricings/qwen-model-{model_idx}",
            json={
                "input_micros_per_1m": 500_000 * model_idx,
                "output_micros_per_1m": 1_000_000 * model_idx,
                "default_max_tokens": 2048,
            },
        )
        assert resp.status_code == 200

    p1 = await ac.get("/admin/pricings?limit=2")
    assert p1.status_code == 200
    assert len(p1.json()["items"]) == 2
    assert p1.json()["has_more"] is True

    p2 = await ac.get("/admin/pricings", params={"limit": 2, "cursor": p1.json()["next_cursor"]})
    assert p2.status_code == 200
    assert len(p2.json()["items"]) == 2
    assert p2.json()["has_more"] is False
    assert p2.json()["next_cursor"] is None


# ============================================================================
# 4. 各端点 404 与 422 异常分支全景验证
# ============================================================================


async def test_all_endpoints_404_and_422_branches(
    integration_ctx: tuple[
        httpx.AsyncClient, FastAPI, async_sessionmaker[AsyncSession], Redis, str
    ],
) -> None:
    """全面覆盖 API Keys、Channels、Pricing 各端点的 404 NotFound 与 422 校验错误分支。"""
    ac, _app, session_factory, _redis_client, _fernet_key = integration_ctx
    tenant_id = await _seed_tenant(session_factory)

    # --- 404 分支 ---
    r_404_cases = [
        await ac.post(
            "/admin/tenants/999999/api-keys",
            json={"name": "k", "rpm_limit": 10, "tpm_limit": 100},
        ),
        await ac.get("/admin/tenants/999999/api-keys"),
        await ac.patch("/admin/api-keys/999999", json={"name": "new-name"}),
        await ac.post("/admin/api-keys/999999/revoke"),
        await ac.get("/admin/channels/999999"),
        await ac.patch("/admin/channels/999999", json={"is_enabled": False}),
        await ac.put(
            "/admin/channels/999999/models",
            json=[{"logical_model": "gpt-4o", "upstream_model": "gpt-4o"}],
        ),
        await ac.get("/admin/pricings/non-existent-model"),
    ]
    for resp in r_404_cases:
        assert resp.status_code == 404, resp.text
        err = resp.json()["error"]
        assert err["type"] == "not_found_error"
        assert err["code"] == "not_found"

    # 创建一个合法渠道供后续 422 测试使用
    ch = await ac.post(
        "/admin/channels",
        json={
            "name": "valid-ch",
            "provider_type": "mock",
            "base_url": "http://127.0.0.1:18001",
            "api_key": "sk-valid-12345678",
        },
    )
    assert ch.status_code == 201
    channel_id = ch.json()["id"]

    # --- 422 分支 ---
    past_utc = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    r_422_cases = [
        # API Key: 过期时间为过去、非正整数 rpm_limit
        await ac.post(
            f"/admin/tenants/{tenant_id}/api-keys",
            json={"name": "k", "rpm_limit": 10, "tpm_limit": 100, "expires_at": past_utc},
        ),
        await ac.post(
            f"/admin/tenants/{tenant_id}/api-keys",
            json={"name": "k", "rpm_limit": 0, "tpm_limit": 100},
        ),
        # Channel: 非法 URL / weight < 1 / provider_type 非枚举
        await ac.post(
            "/admin/channels",
            json={
                "name": "bad-url",
                "provider_type": "mock",
                "base_url": "ftp://example.com",
                "api_key": "sk-12345678",
            },
        ),
        await ac.post(
            "/admin/channels",
            json={
                "name": "bad-weight",
                "provider_type": "mock",
                "base_url": "http://127.0.0.1:8001",
                "api_key": "sk-12345678",
                "weight": 0,
            },
        ),
        # PUT /channels/{id}/models: 请求体内 logical_model 重复（含大小写不敏感重复）
        await ac.put(
            f"/admin/channels/{channel_id}/models",
            json=[
                {"logical_model": "gpt-4o", "upstream_model": "u1"},
                {"logical_model": "GPT-4O", "upstream_model": "u2"},
            ],
        ),
        # Pricing: 非法 model_name 字符集、布尔值、浮点值、超范围 default_max_tokens
        await ac.put(
            "/admin/pricings/bad model!",
            json={
                "input_micros_per_1m": 100,
                "output_micros_per_1m": 200,
                "default_max_tokens": 4096,
            },
        ),
        await ac.put(
            "/admin/pricings/gpt-4o",
            json={
                "input_micros_per_1m": True,
                "output_micros_per_1m": 200,
                "default_max_tokens": 4096,
            },
        ),
        await ac.put(
            "/admin/pricings/gpt-4o",
            json={
                "input_micros_per_1m": 100.0,
                "output_micros_per_1m": 200,
                "default_max_tokens": 4096,
            },
        ),
        await ac.put(
            "/admin/pricings/gpt-4o",
            json={
                "input_micros_per_1m": 100,
                "output_micros_per_1m": 200,
                "default_max_tokens": 0,
            },
        ),
        # 分页参数非法
        await ac.get("/admin/pricings?limit=0"),
        await ac.get("/admin/channels?cursor=0"),
    ]
    for resp in r_422_cases:
        assert resp.status_code == 422, resp.text
        err = resp.json()["error"]
        assert err["type"] == "invalid_request_error"
        assert err["code"] == "validation_error"
