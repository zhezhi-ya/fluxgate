"""渠道选择与 /v1/models 集成测试（真实 MySQL；大小写敏感依赖 utf8mb4_bin 排序规则）。"""

import random
from collections import Counter
from typing import Any

import pytest
from dp_gateway import Gateway, chat_body
from dp_gateway import gateway as gateway
from sqlalchemy import event
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from dataplane_support import seed_api_key, seed_channel, seed_tenant
from fluxgate.core.router import list_available_models, select_channel
from fluxgate.errors import NotFoundError
from fluxgate.storage.mysql.session import create_mysql_engine, create_sessionmaker

pytestmark = pytest.mark.integration


async def _sessions(gw: Gateway) -> tuple[Any, async_sessionmaker[AsyncSession]]:
    engine = create_mysql_engine(gw.settings)
    return engine, create_sessionmaker(engine)


async def test_priority_number_wins_and_disabled_channels_are_ignored(gateway: Gateway) -> None:
    s = gateway.settings
    low = await seed_channel(s, base_url="http://a:1", priority=1, weight=100, name="low")
    await seed_channel(s, base_url="http://b:1", priority=0, weight=1, is_enabled=False, name="off")
    await seed_channel(s, base_url="http://c:1", priority=5, weight=10_000, name="late")
    engine, factory = await _sessions(gateway)
    try:
        async with factory() as session:
            for _ in range(20):
                selection = await select_channel(session, "gpt-x")
                assert selection.channel.id == low
                assert selection.upstream_model == "mock-gpt-x"
    finally:
        await engine.dispose()


async def test_weighted_choice_within_the_best_priority_group_uses_injected_rng(
    gateway: Gateway,
) -> None:
    s = gateway.settings
    light = await seed_channel(s, base_url="http://a:1", priority=2, weight=100, name="light")
    heavy = await seed_channel(s, base_url="http://b:1", priority=2, weight=300, name="heavy")
    await seed_channel(s, base_url="http://c:1", priority=3, weight=100_000, name="other-group")
    engine, factory = await _sessions(gateway)
    try:
        async with factory() as session:
            rng = random.Random(42)
            counts = Counter(
                [(await select_channel(session, "gpt-x", rng=rng)).channel.id for _ in range(600)]
            )
            assert set(counts) == {light, heavy}
            assert counts[heavy] / 600 == pytest.approx(0.75, abs=0.06)

            class Fixed:
                def __init__(self, value: float) -> None:
                    self.value = value

                def random(self) -> float:
                    return self.value

            assert (await select_channel(session, "gpt-x", rng=Fixed(0.0))).channel.id == light
            assert (await select_channel(session, "gpt-x", rng=Fixed(0.999))).channel.id == heavy
    finally:
        await engine.dispose()


async def test_select_channel_runs_exactly_one_query(gateway: Gateway) -> None:
    s = gateway.settings
    for index in range(5):
        await seed_channel(
            s, base_url=f"http://h{index}:1", priority=0, weight=10, name=f"n{index}"
        )
    engine, factory = await _sessions(gateway)
    statements: list[str] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def _count(conn: Connection, cursor: Any, statement: str, *_: Any) -> None:
        statements.append(statement)

    try:
        async with factory() as session:
            await select_channel(session, "gpt-x", rng=random.Random(1))
        assert len(statements) == 1, statements  # 一次 JOIN 取全部候选，无 N+1
    finally:
        await engine.dispose()


async def test_no_mapping_or_only_disabled_channels_is_model_not_found(gateway: Gateway) -> None:
    s = gateway.settings
    await seed_channel(s, base_url="http://a:1", mappings=[("other", "o")])
    await seed_channel(s, base_url="http://b:1", is_enabled=False, name="off")
    engine, factory = await _sessions(gateway)
    try:
        async with factory() as session:
            with pytest.raises(NotFoundError) as info:
                await select_channel(session, "gpt-x")
        assert info.value.status_code == 404 and info.value.code == "model_not_found"
    finally:
        await engine.dispose()

    tenant = await seed_tenant(s)
    key = await seed_api_key(s, tenant)
    resp = await gateway.client.post(
        "/v1/chat/completions",
        json=chat_body("gpt-x"),
        headers={"Authorization": f"Bearer {key.raw}"},
    )
    assert resp.status_code == 404
    error = resp.json()["error"]
    assert error["code"] == "model_not_found" and error["param"] == "model"
    assert set(error) == {"message", "type", "code", "param"}


async def test_logical_model_names_are_case_sensitive(gateway: Gateway) -> None:
    s = gateway.settings
    await seed_channel(s, base_url="http://a:1", mappings=[("GPT-X", "up")])
    engine, factory = await _sessions(gateway)
    try:
        async with factory() as session:
            assert (await select_channel(session, "GPT-X")).upstream_model == "up"
            for variant in ("gpt-x", "Gpt-X", "GPT-x"):
                with pytest.raises(NotFoundError):
                    await select_channel(session, variant)
    finally:
        await engine.dispose()


async def test_v1_models_lists_enabled_logical_models_sorted_and_distinct(
    gateway: Gateway,
) -> None:
    s = gateway.settings
    await seed_channel(
        s,
        base_url="http://a:1",
        mappings=[("beta", "b1"), ("alpha", "a1"), ("Zeta", "z1")],
        name="a",
    )
    await seed_channel(
        s, base_url="http://b:1", mappings=[("beta", "b2"), ("gamma", "g1")], name="b"
    )
    await seed_channel(
        s, base_url="http://c:1", mappings=[("hidden", "h")], is_enabled=False, name="off"
    )
    tenant = await seed_tenant(s)
    key = await seed_api_key(s, tenant)
    resp = await gateway.client.get("/v1/models", headers={"Authorization": f"Bearer {key.raw}"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["object"] == "list"
    ids = [item["id"] for item in body["data"]]
    assert ids == ["Zeta", "alpha", "beta", "gamma"]  # 二进制序升序（大写在前）、去重、不含禁用渠道
    for item in body["data"]:
        assert set(item) == {"id", "object", "created", "owned_by"}
        assert item["object"] == "model" and item["owned_by"] == "fluxgate"
        assert isinstance(item["created"], int) and item["created"] > 1_600_000_000

    engine, factory = await _sessions(gateway)
    try:
        async with factory() as session:
            assert [name for name, _ in await list_available_models(session)] == ids
    finally:
        await engine.dispose()
