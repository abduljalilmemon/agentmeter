"""Limits the caller can't raise: ``budgets.max_run_usd`` caps what X-AM-Run-Budget may
ask for, and ``budgets.global_daily_usd`` is one daily budget every call counts against,
whatever its headers."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime

import httpx
import pytest
import redis
import redis.asyncio as aredis
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.budget import BudgetClient, global_key, run_key
from app.identity import Identity
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_reservations import expire_now

REQUEST = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
NOW = datetime(2026, 12, 20, 23, 59, 30, tzinfo=UTC)


def ident(run: str = "r1", budget: int | None = None, agent: str | None = None) -> Identity:
    return Identity(run, agent, None, budget, run_id_generated=False)


def levels(budgets: dict, identity: Identity, now: datetime = NOW):
    # The client never connects: levels() only reads the settings.
    client = BudgetClient(aredis.from_url(TEST_REDIS_URL), make_settings(budgets=budgets))
    return client.levels(identity, now)


def proxy(**budgets: object) -> TestClient:
    app = create_app(
        make_settings(budgets=budgets), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


# --- configuration


def test_both_are_off_by_default() -> None:
    budgets = make_settings().budgets
    assert (budgets.max_run, budgets.global_daily) == (None, None)


def test_they_are_read_in_dollars() -> None:
    budgets = make_settings(budgets={"max_run_usd": 5, "global_daily_usd": "250.5"}).budgets
    assert (budgets.max_run, budgets.global_daily) == (5_000_000, 250_500_000)


@pytest.mark.parametrize("name", ["max_run_usd", "global_daily_usd"])
def test_zero_is_refused(name: str) -> None:
    # default_run_usd 0 is allowed, so a zero cap fails on its own rule, not the next one.
    with pytest.raises(ValidationError, match="greater than 0"):
        make_settings(budgets={"default_run_usd": 0, name: 0})


def test_the_default_run_budget_must_fit_under_the_cap() -> None:
    with pytest.raises(ValidationError, match="must not exceed"):
        make_settings(budgets={"default_run_usd": "1.000001", "max_run_usd": 1})
    make_settings(budgets={"default_run_usd": 1, "max_run_usd": 1})  # equal is fine


# --- max_run_usd


@pytest.mark.parametrize(
    ("asked", "cap", "limit"),
    [
        (10_000_000, "5", 5_000_000),  # above the cap: lowered to it
        (5_000_000, "5", 5_000_000),
        (250_000, "5", 250_000),  # below: kept
        (10_000_000, None, 10_000_000),  # no cap
        (None, "5", 500_000),  # no header: default_run_usd
    ],
)
def test_the_run_limit_is_capped(asked, cap, limit) -> None:
    budgets = {} if cap is None else {"max_run_usd": cap}
    (run,) = levels(budgets, ident(budget=asked))
    assert (run.name, run.limit) == ("run", limit)


def test_a_large_header_gets_only_the_cap_through_the_proxy(redis_db: redis.Redis) -> None:
    headers = {"X-AM-Run-Id": "greedy", "X-AM-Run-Budget": "1000"}
    with proxy(max_run_usd="0.0007", default_run_usd="0.0007") as c:
        statuses = [
            c.post("/v1/chat/completions", json=REQUEST, headers=headers).status_code
            for _ in range(8)
        ]
        resp = c.post("/v1/chat/completions", json=REQUEST, headers=headers)
    # 700 µUSD: 7 calls fit (616 estimate, 14 each), as in test_budget_proxy.
    assert statuses == [200] * 7 + [429]
    error = resp.json()["error"]
    assert (error["level"], error["limit_usd"]) == ("run", pytest.approx(0.0007))
    assert int(redis_db.hget(run_key("greedy"), "limit")) == 700


# --- global_daily_usd


def test_every_call_gets_the_global_level() -> None:
    budgets = {
        "global_daily_usd": 100,
        "agents": {"bot": {"daily_usd": 5}},
    }
    for identity in (ident(), ident(agent="bot"), ident(agent="unknown")):
        names = [lv.name for lv in levels(budgets, identity)]
        assert names[0] == "run" and names[-1] == "global"
    (*_, everyone) = levels(budgets, ident())
    assert everyone.key == global_key(NOW) == "am:b:global:20261220"
    assert everyone.limit == 100_000_000
    assert everyone.fixed_limit is False  # a config change applies right away
    # Kept until two days after the UTC day ends, like an agent's daily budget.
    assert everyone.expire_at == int(datetime(2026, 12, 23, tzinfo=UTC).timestamp())


def test_no_global_level_when_off() -> None:
    assert [lv.name for lv in levels({}, ident())] == ["run"]


def test_the_global_budget_is_per_utc_day() -> None:
    budgets = {"global_daily_usd": 1}
    later = datetime(2026, 12, 21, 0, 0, 1, tzinfo=UTC)
    assert levels(budgets, ident(), later)[-1].key == "am:b:global:20261221"


def test_new_run_ids_dont_escape_it(redis_db: redis.Redis) -> None:
    # A caller that starts a fresh run for every call, with a big budget and no agent,
    # still stops at the global budget: 700 µUSD fits 7 calls.
    with proxy(global_daily_usd="0.0007") as c:
        statuses = []
        for i in range(9):
            headers = {"X-AM-Run-Id": f"fresh-{i}", "X-AM-Run-Budget": "100"}
            resp = c.post("/v1/chat/completions", json=REQUEST, headers=headers)
            statuses.append(resp.status_code)
    assert statuses == [200] * 7 + [429] * 2
    error = resp.json()["error"]
    assert (error["reason"], error["level"]) == ("budget", "global")
    assert error["limit_usd"] == pytest.approx(0.0007)
    (key,) = redis_db.keys("am:b:global:*")
    assert redis_db.hgetall(key) == {"limit": "700", "spent": "98", "reserved": "0"}


def test_it_fires_threshold_alerts(redis_db: redis.Redis) -> None:
    # 100 µUSD, and max_tokens 20 so each call's estimate (14) fits. Calls cost 14 each:
    # the 4th crosses 50%, the 6th 75%, the 7th 90%.
    body = {**REQUEST, "max_tokens": 20}
    with proxy(global_daily_usd="0.0001") as c:
        for i in range(7):
            headers = {"X-AM-Run-Id": f"a-{i}", "X-AM-Run-Budget": "100"}
            assert c.post("/v1/chat/completions", json=body, headers=headers).status_code == 200
    crossed = [
        (f["level"], f["threshold_bp"])
        for _, f in redis_db.xrange("am:events")
        if f["type"] == "threshold_crossed"
    ]
    assert crossed == [("global", "5000"), ("global", "7500"), ("global", "9000")]


@pytest.fixture
async def budget(redis_db: redis.Redis) -> AsyncIterator[BudgetClient]:
    settings = make_settings(budgets={"global_daily_usd": "0.001"})
    client = BudgetClient(aredis.from_url(TEST_REDIS_URL, decode_responses=True), settings)
    yield client
    await client._redis.aclose()


async def test_a_swept_call_is_charged_to_it_by_name(budget, redis_db: redis.Redis) -> None:
    resv = await budget.reserve(ident(), 950)
    expire_now(redis_db, resv)
    await budget.sweep()
    everyone = resv.levels[-1]
    assert redis_db.hget(everyone.key, "spent") == "950"
    levels_alerted = {
        f["level"] for _, f in redis_db.xrange("am:events") if f["type"] == "threshold_crossed"
    }
    assert "global" in levels_alerted and "?" not in levels_alerted


# --- the admin budgets list


def test_admin_budgets_shows_the_global_budget(redis_db: redis.Redis) -> None:
    headers = {"Authorization": "Bearer tok"}
    settings = make_settings(budgets={"global_daily_usd": 50}, admin_token="tok")
    app = create_app(settings, upstream_transport=httpx.ASGITransport(app=mock_app))
    with TestClient(app) as c:
        c.post("/v1/chat/completions", json=REQUEST, headers={"X-AM-Run-Id": "r1"})
        body = c.get("/admin/budgets", headers=headers).json()
    assert body["global"] == {
        "global": "all calls",
        "limit_micro": 50_000_000,
        "spent_micro": 14,
        "reserved_micro": 0,
    }


def test_admin_budgets_global_is_null_when_off(redis_db: redis.Redis) -> None:
    app = create_app(
        make_settings(admin_token="tok"), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    with TestClient(app) as c:
        body = c.get("/admin/budgets", headers={"Authorization": "Bearer tok"}).json()
    assert body["global"] is None
