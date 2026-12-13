"""Early warning: alerts.committed_thresholds fire on spent + reserved (money spent plus
money held by calls in progress), once per level and threshold."""

import asyncio
from collections.abc import AsyncIterator

import pytest
import redis
import redis.asyncio as aredis

from app.budget import BudgetClient, Rejection, Reservation, run_key
from app.config import Settings
from app.events import alert_text
from app.identity import Identity
from tests.conftest import TEST_REDIS_URL, make_settings

BUDGETS = {
    "default_run_usd": "0.001",  # 1_000 micro
    "agents": {"bot": {"daily_usd": "0.004"}},  # 4_000 micro
}
ALERTS = {"committed_thresholds": [0.5, 0.9]}


def ident(run: str = "r1", budget: int | None = None) -> Identity:
    return Identity(run, "bot", None, budget, run_id_generated=False)


def committed(r: redis.Redis) -> list[tuple[str, str, str]]:
    return [
        (f["level"], f["threshold_bp"], f["committed"])
        for _, f in r.xrange("am:events")
        if f["type"] == "threshold_committed"
    ]


@pytest.fixture
async def budget(redis_db: redis.Redis) -> AsyncIterator[BudgetClient]:
    client = BudgetClient(
        aredis.from_url(TEST_REDIS_URL), make_settings(budgets=BUDGETS, alerts=ALERTS)
    )
    yield client
    await client._redis.aclose()


async def test_money_on_hold_counts_towards_the_warning(budget, redis_db) -> None:
    assert isinstance(await budget.reserve(ident(), 600), Reservation)
    assert committed(redis_db) == [("run", "5000", "600")]  # nothing spent yet
    assert isinstance(await budget.reserve(ident(), 350), Reservation)
    assert committed(redis_db) == [("run", "5000", "600"), ("run", "9000", "950")]
    assert redis_db.exists("am:alert:committed:run:r1:5000", "am:alert:committed:run:r1:9000")
    assert not redis_db.xrange("am:events")[0][1]["type"] == "threshold_crossed"


async def test_each_threshold_fires_once(budget, redis_db) -> None:
    first = await budget.reserve(ident(), 600)
    await budget.settle(first, 10)  # most of it released again
    second = await budget.reserve(ident(), 600)  # committed back above 50%
    assert isinstance(second, Reservation)
    assert committed(redis_db) == [("run", "5000", "600")]


async def test_every_level_is_checked(budget, redis_db) -> None:
    for run in ("a", "b", "c"):
        assert isinstance(await budget.reserve(ident(run), 700), Reservation)
    # Each run is 70% committed (50% fires); the agent's day reaches 2_100 of 4_000 (50%).
    assert sorted(committed(redis_db)) == [
        ("agent", "5000", "2100"),
        ("run", "5000", "700"),
        ("run", "5000", "700"),
        ("run", "5000", "700"),
    ]


async def test_a_refused_reservation_warns_nothing(budget, redis_db) -> None:
    assert isinstance(await budget.reserve(ident(), 1_200), Rejection)
    assert committed(redis_db) == []


async def test_off_by_default(redis_db) -> None:
    client = BudgetClient(aredis.from_url(TEST_REDIS_URL), make_settings(budgets=BUDGETS))
    try:
        await client.reserve(ident(), 950)
        assert committed(redis_db) == []
        assert not redis_db.keys("am:alert:committed:*")
    finally:
        await client._redis.aclose()


async def test_fires_once_under_concurrent_reservations(budget, redis_db) -> None:
    results = await asyncio.gather(*(budget.reserve(ident(budget=10_000), 100) for _ in range(40)))
    assert all(isinstance(r, Reservation) for r in results)
    levels = [(level, bp) for level, bp, _ in committed(redis_db)]
    # 40 x 100 fills the agent's 4_000 day; the 10_000 run is only 40% committed.
    assert sorted(levels) == [("agent", "5000"), ("agent", "9000")]
    assert redis_db.hget(run_key("r1"), "reserved") == "4000"


def test_the_thresholds_must_increase() -> None:
    with pytest.raises(ValueError, match="strictly increasing"):
        Settings(alerts={"committed_thresholds": [0.9, 0.5]})
    assert Settings(alerts={"committed_thresholds": [0.8]}).alerts.committed_bps == [8_000]


def test_the_alert_text() -> None:
    text = alert_text(
        {
            "type": "threshold_committed",
            "level": "run",
            "key": "am:b:run:r1",
            "threshold_bp": "9000",
            "committed": "950",
            "limit": "1000",
            "run": "r1",
            "agent": "bot",
            "team": "",
        }
    )
    assert text.startswith(":hourglass: AgentMeter: run budget `run:r1` is 90% committed")
    assert "spent plus calls in progress $0.00095 of $0.001" in text
