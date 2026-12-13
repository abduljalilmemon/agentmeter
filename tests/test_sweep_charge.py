"""A reservation that expires without a settle is charged its estimate (sweep.lua), and a
settle that arrives later corrects it to the actual cost (settle.lua)."""

import logging
from collections.abc import AsyncIterator

import pytest
import redis
import redis.asyncio as aredis

from app.budget import BudgetClient, Reservation, SettleResult, run_key, spend_added
from app.identity import Identity
from app.metrics import ProxyMetrics
from app.report import run_report
from app.sweeper import sweep_once
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_reservations import BUDGETS, expire_now, fields


def ident(run: str = "r1") -> Identity:
    return Identity(run, "bot", "core", None, run_id_generated=False)


@pytest.fixture
async def budget(redis_db: redis.Redis) -> AsyncIterator[BudgetClient]:
    client = BudgetClient(aredis.from_url(TEST_REDIS_URL), make_settings(budgets=BUDGETS))
    yield client
    await client._redis.aclose()


def events(r: redis.Redis, kind: str) -> list[dict]:
    return [f for _, f in r.xrange("am:events") if f["type"] == kind]


async def test_a_charged_estimate_fires_the_alerts_it_crosses(budget, redis_db) -> None:
    resv = await budget.reserve(ident(), 950)  # 95% of the 1_000 run budget
    expire_now(redis_db, resv)
    await budget.sweep()
    crossed = [(e["level"], e["threshold_bp"]) for e in events(redis_db, "threshold_crossed")]
    assert crossed == [("run", "5000"), ("run", "7500"), ("run", "9000")]
    assert redis_db.get("am:alert:run:r1:9000") == "1"
    assert all(e["run"] == "r1" for e in events(redis_db, "threshold_crossed"))
    # The late settle (cheaper than estimated) doesn't fire them a second time.
    assert await budget.settle(resv, 10) is SettleResult.SWEPT
    assert len(events(redis_db, "threshold_crossed")) == 3


async def test_the_run_report_counts_a_swept_call_once(budget, redis_db) -> None:
    resv = await budget.reserve(ident(), 300)
    expire_now(redis_db, resv)
    await budget.sweep()
    report = await run_report(budget._redis, "r1")
    assert (report["calls"], report["cost_micro"], report["estimate_micro"]) == (1, 300, 300)
    assert report["spent_micro"] == 300

    await budget.settle(
        resv,
        14,
        {"prompt_tokens": 10, "completion_tokens": 20, "estimate_micro": 300, "how": "usage"},
    )
    report = await run_report(budget._redis, "r1")
    assert (report["calls"], report["cost_micro"], report["estimate_micro"]) == (1, 14, 300)
    assert report["tokens"] == {"prompt": 10, "completion": 20, "total": 30, "cached": 0}
    assert report["spent_micro"] == report["cost_micro"] == 14
    # call_settled events add up to spent, as they do for every other call.
    assert sum(int(e["cost_micro"]) for e in events(redis_db, "call_settled")) == 14


async def test_the_sweeper_counts_the_spend_and_warns(
    budget, redis_db, caplog: pytest.LogCaptureFixture
) -> None:
    for run in ("a", "b"):
        expire_now(redis_db, await budget.reserve(ident(run), 100))
    metrics = ProxyMetrics()
    with caplog.at_level(logging.WARNING, logger="agentmeter"):
        assert await sweep_once(budget, metrics=metrics) == 2
    assert metrics.registry.get_sample_value(
        "am_spend_usd_total", {"agent": "bot", "team": "core"}
    ) == pytest.approx(200e-6)
    assert "charged the estimate of 2 call(s) that never settled: 200 micro-USD" in caplog.text


def test_the_metric_counts_a_late_settle_only_above_the_estimate() -> None:
    resv = Reservation("x", 100, (), "r1")
    assert spend_added(SettleResult.SWEPT, 40, resv) == 0  # the sweep counted 100
    assert spend_added(SettleResult.SWEPT, 130, resv) == 30
    assert spend_added(SettleResult.RELEASED, 40, resv) == 40
    assert spend_added(SettleResult.GONE, 40, resv) == 40
    assert spend_added(SettleResult.DUPLICATE, 40, resv) == 0


async def test_a_call_is_attributed_from_its_reservation(budget, redis_db) -> None:
    # bot:v2 has no budget of its own, so no level key names it: the hash does.
    who = Identity("job:7:retry", "bot:v2", "core", None, run_id_generated=False)
    expire_now(redis_db, await budget.reserve(who, 100))
    result = await budget.sweep()
    assert result.charged == (("bot:v2", "core", 100),)
    (event,) = events(redis_db, "call_settled")
    assert (event["run"], event["agent"], event["team"]) == ("job:7:retry", "bot:v2", "core")
    assert fields(redis_db, run_key("job:7:retry"))["spent"] == 100
    assert int(redis_db.hget("am:run:job:7:retry:stats", "calls")) == 1


async def test_an_older_reservation_is_attributed_from_its_level_keys(budget, redis_db):
    """Reserved by a version that didn't keep run/agent/team in the hash."""
    who = Identity("job:7", "bot", "core", None, run_id_generated=False)
    resv = await budget.reserve(who, 100)
    redis_db.hdel(resv.key, "run", "agent", "team")
    expire_now(redis_db, resv)
    assert (await budget.sweep()).charged == (("bot", "core", 100),)
    (event,) = events(redis_db, "call_settled")
    assert (event["run"], event["agent"], event["team"]) == ("job:7", "bot", "core")
