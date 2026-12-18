"""Budget periods follow the Redis server's clock (app/clock.py): a replica measures its
offset from Redis TIME and names agent days and team months from the corrected time, so
replicas with skewed clocks still charge the same day's key."""

import asyncio
import logging
import time
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import redis
import redis.asyncio as aredis
from fastapi.testclient import TestClient

from app.budget import agent_key, team_key
from app.clock import RedisClock
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import NO_REDIS, TEST_REDIS_URL, make_settings

DAY = 86_400


class FakeRedis:
    def __init__(self, seconds: int, micros: int) -> None:
        self.reply = (seconds, micros)
        self.calls = 0

    async def time(self) -> tuple[int, int]:
        self.calls += 1
        return self.reply


def ticks(*values: float):
    it = iter(values)
    return lambda: next(it)


async def test_the_offset_assumes_the_middle_of_the_round_trip() -> None:
    seen: list[float] = []
    clock = RedisClock(FakeRedis(1_000, 500_000), seen.append, wall=ticks(10.0, 12.0, 20.0))
    assert not clock.synced
    assert await clock.sync()
    assert clock.synced and clock.offset == 1_000.5 - 11.0 == seen[0]
    assert clock.now() == datetime.fromtimestamp(20.0 + 989.5, UTC)


async def test_a_skewed_replica_reads_the_redis_clock(
    redis_db: redis.Redis, caplog: pytest.LogCaptureFixture
) -> None:
    client = aredis.from_url(TEST_REDIS_URL)
    try:
        clock = RedisClock(client, wall=lambda: time.time() - 3 * DAY)  # 3 days behind
        with caplog.at_level(logging.WARNING, logger="agentmeter"):
            assert await clock.sync()
            assert await clock.sync()  # still off: not logged again
    finally:
        await client.aclose()
    redis_now = float(redis_db.time()[0])
    assert abs(clock.offset - 3 * DAY) < 1
    assert abs(clock.now().timestamp() - redis_now) < 2
    warnings = [r.getMessage() for r in caplog.records if "Redis server's" in r.getMessage()]
    assert len(warnings) == 1 and "s behind the Redis server's" in warnings[0]


async def test_ahead_is_logged_too(caplog: pytest.LogCaptureFixture) -> None:
    clock = RedisClock(FakeRedis(100, 0), wall=lambda: 105.0)
    with caplog.at_level(logging.WARNING, logger="agentmeter"):
        await clock.sync()
    assert "5.000 s ahead of the Redis server's" in caplog.text


async def test_a_small_offset_is_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    clock = RedisClock(FakeRedis(100, 0), wall=lambda: 100.5)
    with caplog.at_level(logging.WARNING, logger="agentmeter"):
        await clock.sync()
    assert clock.offset == -0.5 and "Redis server's" not in caplog.text


async def test_without_redis_the_last_offset_is_kept() -> None:
    client = aredis.from_url(NO_REDIS)
    try:
        clock = RedisClock(client, wall=lambda: 50.0)
        assert not await clock.sync()  # never measured: the local clock
        assert clock.now() == datetime.fromtimestamp(50.0, UTC) and not clock.synced
        clock.offset, clock.synced = 7.0, True
        assert not await clock.sync()
        assert clock.offset == 7.0 and clock.synced
    finally:
        await client.aclose()


async def test_it_measures_again_every_interval() -> None:
    fake = FakeRedis(100, 0)
    clock = RedisClock(fake, wall=lambda: 100.0)
    task = asyncio.create_task(clock.run(interval=0.01))
    await asyncio.sleep(0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert fake.calls >= 3


@pytest.mark.usefixtures("redis_db")
def test_budget_keys_follow_the_redis_clock(redis_db: redis.Redis) -> None:
    budgets = {"agents": {"bot": {"daily": 1.0}}, "teams": {"core": {"monthly": 10.0}}}
    app = create_app(
        make_settings(budgets=budgets, admin_token="tok"),
        upstream_transport=httpx.ASGITransport(app=mock_app),
    )
    body = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
    headers = {"X-AM-Run-Id": "r1", "X-AM-Agent": "bot", "X-AM-Team": "core"}
    with TestClient(app) as c:
        assert c.app.state.clock.synced  # measured at startup
        # The Redis server's clock reads 40 days later than this replica's (and the
        # test's): what the proxy charges must follow it, not the local clock.
        c.app.state.clock._redis = FakeRedis(int(time.time()) + 40 * DAY, 0)
        assert c.portal.call(c.app.state.clock.sync)
        gauge = c.app.state.metrics.registry.get_sample_value("am_redis_clock_offset_seconds")
        assert c.post("/v1/chat/completions", json=body, headers=headers).status_code == 200
        listed = c.get("/admin/budgets", headers={"Authorization": "Bearer tok"}).json()
    local = datetime.now(UTC)
    redis_now = local + timedelta(days=40)
    assert abs(gauge - 40 * DAY) < 1
    assert redis_db.exists(agent_key("bot", redis_now), team_key("core", redis_now)) == 2
    assert not redis_db.exists(agent_key("bot", local), team_key("core", local))
    assert listed["day"] == f"{redis_now:%Y-%m-%d}"  # the console reads the same keys
    assert listed["agents"][0]["spent_micro"] > 0 and listed["teams"][0]["spent_micro"] > 0
    end_of_day = redis_now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    expire_at = redis_db.expiretime(agent_key("bot", redis_now))
    assert expire_at == int(end_of_day.timestamp()) + 2 * DAY  # the Redis day's end + grace


def test_the_app_measures_again_while_it_runs(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lifespan starts the re-measuring task: a Redis clock that jumps a day later is
    followed by the budgets and the gauge, and measuring stops at shutdown."""
    skew = {"days": 0}
    calls = []

    async def fake_time(self: aredis.Redis) -> tuple[int, int]:
        calls.append(skew["days"])
        t = time.time() + skew["days"] * DAY
        return int(t), int(t % 1 * 1_000_000)

    real_run = RedisClock.run

    async def fast_run(self: RedisClock, interval: float = 60) -> None:
        assert interval == 60  # the app keeps the default
        await real_run(self, 0.05)

    monkeypatch.setattr(aredis.Redis, "time", fake_time)
    monkeypatch.setattr(RedisClock, "run", fast_run)
    app = create_app(make_settings())

    def ahead() -> float:
        """How far the budgets' clock is ahead of this machine's, in seconds."""
        return (app.state.budget.now() - datetime.now(UTC)).total_seconds()

    # Offsets, not dates, so the test doesn't depend on the time of day it runs.
    with TestClient(app):
        assert abs(ahead()) < 60  # measured at startup: no skew yet
        skew["days"] = 1
        deadline = time.monotonic() + 30
        while ahead() < DAY / 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert abs(ahead() - DAY) < 60  # re-measured while running
        offset = app.state.metrics.registry.get_sample_value("am_redis_clock_offset_seconds")
        assert abs(offset - DAY) < 5
    stopped = len(calls)
    time.sleep(0.3)  # 6 intervals: a task still running would have measured again
    assert len(calls) == stopped  # nothing measures after shutdown
