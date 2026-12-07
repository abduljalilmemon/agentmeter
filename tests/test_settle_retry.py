"""Failed settles are retried in the background (app/settle_retry.py)."""

import asyncio
import logging
import time

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.budget import Reservation, SettleResult, run_key
from app.call_scripts import CallScripts, Finished
from app.main import create_app
from app.metrics import ProxyMetrics
from app.settle_retry import SettleRetries
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

REQUEST = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
MOCK_COST = 14  # mock usage (8 in, 20 out) on gpt-4o-mini, micro-USD


def proxy(**settings: object) -> TestClient:
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def wait_for(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def metric(c: TestClient, name: str, **labels: str) -> float:
    return c.app.state.metrics.registry.get_sample_value(name, labels) or 0.0


# --- through the proxy ----------------------------------------------------------------


def test_a_failed_settle_is_recorded_by_the_retry(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    real = CallScripts.finish
    calls: list[dict] = []

    async def flaky(self, reservation, actual, details=None, **kw):
        calls.append(kw)
        if len(calls) == 1:
            raise redis.ConnectionError("blip")
        return await real(self, reservation, actual, details, **kw)

    monkeypatch.setattr(CallScripts, "finish", flaky)
    with caplog.at_level(logging.INFO, logger="agentmeter"), proxy() as c:
        resp = c.post("/v1/chat/completions", json=REQUEST, headers={"X-AM-Run-Id": "rt"})
        assert resp.status_code == 200
        assert wait_for(lambda: redis_db.hget(run_key("rt"), "spent") == str(MOCK_COST))
        assert wait_for(lambda: metric(c, "am_settles_pending") == 0)
        assert metric(c, "am_spend_usd_total", agent="", team="") == pytest.approx(14e-6)
        assert metric(c, "am_settle_failures_total") == 0
    assert redis_db.hget(run_key("rt"), "reserved") == "0"
    # The request's attempt asked for the tool-call check; the retry doesn't.
    assert calls[0] == {"check_tool_call": True, "tool_call": None, "completed": True}
    assert calls[1] == {}
    assert any("settle recorded on retry run_id=rt" in r.getMessage() for r in caplog.records)
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


def test_a_settle_that_landed_but_lost_its_reply_is_not_counted_twice(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = CallScripts.finish
    calls = 0

    async def reply_lost(self, reservation, actual, details=None, **kw):
        nonlocal calls
        calls += 1
        result = await real(self, reservation, actual, details, **kw)
        if calls == 1:
            raise redis.TimeoutError("reply lost")  # it ran in Redis all the same
        assert result.settle is SettleResult.DUPLICATE  # the retry finds the tombstone
        return result

    monkeypatch.setattr(CallScripts, "finish", reply_lost)
    with proxy() as c:
        resp = c.post("/v1/chat/completions", json=REQUEST, headers={"X-AM-Run-Id": "dup"})
        assert resp.status_code == 200
        assert wait_for(lambda: calls == 2 and metric(c, "am_settles_pending") == 0)
        # The cost was added once, and the spend metric counts it once.
        assert redis_db.hget(run_key("dup"), "spent") == str(MOCK_COST)
        assert metric(c, "am_spend_usd_total", agent="", team="") == pytest.approx(14e-6)


def test_the_retry_window_is_half_the_tombstone_life(redis_db: redis.Redis) -> None:
    with proxy(upstream_timeout_seconds=10, reservation_ttl_seconds=600) as c:
        assert c.app.state.settle_retries._window == 300


# --- the queue on its own -------------------------------------------------------------


class FakeScripts:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.calls = 0

    async def finish(self, reservation, actual, details=None, **kw) -> Finished:
        self.calls += 1
        assert kw == {}  # never the tool-call check
        if self.calls <= self.failures:
            raise redis.ConnectionError("still down")
        return Finished(SettleResult.RELEASED, None, False)


RESV = Reservation("resv-1", 300, (), "run-1", "bot", "core")


async def drained(retries: SettleRetries) -> bool:
    """Wait (up to about 3 s) until the queue is empty."""
    for _ in range(300):
        if not retries.pending:
            return True
        await asyncio.sleep(0.01)
    return not retries.pending


async def test_retries_back_off_until_the_settle_lands() -> None:
    scripts, metrics = FakeScripts(failures=3), ProxyMetrics()
    retries = SettleRetries(scripts, metrics, 10, first_delay_s=0.01, max_delay_s=0.04)
    task = asyncio.create_task(retries.run())
    try:
        retries.add(RESV, 42, {"how": "usage"}, redis.ConnectionError("down"))
        assert metrics.registry.get_sample_value("am_settles_pending") == 1
        assert await drained(retries)
    finally:
        task.cancel()
    assert scripts.calls == 4  # three more failures, then the one that landed
    labels = {"agent": "bot", "team": "core"}
    assert metrics.registry.get_sample_value("am_spend_usd_total", labels) == pytest.approx(42e-6)
    assert metrics.registry.get_sample_value("am_settles_pending") == 0


async def test_gives_up_when_the_window_closes(caplog: pytest.LogCaptureFixture) -> None:
    scripts, metrics = FakeScripts(failures=10_000), ProxyMetrics()
    retries = SettleRetries(scripts, metrics, 0.2, first_delay_s=0.01, max_delay_s=0.02)
    task = asyncio.create_task(retries.run())
    try:
        retries.add(RESV, 42, {"how": "usage"}, redis.ConnectionError("down"))
        assert await drained(retries)
    finally:
        task.cancel()
    assert scripts.calls > 1
    assert metrics.registry.get_sample_value("am_settle_failures_total") == 1
    (error,) = [r for r in caplog.records if r.levelname == "ERROR"]
    assert "cost NOT recorded run_id=run-1 reservation_id=resv-1 actual_micro=42" in (
        error.getMessage()
    )
    assert "(retry window closed)" in error.getMessage()


async def test_a_full_queue_gives_up_at_once(caplog: pytest.LogCaptureFixture) -> None:
    metrics = ProxyMetrics()
    retries = SettleRetries(FakeScripts(failures=0), metrics, 10, max_pending=1)
    retries.add(RESV, 1, {}, redis.ConnectionError("down"))
    retries.add(Reservation("resv-2", 1, (), "run-2"), 2, {}, redis.ConnectionError("down"))
    assert retries.pending == 1
    assert metrics.registry.get_sample_value("am_settle_failures_total") == 1
    (error,) = [r for r in caplog.records if r.levelname == "ERROR"]
    assert "run_id=run-2" in error.getMessage() and "(retry queue full)" in error.getMessage()


async def test_close_tries_each_pending_settle_once_more() -> None:
    scripts, metrics = FakeScripts(failures=1), ProxyMetrics()
    retries = SettleRetries(scripts, metrics, 10, first_delay_s=60)  # no retry before close
    retries.add(RESV, 42, {}, redis.ConnectionError("down"))
    await retries.close()
    assert scripts.calls == 1 and retries.pending == 0
    assert metrics.registry.get_sample_value("am_settle_failures_total") == 1
    scripts.failures = 0
    retries.add(RESV, 42, {}, redis.ConnectionError("down"))
    await retries.close()
    assert scripts.calls == 2 and retries.pending == 0
    assert metrics.registry.get_sample_value("am_settle_failures_total") == 1  # unchanged
