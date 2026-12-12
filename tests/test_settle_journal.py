"""Failed settles kept on local disk across a restart (settle_journal)."""

import asyncio
import json
import logging
from pathlib import Path

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.budget import Level, Reservation, SettleResult, run_key
from app.call_scripts import CallScripts, Finished
from app.main import create_app
from app.metrics import ProxyMetrics
from app.settle_journal import SettleJournal, reservation_from_json, reservation_to_json
from app.settle_retry import SettleRetries
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings
from tests.test_settle_retry import MOCK_COST, REQUEST, drained, wait_for

LEVELS = (Level("run", "am:b:run:run-1", 500_000, 1_800_000_000, True),)
RESV = Reservation("resv-1", 300, LEVELS, "run-1", "bot", "core")
WINDOW = 100.0


class FakeScripts:
    def __init__(self, failing: bool = True) -> None:
        self.failing = failing
        self.calls: list[str] = []

    async def finish(self, reservation, actual, details=None, **kw) -> Finished:
        self.calls.append(reservation.id)
        if self.failing:
            raise redis.ConnectionError("still down")
        return Finished(SettleResult.RELEASED, None, False)


class Clock:
    def __init__(self, t: float = 1_000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def retries_for(scripts, journal, metrics=None, wall=None) -> SettleRetries:
    return SettleRetries(
        scripts,
        metrics or ProxyMetrics(),
        WINDOW,
        first_delay_s=0.01,
        max_delay_s=0.02,
        journal=journal,
        wall=wall or Clock(1_800_000_000.0),
    )


def lines(path: Path) -> list[dict]:
    return [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []


def test_a_reservation_survives_the_round_trip() -> None:
    probe = Reservation("r", 1, LEVELS, "run", None, None, probe="123")
    for resv in (RESV, probe):
        assert reservation_from_json(json.loads(json.dumps(reservation_to_json(resv)))) == resv


async def test_a_failed_settle_is_written_before_add_returns(tmp_path: Path) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    retries = retries_for(FakeScripts(), journal)
    retries.add(RESV, 42, {"how": "usage"}, redis.ConnectionError("down"))
    (entry,) = lines(journal.path)
    assert (entry["op"], entry["id"], entry["actual"]) == ("add", "resv-1", 42)
    assert entry["details"] == {"how": "usage"} and entry["attempts"] == 1


async def test_a_settle_that_lands_is_struck_off(tmp_path: Path) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    scripts = FakeScripts(failing=False)
    retries = retries_for(scripts, journal)
    task = asyncio.create_task(retries.run())
    try:
        retries.add(RESV, 42, {}, redis.ConnectionError("down"))
        assert await drained(retries)
    finally:
        task.cancel()
    assert journal.path.read_text() == ""  # the queue emptied: the file starts over
    assert journal.load() == []


async def test_pending_settles_are_kept_at_shutdown_and_retried_at_the_next_start(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    first = retries_for(FakeScripts(), journal)
    first.add(RESV, 42, {"how": "usage"}, redis.ConnectionError("down"))
    with caplog.at_level(logging.WARNING, logger="agentmeter"):
        await first.close(timeout_s=1)
    assert "kept for the next start" in caplog.text
    assert not [r for r in caplog.records if r.levelname == "ERROR"]
    assert [e["id"] for e in journal.load()] == ["resv-1"]

    scripts, metrics = FakeScripts(failing=False), ProxyMetrics()
    second = retries_for(scripts, SettleJournal(journal.path), metrics)
    assert second.restore() == 1
    assert metrics.registry.get_sample_value("am_settles_pending") == 1
    task = asyncio.create_task(second.run())
    try:
        assert await drained(second)
    finally:
        task.cancel()
    assert scripts.calls == ["resv-1"]
    assert metrics.registry.get_sample_value(
        "am_spend_usd_total", {"agent": "bot", "team": "core"}
    ) == pytest.approx(42e-6)
    assert journal.load() == []


async def test_an_entry_past_its_window_is_given_up_not_replayed(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    wall = Clock(1_800_000_000.0)
    first = retries_for(FakeScripts(), journal, wall=wall)
    first.add(RESV, 42, {}, redis.ConnectionError("down"))
    await first.close(timeout_s=1)

    wall.t += WINDOW + 1  # down for longer than the window: a replay could double count
    scripts, metrics = FakeScripts(failing=False), ProxyMetrics()
    second = retries_for(scripts, SettleJournal(journal.path), metrics, wall=wall)
    with caplog.at_level(logging.ERROR, logger="agentmeter"):
        assert second.restore() == 0
    assert "retry window closed before the restart" in caplog.text
    assert "reservation_id=resv-1" in caplog.text
    assert metrics.registry.get_sample_value("am_settle_failures_total") == 1
    assert journal.load() == [] and scripts.calls == []


async def test_a_restored_entry_keeps_only_the_rest_of_its_window(tmp_path: Path) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    wall = Clock(1_800_000_000.0)
    first = retries_for(FakeScripts(), journal, wall=wall)
    first.add(RESV, 42, {}, redis.ConnectionError("down"))
    await first.close(timeout_s=1)

    wall.t += 60  # 40 s of the 100 s window left
    clock = Clock(5.0)
    second = SettleRetries(
        FakeScripts(), ProxyMetrics(), WINDOW, journal=journal, wall=wall, clock=clock
    )
    second.restore()
    (item,) = second._pending
    assert item.deadline == pytest.approx(5.0 + 40)
    assert item.attempts == 2  # the request's try and the one at shutdown


def test_a_line_cut_short_by_a_crash_is_skipped(tmp_path: Path) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    journal.add({"id": "a", "x": 1})
    journal.add({"id": "b", "x": 2})
    journal.done("a")
    with journal.path.open("a") as f:
        f.write('{"op": "add", "id": "c", "reserv')  # killed mid-write
    assert [e["id"] for e in journal.load()] == ["b"]


async def test_a_journal_that_cant_be_written_still_retries_from_memory(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    journal = SettleJournal(tmp_path / "settles.jsonl")
    journal.path.mkdir()  # a directory where the file should be: every write fails
    retries = retries_for(FakeScripts(failing=False), journal)
    task = asyncio.create_task(retries.run())
    try:
        with caplog.at_level(logging.ERROR, logger="agentmeter"):
            retries.add(RESV, 42, {}, redis.ConnectionError("down"))
            assert await drained(retries)
    finally:
        task.cancel()
    assert "settle journal" in caplog.text and "write failed" in caplog.text


# --- through the proxy: a restart between the failure and the retry --------------------


def proxy(path: Path) -> TestClient:
    settings = make_settings(settle_journal=str(path))
    return TestClient(create_app(settings, upstream_transport=httpx.ASGITransport(app=mock_app)))


@pytest.mark.parametrize("landed", [False, True])
def test_a_restart_doesnt_lose_or_double_a_failed_settle(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, landed: bool
) -> None:
    """Redis is unreachable for every settle until the process stops. ``landed``: the
    first settle did run in Redis, only its reply was lost."""
    real = CallScripts.finish
    path = tmp_path / "settles.jsonl"

    async def down(self, reservation, actual, details=None, **kw):
        if landed and kw:  # the request's own attempt
            await real(self, reservation, actual, details, **kw)
        raise redis.ConnectionError("down")

    monkeypatch.setattr(CallScripts, "finish", down)
    with proxy(path) as c:
        resp = c.post("/v1/chat/completions", json=REQUEST, headers={"X-AM-Run-Id": "jr"})
        assert resp.status_code == 200
    assert len(SettleJournal(path).load()) == 1
    spent = redis_db.hget(run_key("jr"), "spent")
    assert spent == (str(MOCK_COST) if landed else None)  # None: never settled

    monkeypatch.setattr(CallScripts, "finish", real)  # Redis is back
    with proxy(path):  # the retrier runs in the app's own thread
        assert wait_for(lambda: SettleJournal(path).load() == [], timeout=10)
    assert redis_db.hget(run_key("jr"), "spent") == str(MOCK_COST)  # once, either way
    assert redis_db.hget(run_key("jr"), "reserved") == "0"
    assert SettleJournal(path).load() == []
