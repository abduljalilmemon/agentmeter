"""Half-open breaker (loop.cooldown_seconds): after the cool-down, one probe call goes
through; it closes the breaker, or reopens it if it repeats the loop. Also the optional
bearer token on GET /metrics.

Time is moved by ageing the breaker's timestamps in Redis, not by sleeping."""

import json
from collections.abc import AsyncIterator

import pytest
import redis
import redis.asyncio as aredis
from fastapi.testclient import TestClient

from app.breaker import BreakerClient, ProbeResult, breaker_key, history_key
from app.budget import BudgetClient, Rejection, Reservation, run_key
from app.call_scripts import CallScripts
from app.events import STREAM_KEY
from app.identity import Identity
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_breaker import Counting, assert_breaker_429, chat, proxy_client, two

COOLDOWN = 60
LOOP = {
    "repeat_threshold": 3,
    "step_cap": 20,
    "consecutive_tool_calls": 3,
    "cooldown_seconds": COOLDOWN,
    "agents": {"never": {"cooldown_seconds": 0}, "quick": {"cooldown_seconds": 5}},
}


def ident(run: str = "r1", agent: str | None = "bot", budget: int | None = None) -> Identity:
    return Identity(run, agent, "core", budget, run_id_generated=False)


def age(r: redis.Redis, run: str, seconds: float, field: str = "opened_ms") -> None:
    """Move the breaker's ``field`` timestamp ``seconds`` into the past."""
    r.hincrby(breaker_key(run), field, -int(seconds * 1000))


def events(r: redis.Redis, run: str = "r1") -> list[str]:
    return [json.loads(e)["event"] for e in r.lrange(history_key(run), 0, -1)]


class Clients:
    def __init__(self, client: aredis.Redis, **settings: object) -> None:
        cfg = make_settings(loop=LOOP, **settings)
        self.budget = BudgetClient(client, cfg)
        self.breaker = BreakerClient(client, cfg)
        self.scripts = CallScripts(client, self.budget, self.breaker)

    async def call(self, fp: str | None, run: str = "r1", agent: str | None = "bot", **kw):
        return await self.scripts.admit(ident(run, agent, **kw), fp, 10)

    async def trip(self, run: str = "r1", agent: str | None = "bot") -> None:
        """Open the breaker with the same request three times (repeat_threshold 3)."""
        for _ in range(3):
            result = await self.call("loop-req", run, agent)
            if isinstance(result, Reservation):
                await self.scripts.finish(result, 1)
        assert await self.breaker._redis.exists(breaker_key(run))


@pytest.fixture
async def c(redis_db: redis.Redis) -> AsyncIterator[Clients]:
    client = aredis.from_url(TEST_REDIS_URL)
    yield Clients(client)
    await client.aclose()


# --- the gate ---------------------------------------------------------------------------


async def test_refused_during_the_cool_down_with_a_retry_hint(c: Clients, redis_db) -> None:
    await c.trip()
    refused = await c.call("other")
    assert not refused.allowed and refused.reason == "loop"
    assert 0 < refused.retry_after_ms <= COOLDOWN * 1000
    age(redis_db, "r1", 50)
    later = await c.call("other")
    assert 0 < later.retry_after_ms <= 10_000


async def test_the_call_that_opens_it_gets_the_full_cool_down(c: Clients) -> None:
    for _ in range(2):
        await c.scripts.finish(await c.call("loop-req"), 1)
    opened = await c.call("loop-req")
    assert opened.opened_now and opened.retry_after_ms == COOLDOWN * 1000


async def test_after_the_cool_down_one_call_is_the_probe(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    probe = await c.call("new-req")
    assert isinstance(probe, Reservation) and probe.probe
    assert probe.probe == probe.id  # the marker is the call's reservation id
    assert redis_db.hget(breaker_key("r1"), "probe_id") == probe.probe
    assert redis_db.hexists(breaker_key("r1"), "probe_ms")
    # Others wait while the probe is out, whatever they send.
    for fp in ("another", None):
        waiting = await c.call(fp)
        assert not waiting.allowed and 0 < waiting.retry_after_ms <= COOLDOWN * 1000
    assert events(redis_db)[-1] == "half_open"


async def test_a_probe_that_completes_closes_the_breaker(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    probe = await c.call("new-req")
    finished = await c.scripts.finish(
        probe, 5, check_tool_call=True, tool_call="fresh", completed=True
    )
    assert finished.probe is ProbeResult.CLOSED
    assert not redis_db.exists(breaker_key("r1"))
    nxt = await c.call("next-req")
    assert isinstance(nxt, Reservation) and not nxt.probe
    assert events(redis_db)[-2:] == ["half_open", "close"]
    closed = [f for _, f in redis_db.xrange(STREAM_KEY) if f["type"] == "breaker_closed"]
    assert [(f["run"], f["how"]) for f in closed] == [("r1", "probe")]


async def test_a_probe_repeating_the_looping_request_reopens_at_once(c: Clients, redis_db):
    await c.trip()
    opened_before = int(redis_db.hget(breaker_key("r1"), "opened_ms"))
    age(redis_db, "r1", COOLDOWN)
    again = await c.call("loop-req")  # 4th time: the request-side check still counts it
    assert not again.allowed and again.opened_now
    assert again.retry_after_ms == COOLDOWN * 1000
    breaker = redis_db.hgetall(breaker_key("r1"))
    assert "probe_ms" not in breaker
    assert int(breaker["opened_ms"]) >= opened_before  # a fresh cool-down
    assert events(redis_db)[-2:] == ["half_open", "open"]


async def test_a_probe_repeating_the_tool_call_loop_reopens(c: Clients, redis_db) -> None:
    for i in range(3):  # the same tool call in 3 responses: opens (response side)
        resv = await c.call(f"req-{i}")
        await c.scripts.finish(resv, 1, check_tool_call=True, tool_call="t", completed=True)
    assert redis_db.hget(breaker_key("r1"), "source") == "response_tool_calls"
    age(redis_db, "r1", COOLDOWN)
    probe = await c.call("req-3")
    finished = await c.scripts.finish(probe, 1, check_tool_call=True, tool_call="t", completed=True)
    assert finished.probe is ProbeResult.REOPENED and finished.tool_calls == 4
    breaker = redis_db.hgetall(breaker_key("r1"))
    assert breaker["reason"] == "loop" and not {"probe_ms", "probe_id"} & breaker.keys()
    refused = await c.call("req-4")
    assert not refused.allowed and refused.retry_after_ms > (COOLDOWN - 5) * 1000
    reopened = [
        f for _, f in redis_db.xrange(STREAM_KEY) if f["type"] == "breaker_open" and "probe" in f
    ]
    assert len(reopened) == 1


async def test_a_failed_probe_lets_the_next_call_probe(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    probe = await c.call("new-req")
    finished = await c.scripts.finish(probe, 0, completed=False)  # upstream error, cut...
    assert finished.probe is ProbeResult.RELEASED
    assert redis_db.hget(breaker_key("r1"), "reason") == "loop"
    assert not redis_db.hexists(breaker_key("r1"), "probe_ms")
    assert not redis_db.hexists(breaker_key("r1"), "probe_id")
    second = await c.call("new-req-2")
    assert isinstance(second, Reservation) and second.probe


async def test_a_probe_that_outlives_its_lease_is_replaced(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    slow = await c.call("slow")
    age(redis_db, "r1", c.breaker.probe_lease_ms / 1000, field="probe_ms")
    fresh = await c.call("fresh")
    assert isinstance(fresh, Reservation) and fresh.probe and fresh.probe != slow.probe
    late = await c.scripts.finish(slow, 1, completed=True)
    assert late.probe is ProbeResult.STALE  # the newer probe decides
    assert redis_db.hget(breaker_key("r1"), "probe_id") == fresh.probe


async def test_a_reset_during_the_probe_wins(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    probe = await c.call("new-req")
    await c.breaker.reset("r1")
    assert (await c.scripts.finish(probe, 1, completed=True)).probe is ProbeResult.STALE
    assert not redis_db.exists(breaker_key("r1"))


async def test_a_probe_the_budget_refuses_is_released(c: Clients, redis_db) -> None:
    await c.trip()
    age(redis_db, "r1", COOLDOWN)
    limit = int(redis_db.hget(run_key("r1"), "limit"))
    spent = redis_db.hget(run_key("r1"), "spent")
    redis_db.hset(run_key("r1"), "spent", limit)  # nothing more fits
    assert isinstance(await c.call("new-req"), Rejection)
    assert not redis_db.hexists(breaker_key("r1"), "probe_id")  # never forwarded
    redis_db.hset(run_key("r1"), "spent", spent)
    probe = await c.call("new-req-2")
    assert isinstance(probe, Reservation) and probe.probe


async def test_no_half_open_without_a_cool_down(c: Clients, redis_db) -> None:
    await c.trip(agent="never")
    age(redis_db, "r1", 10 * 365 * 86_400)
    refused = await c.call("other", agent="never")
    assert not refused.allowed and refused.retry_after_ms is None


async def test_a_step_cap_breaker_never_half_opens(c: Clients, redis_db) -> None:
    for i in range(21):  # step_cap 20: call 21 opens it
        result = await c.call(f"s{i}")
        if isinstance(result, Reservation):
            await c.scripts.finish(result, 1)
    assert redis_db.hget(breaker_key("r1"), "reason") == "step_cap"
    age(redis_db, "r1", 10 * COOLDOWN)
    refused = await c.call("s99")
    assert refused.reason == "step_cap" and refused.retry_after_ms is None


async def test_the_cool_down_is_per_agent(c: Clients, redis_db) -> None:
    await c.trip(agent="quick")
    age(redis_db, "r1", 5)
    probe = await c.call("new-req", agent="quick")
    assert isinstance(probe, Reservation) and probe.probe


async def test_the_default_is_still_reset_only(redis_db) -> None:
    client = aredis.from_url(TEST_REDIS_URL)
    try:
        c = Clients(client)
        c.breaker._settings = make_settings(loop={"repeat_threshold": 3})
        await c.trip()
        age(redis_db, "r1", 10 * 365 * 86_400)
        assert (await c.call("other")).retry_after_ms is None
    finally:
        await client.aclose()


# --- through the proxy ------------------------------------------------------------------


def metric(c: TestClient, name: str, **labels: str) -> float:
    text = c.get("/metrics", headers={"Authorization": "Bearer t"}).text
    want = ",".join(f'{k}="{v}"' for k, v in labels.items())
    for line in text.splitlines():
        if line.startswith(f"{name}{{{want}}}" if labels else f"{name} "):
            return float(line.rsplit(" ", 1)[1])
    return 0.0


def test_a_stopped_agent_that_changes_course_gets_going_again(redis_db) -> None:
    upstream = Counting()
    with proxy_client(upstream, loop=LOOP, admin_token="t") as c:
        statuses = [chat(c, two("same"), run="ho").status_code for _ in range(3)]
        assert statuses == [200, 200, 429]
        refused = chat(c, two("different"), run="ho")
        error = assert_breaker_429(refused, "loop", run="ho")
        assert 0 < error["retry_after_seconds"] <= COOLDOWN
        assert refused.headers["retry-after"] == str(error["retry_after_seconds"])
        assert "lets one call through again in" in error["message"]

        age(redis_db, "ho", COOLDOWN)
        assert chat(c, two("different"), run="ho").status_code == 200  # the probe
        assert chat(c, two("next"), run="ho").status_code == 200  # closed
        report = c.get("/runs/ho", headers={"Authorization": "Bearer t"}).json()
        assert report["breaker"]["state"] == "closed"
        assert [e["event"] for e in report["breaker_events"]] == ["open", "half_open", "close"]
        assert metric(c, "am_breaker_probes_total", result="closed") == 1
    assert upstream.count == 4


def test_a_probe_that_loops_again_is_stopped_again(redis_db, monkeypatch) -> None:
    monkeypatch.setenv("MOCK_TOOL_CALL", json.dumps({"name": "f", "arguments": {"x": 1}}))
    upstream = Counting()
    with proxy_client(upstream, loop=LOOP, admin_token="t") as c:
        for i in range(3):  # different requests, the same tool call back each time
            assert chat(c, two(i), run="again").status_code == 200
        assert_breaker_429(chat(c, two(3), run="again"), "loop", run="again")
        age(redis_db, "again", COOLDOWN)
        assert chat(c, two(4), run="again").status_code == 200  # the probe: same tool call
        assert_breaker_429(chat(c, two(5), run="again"), "loop", run="again")
        assert metric(c, "am_breaker_probes_total", result="reopened") == 1
        assert metric(c, "am_breaker_trips_total", reason="loop") == 2
    assert upstream.count == 4


def test_the_report_shows_half_open_while_the_probe_is_out(redis_db) -> None:
    with proxy_client(Counting(), loop=LOOP, admin_token="t") as c:
        for _ in range(3):
            chat(c, two("same"), run="rep")
        age(redis_db, "rep", COOLDOWN)
        redis_db.hset(breaker_key("rep"), "probe_ms", 1)  # as gate.lua marks it
        report = c.get("/runs/rep", headers={"Authorization": "Bearer t"}).json()
    assert report["breaker"]["state"] == "half_open"
    assert report["breaker"]["probe_ms"] == 1
    assert redis_db.exists(run_key("rep"))


# --- the /metrics token -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("auth", "status"),
    [(None, 401), ("Bearer wrong", 401), ("Bearer m", 200), ("Bearer admin", 200)],
)
def test_metrics_token(redis_db, auth: str | None, status: int) -> None:
    headers = {"Authorization": auth} if auth else {}
    with proxy_client(Counting(), metrics_token="m", admin_token="admin") as c:
        resp = c.get("/metrics", headers=headers)
    assert resp.status_code == status
    if status == 401:
        assert resp.headers["www-authenticate"] == "Bearer"
    else:
        assert "am_requests_total" in resp.text


def test_metrics_are_open_without_a_metrics_token(redis_db) -> None:
    with proxy_client(Counting(), admin_token="admin") as c:
        assert c.get("/metrics").status_code == 200
