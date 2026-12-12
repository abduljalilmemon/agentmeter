"""The agent-wide breaker (loop.agent_breaker): when enough of one agent's runs are
stopped within a window, every call of that agent is refused for a while."""

from collections.abc import AsyncIterator

import pytest
import redis
import redis.asyncio as aredis

from app.breaker import (
    BreakerClient,
    agent_breaker_key,
    agent_trips_key,
    breaker_key,
)
from app.budget import BudgetClient, Reservation
from app.call_scripts import CallScripts
from app.events import STREAM_KEY
from app.identity import Identity
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_breaker import Counting, assert_breaker_429, chat, proxy_client, two
from tests.test_half_open import age

OPEN_S = 900
LOOP = {
    "repeat_threshold": 3,
    "step_cap": 10,
    "consecutive_tool_calls": 3,
    "agent_breaker": {"runs": 3, "window_seconds": 600, "open_seconds": OPEN_S},
    "agents": {"tolerant": {"agent_breaker_runs": 0}, "touchy": {"agent_breaker_runs": 1}},
}


def ident(run: str, agent: str | None = "bot") -> Identity:
    return Identity(run, agent, "core", None, run_id_generated=False)


class Clients:
    def __init__(self, client: aredis.Redis, loop: dict) -> None:
        cfg = make_settings(loop=loop)
        self.breaker = BreakerClient(client, cfg)
        self.scripts = CallScripts(client, BudgetClient(client, cfg), self.breaker)

    async def call(self, run: str, fp: str | None, agent: str | None = "bot"):
        result = await self.scripts.admit(ident(run, agent), fp, 10)
        if isinstance(result, Reservation):
            await self.scripts.finish(result, 1)
        return result

    async def stop_run(self, run: str, agent: str | None = "bot"):
        """Stop one run with a repeated request; returns the refusal that stopped it."""
        for _ in range(3):
            result = await self.call(run, "same", agent)
        assert not result.allowed and result.reason in ("loop", "agent")
        return result


@pytest.fixture
async def c(redis_db: redis.Redis) -> AsyncIterator[Clients]:
    client = aredis.from_url(TEST_REDIS_URL)
    yield Clients(client, LOOP)
    await client.aclose()


async def test_enough_stopped_runs_stop_the_agent(c: Clients, redis_db) -> None:
    for run in ("r1", "r2"):
        assert not (await c.stop_run(run)).agent_opened
    assert not redis_db.exists(agent_breaker_key("bot"))
    third = await c.stop_run("r3")
    assert third.reason == "loop" and third.agent_opened
    breaker = redis_db.hgetall(agent_breaker_key("bot"))
    assert (breaker["reason"], breaker["runs"], breaker["last_run"]) == ("runs_stopped", "3", "r3")

    fresh = await c.call("r4", "anything")  # a healthy new run of the same agent
    assert not fresh.allowed and fresh.reason == "agent"
    assert 0 < fresh.retry_after_ms <= OPEN_S * 1000
    assert not redis_db.exists(breaker_key("r4"))  # the run itself isn't stopped
    assert redis_db.get("am:steps:r4") is None  # and the refusal isn't a step

    (event,) = [f for _, f in redis_db.xrange(STREAM_KEY) if f.get("level") == "agent"]
    assert (event["type"], event["agent"], event["runs"], event["run"]) == (
        "breaker_open",
        "bot",
        "3",
        "r3",
    )


async def test_other_agents_and_agentless_runs_carry_on(c: Clients) -> None:
    for run in ("r1", "r2", "r3"):
        await c.stop_run(run)
    assert isinstance(await c.call("o1", "x", agent="other"), Reservation)
    assert isinstance(await c.call("n1", "x", agent=None), Reservation)


async def test_runs_without_an_agent_are_never_counted(c: Clients, redis_db) -> None:
    for run in ("r1", "r2", "r3", "r4"):
        await c.stop_run(run, agent=None)
    assert not redis_db.keys("am:agbrk:*") and not redis_db.keys("am:agtrips:*")


async def test_one_run_counts_once(c: Clients, redis_db) -> None:
    for _ in range(3):  # stopped, reset, stopped again...
        await c.stop_run("r1")
        await c.breaker.reset("r1")
    assert redis_db.zcard(agent_trips_key("bot")) == 1
    assert not redis_db.exists(agent_breaker_key("bot"))


async def test_only_runs_stopped_within_the_window_count(c: Clients, redis_db) -> None:
    await c.stop_run("r1")
    await c.stop_run("r2")
    redis_db.zincrby(agent_trips_key("bot"), -601_000, "r1")  # r1 stopped 10 min ago
    assert not (await c.stop_run("r3")).agent_opened
    assert redis_db.zrange(agent_trips_key("bot"), 0, -1) == ["r2", "r3"]
    assert (await c.stop_run("r4")).agent_opened


async def test_step_cap_and_tool_call_loops_count_too(c: Clients, redis_db) -> None:
    await c.stop_run("r1")
    for i in range(11):  # r2: step cap 10
        await c.call("r2", f"s{i}")
    assert redis_db.hget(breaker_key("r2"), "reason") == "step_cap"
    for i in range(3):  # r3: the same tool call in 3 responses
        resv = await c.scripts.admit(ident("r3"), f"q{i}", 10)
        finished = await c.scripts.finish(resv, 1, check_tool_call=True, tool_call="t")
    assert finished.breaker_opened and finished.agent_opened
    assert redis_db.exists(agent_breaker_key("bot"))


async def test_it_closes_by_itself(c: Clients, redis_db) -> None:
    for run in ("r1", "r2", "r3"):
        await c.stop_run(run)
    assert 0 < redis_db.pttl(agent_breaker_key("bot")) <= OPEN_S * 1000
    redis_db.delete(agent_breaker_key("bot"))  # as if it had expired
    assert isinstance(await c.call("r4", "x"), Reservation)
    assert redis_db.exists(breaker_key("r1"))  # stopped runs stay stopped


async def test_a_reset_closes_it_and_forgets_the_runs(c: Clients, redis_db) -> None:
    for run in ("r1", "r2", "r3"):
        await c.stop_run(run)
    result = await c.breaker.reset_agent("bot")
    assert result.breaker["runs"] == 3 and result.runs == 3
    assert not redis_db.exists(agent_breaker_key("bot"), agent_trips_key("bot"))
    assert isinstance(await c.call("r4", "x"), Reservation)
    assert (await c.breaker.reset_agent("bot")).breaker is None


async def test_per_agent_runs(c: Clients, redis_db) -> None:
    assert (await c.stop_run("t1", agent="touchy")).agent_opened  # 1 run is enough
    for run in ("x1", "x2", "x3", "x4"):
        assert not (await c.stop_run(run, agent="tolerant")).agent_opened  # off


async def test_off_by_default(redis_db) -> None:
    client = aredis.from_url(TEST_REDIS_URL)
    try:
        c = Clients(client, {"repeat_threshold": 3})
        for run in ("r1", "r2", "r3", "r4", "r5"):
            assert not (await c.stop_run(run)).agent_opened
        assert not redis_db.keys("am:agbrk:*") and not redis_db.keys("am:agtrips:*")
    finally:
        await client.aclose()


async def test_a_probe_that_loops_again_counts_its_run_once(redis_db) -> None:
    client = aredis.from_url(TEST_REDIS_URL)
    try:
        c = Clients(client, {**LOOP, "cooldown_seconds": 60})
        for i in range(3):
            resv = await c.scripts.admit(ident("p1"), f"q{i}", 10)
            await c.scripts.finish(resv, 1, check_tool_call=True, tool_call="t", completed=True)
        age(redis_db, "p1", 60)
        probe = await c.scripts.admit(ident("p1"), "q3", 10)
        assert probe.probe
        await c.scripts.finish(probe, 1, check_tool_call=True, tool_call="t", completed=True)
        assert redis_db.hget(breaker_key("p1"), "reason") == "loop"  # reopened
        assert redis_db.zcard(agent_trips_key("bot")) == 1
    finally:
        await client.aclose()


# --- through the proxy ------------------------------------------------------------------

TOKEN = "t"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def test_the_429_and_the_admin_endpoints(redis_db) -> None:
    upstream = Counting()
    with proxy_client(upstream, loop=LOOP, admin_token=TOKEN) as c:
        for run in ("a1", "a2", "a3"):
            for _ in range(3):
                chat(c, two("same"), run=run, X_AM_Agent="bot")
        assert c.get("/agents/bot/breaker", headers=AUTH).json()["state"] == "open"

        resp = chat(c, two("new"), run="a4", X_AM_Agent="bot")
        error = assert_breaker_429(resp, "agent", run="a4")
        assert (error["level"], error["code"]) == ("agent", "agent_breaker_open")
        assert 0 < error["retry_after_seconds"] <= OPEN_S
        assert resp.headers["retry-after"] == str(error["retry_after_seconds"])
        assert "/admin/agents/bot/reset" in error["message"]

        metrics = c.get("/metrics").text
        assert 'am_breaker_trips_total{reason="agent"} 1.0' in metrics
        assert 'am_requests_total{level="",reason="agent",status="429"} 1.0' in metrics

        state = c.get("/agents/bot/breaker", headers=AUTH).json()
        assert state["breaker"]["runs"] == 3 and state["breaker"]["closes_in_ms"] > 0
        assert c.post("/admin/agents/bot/reset").status_code == 401
        assert c.post("/admin/agents/b%20t/reset", headers=AUTH).status_code == 400
        reset = c.post("/admin/agents/bot/reset", headers=AUTH).json()
        assert reset["reset"] and reset["breaker_was"]["runs"] == 3 and reset["runs_was"] == 3
        assert c.get("/agents/bot/breaker", headers=AUTH).json() == {
            "agent": "bot",
            "state": "closed",
            "breaker": None,
        }
        assert chat(c, two("new"), run="a4", X_AM_Agent="bot").status_code == 200
    assert upstream.count == 2 * 3 + 1  # a1..a3: 2 calls each; then a4 after the reset


def test_agent_routes_are_hidden_without_an_admin_token(redis_db) -> None:
    with proxy_client(Counting()) as c:
        assert c.get("/agents/bot/breaker").status_code == 404
        assert c.post("/admin/agents/bot/reset").status_code == 404
