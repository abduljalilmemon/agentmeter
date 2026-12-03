"""admit.lua (gate + reserve) and finish.lua (settle + tool-call check): one Redis round
trip each, with exactly the effects of running the two scripts one after the other."""

import json
from collections import Counter
from collections.abc import AsyncIterator

import httpx
import pytest
import redis
import redis.asyncio as aredis
from fastapi.testclient import TestClient

from app.breaker import (
    BreakerClient,
    GateResult,
    breaker_key,
    fingerprints_key,
    history_key,
    steps_key,
    tool_calls_key,
)
from app.budget import (
    RESERVATIONS_KEY,
    BudgetClient,
    Rejection,
    Reservation,
    SettleResult,
    run_key,
    run_stats_key,
)
from app.call_scripts import CallScripts, compose
from app.events import STREAM_KEY
from app.identity import Identity
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import TEST_REDIS_URL, make_settings

LOOP = {"repeat_threshold": 3, "step_cap": 5, "consecutive_tool_calls": 3}


def ident(run: str = "r1", budget: int | None = None) -> Identity:
    return Identity(run, "bot", "core", budget, run_id_generated=False)


class Clients:
    def __init__(self, client: aredis.Redis) -> None:
        settings = make_settings(loop=LOOP)
        self.budget = BudgetClient(client, settings)
        self.breaker = BreakerClient(client, settings)
        self.scripts = CallScripts(client, self.budget, self.breaker)


@pytest.fixture
async def clients(redis_db: redis.Redis) -> AsyncIterator[Clients]:
    client = aredis.from_url(TEST_REDIS_URL)
    yield Clients(client)
    await client.aclose()


def test_compose_wraps_each_part_unchanged() -> None:
    source = compose("admit", "gate", "reserve")
    assert source.startswith("local function gate(KEYS, ARGV)\n")
    assert "\nend\nlocal function reserve(KEYS, ARGV)\n" in source
    assert source.endswith(open("app/lua/admit.lua", encoding="utf-8").read())


# --- admit ----------------------------------------------------------------------------


async def test_admit_reserves_when_the_gate_allows(clients: Clients, redis_db) -> None:
    resv = await clients.scripts.admit(ident(), "fp-a", 300)
    assert isinstance(resv, Reservation) and resv.amount == 300
    assert redis_db.zscore(RESERVATIONS_KEY, resv.id) is not None
    assert redis_db.hget(run_key("r1"), "reserved") == "300"
    assert redis_db.get(steps_key("r1")) == "1"
    assert redis_db.hget(fingerprints_key("r1"), "fp-a") == "1"


async def test_admit_breaker_refusal_reserves_nothing(clients: Clients, redis_db) -> None:
    for _ in range(LOOP["step_cap"]):
        resv = await clients.scripts.admit(ident(), None, 10)
        assert isinstance(resv, Reservation)
        await clients.scripts.finish(resv, 1)
    refused = await clients.scripts.admit(ident(), None, 10)
    assert isinstance(refused, GateResult)
    assert (refused.allowed, refused.reason, refused.opened_now) == (False, "step_cap", True)
    assert redis_db.zcard(RESERVATIONS_KEY) == 0
    assert redis_db.hget(run_key("r1"), "reserved") == "0"


async def test_admit_budget_rejection_still_counts_the_step(clients: Clients, redis_db) -> None:
    """As with gate.lua and reserve.lua run separately: the gate's step stays counted."""
    rejected = await clients.scripts.admit(ident(budget=100), "fp-a", 200)
    assert isinstance(rejected, Rejection)
    assert (rejected.level.name, rejected.limit, rejected.estimate) == ("run", 100, 200)
    assert redis_db.get(steps_key("r1")) == "1"
    assert redis_db.zcard(RESERVATIONS_KEY) == 0


# --- finish ---------------------------------------------------------------------------


async def test_finish_without_a_check_leaves_the_streak_alone(clients: Clients, redis_db) -> None:
    redis_db.hset(tool_calls_key("r1"), mapping={"fp": "t", "count": 2})
    resv = await clients.scripts.admit(ident(), None, 300)
    finished = await clients.scripts.finish(resv, 42)
    assert (finished.settle, finished.tool_calls, finished.breaker_opened) == (
        SettleResult.RELEASED,
        None,
        False,
    )
    assert redis_db.hgetall(tool_calls_key("r1")) == {"fp": "t", "count": "2"}
    assert redis_db.hget(run_key("r1"), "spent") == "42"


async def test_finish_opens_the_breaker_on_the_kth_identical_tool_call(
    clients: Clients, redis_db
) -> None:
    for i in range(1, 4):
        resv = await clients.scripts.admit(ident(), f"req-{i}", 300)
        finished = await clients.scripts.finish(resv, 100, check_tool_call=True, tool_call="t")
        assert finished.settle is SettleResult.RELEASED
        assert (finished.tool_calls, finished.breaker_opened) == (i, i == 3)
    assert redis_db.hget(breaker_key("r1"), "source") == "response_tool_calls"
    (opened,) = [f for _, f in redis_db.xrange(STREAM_KEY) if f["type"] == "breaker_open"]
    assert opened["spent"] == "300"  # read after this call's settle, as before
    refused = await clients.scripts.admit(ident(), "req-4", 300)
    assert isinstance(refused, GateResult) and refused.reason == "loop"


async def test_finish_without_a_tool_call_breaks_the_streak(clients: Clients, redis_db) -> None:
    redis_db.hset(tool_calls_key("r1"), mapping={"fp": "t", "count": 2})
    resv = await clients.scripts.admit(ident(), None, 300)
    finished = await clients.scripts.finish(resv, 1, check_tool_call=True, tool_call=None)
    assert (finished.tool_calls, finished.breaker_opened) == (0, False)
    assert not redis_db.exists(tool_calls_key("r1"))


async def test_a_duplicate_finish_still_checks_the_tool_call(clients: Clients, redis_db) -> None:
    resv = await clients.scripts.admit(ident(), None, 300)
    await clients.scripts.finish(resv, 5)
    again = await clients.scripts.finish(resv, 5, check_tool_call=True, tool_call="t")
    assert (again.settle, again.tool_calls) == (SettleResult.DUPLICATE, 1)
    assert redis_db.hget(run_key("r1"), "spent") == "5"  # not charged twice


# --- same effects as the separate scripts ---------------------------------------------

# (request fingerprint, estimate, actual, response tool call). Covers repeats below the
# threshold, a budget refusal (the step still counts), threshold alerts, the tool-call
# streak opening the breaker, and a refusal by the open breaker.
CALLS = [
    ("req-a", 300, 100, "t"),
    ("req-a", 300, 100, "t"),
    ("req-b", 9_000, 0, "t"),  # over the run budget: refused by the reserve
    ("req-c", 300, 150, "t"),  # third identical tool call: opens the breaker
    ("req-d", 300, 100, "t"),  # refused by the breaker
]


async def _run_separately(c: Clients, run: str) -> None:
    for fingerprint, estimate, actual, tool_call in CALLS:
        gate = await c.breaker.gate(run, "bot", fingerprint, "core")
        if not gate.allowed:
            continue
        resv = await c.budget.reserve(ident(run, budget=1_000), estimate)
        if isinstance(resv, Rejection):
            continue
        await c.budget.settle(resv, actual, {"how": "usage"})
        await c.breaker.record_tool_call(run, "bot", tool_call, "core")


async def _run_paired(c: Clients, run: str) -> None:
    for fingerprint, estimate, actual, tool_call in CALLS:
        resv = await c.scripts.admit(ident(run, budget=1_000), fingerprint, estimate)
        if isinstance(resv, Reservation):
            await c.scripts.finish(
                resv, actual, {"how": "usage"}, check_tool_call=True, tool_call=tool_call
            )


def _state(r: redis.Redis, run: str) -> dict:
    """Everything the calls wrote for ``run``, without timestamps and reservation ids."""
    breaker = r.hgetall(breaker_key(run))
    breaker.pop("opened_ms", None)
    history = [json.loads(e) for e in r.lrange(history_key(run), 0, -1)]
    for entry in history:
        entry.pop("at_ms", None)
    events = []
    for _, fields in r.xrange(STREAM_KEY):
        if fields.get("run") == run:
            fields.pop("run")  # differs by design: "sep" vs "pair"
            fields.pop("reservation", None)
            fields.pop("key", None)  # threshold_crossed names the level key (has the run)
            events.append(fields)
    return {
        "budget": r.hgetall(run_key(run)),
        "steps": r.get(steps_key(run)),
        "fingerprints": r.hgetall(fingerprints_key(run)),
        "streak": r.hgetall(tool_calls_key(run)),
        "breaker": breaker,
        "history": history,
        "stats": r.hgetall(run_stats_key(run)),
        "events": events,
    }


async def test_paired_scripts_have_the_same_effects_as_separate_ones(
    clients: Clients, redis_db
) -> None:
    await _run_separately(clients, "sep")
    # Agent and team budgets would carry over from the first run: start the second clean.
    shared = [
        k
        for p in ("am:b:agent:*", "am:b:team:*", "am:alert:agent:*", "am:alert:team:*")
        for k in redis_db.keys(p)
    ]
    if shared:
        redis_db.delete(*shared)
    await _run_paired(clients, "pair")
    separate, paired = _state(redis_db, "sep"), _state(redis_db, "pair")
    assert separate["breaker"]["reason"] == "loop"  # the sequence did reach the breaker
    assert separate["steps"] == "4"  # the call the open breaker refused is not a step
    assert paired == separate


# --- through the proxy ----------------------------------------------------------------


def test_a_proxied_call_makes_two_script_round_trips(redis_db: redis.Redis) -> None:
    app = create_app(make_settings(), upstream_transport=httpx.ASGITransport(app=mock_app))
    body = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
    with TestClient(app) as c:
        client = app.state.redis
        calls: Counter[str] = Counter()
        evalsha = client.evalsha

        async def counting(sha, numkeys, *args):
            calls[sha] += 1
            return await evalsha(sha, numkeys, *args)

        client.evalsha = counting
        for i in range(3):
            assert (
                c.post(
                    "/v1/chat/completions", json=body, headers={"X-AM-Run-Id": f"plain-{i}"}
                ).status_code
                == 200
            )
        for i in range(2):
            with c.stream(
                "POST",
                "/v1/chat/completions",
                json={**body, "stream": True},
                headers={"X-AM-Run-Id": f"stream-{i}"},
            ) as resp:
                assert resp.status_code == 200
                assert resp.read().rstrip().endswith(b"data: [DONE]")
        scripts = app.state.scripts
        sweep = app.state.budget._sweep.sha
    calls.pop(sweep, None)  # the background sweeper, if it ticked
    assert calls == {scripts._admit.sha: 5, scripts._finish.sha: 5}
