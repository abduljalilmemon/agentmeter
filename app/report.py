"""GET /runs/{id}: one run's report, from keys the Lua scripts maintain (PLAN §6, M5).

Nothing here scans the event stream. The totals come from ``am:run:{id}:stats``
(settle.lua HINCRBYs it for every settled call), the money from the run's budget key,
and the breaker from ``am:brk:{id}`` plus the event list ``am:run:{id}:breaker``. All of
them expire with the run key.
"""

from __future__ import annotations

import json
from typing import Any

import redis.asyncio as redis

from app.breaker import agent_breaker_key, breaker_key, history_key, steps_key
from app.budget import run_key, run_stats_key
from app.config import MICRO_PER_USD

RECENT_RUNS_KEY = "am:runs"  # ZSET: run id -> its last call, ms (admit.lua)
RECENT_RUNS_MAX = 1000  # runs each recent-runs index keeps


def recent_runs_key(agent: str | None = None) -> str:
    """The recent-runs index: every run, or one agent's runs."""
    return f"{RECENT_RUNS_KEY}:agent:{agent}" if agent else RECENT_RUNS_KEY


def recent_runs_keys(agent: str | None) -> list[str]:
    """The indexes a call of ``agent`` is recorded in."""
    return [RECENT_RUNS_KEY, recent_runs_key(agent)] if agent else [RECENT_RUNS_KEY]


def _usd(micro: int) -> float:
    return micro / MICRO_PER_USD  # display only, as in the 429 bodies


def _s(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _hash(raw: dict[Any, Any]) -> dict[str, str]:
    return {_s(k): _s(v) for k, v in raw.items()}


def _int(fields: dict[str, str], name: str) -> int:
    return int(fields.get(name, "0"))


async def run_report(client: redis.Redis, run_id: str) -> dict[str, Any] | None:
    """The run's report, or None if Redis knows nothing about the run."""
    async with client.pipeline(transaction=True) as pipe:
        pipe.hgetall(run_stats_key(run_id))
        pipe.hgetall(run_key(run_id))
        pipe.hgetall(breaker_key(run_id))
        pipe.lrange(history_key(run_id), 0, -1)
        pipe.get(steps_key(run_id))
        stats_raw, budget_raw, breaker_raw, history_raw, steps = await pipe.execute()
    stats, budget, breaker = _hash(stats_raw), _hash(budget_raw), _hash(breaker_raw)
    if not (stats or budget or breaker or history_raw):
        return None

    prompt, completion = _int(stats, "prompt_tokens"), _int(stats, "completion_tokens")
    cached = _int(stats, "cached_tokens")
    cost, estimate = _int(stats, "cost_micro"), _int(stats, "estimate_micro")
    limit = int(budget["limit"]) if "limit" in budget else None
    spent, reserved = _int(budget, "spent"), _int(budget, "reserved")
    events = []
    for entry in history_raw:
        try:
            events.append(json.loads(_s(entry)))
        except ValueError:
            continue
    for event in events:
        for name in ("steps", "count", "at_ms"):
            if name in event:
                event[name] = int(event[name])

    return {
        "run_id": run_id,
        "agent": stats.get("agent"),
        "team": stats.get("team"),
        "calls": _int(stats, "calls"),
        "steps": int(steps or 0),
        "tokens": {
            "prompt": prompt,
            "completion": completion,
            "total": prompt + completion,
            "cached": cached,  # of the prompt tokens, served from the provider's cache
        },
        "cost_usd": _usd(cost),
        "cost_micro": cost,
        "estimate_usd": _usd(estimate),
        "estimate_micro": estimate,
        "limit_usd": None if limit is None else _usd(limit),
        "limit_micro": limit,
        "spent_usd": _usd(spent),
        "spent_micro": spent,
        "reserved_usd": _usd(reserved),
        "reserved_micro": reserved,
        "breaker": {
            "state": ("half_open" if "probe_ms" in breaker else "open") if breaker else "closed",
            "reason": breaker.get("reason"),
            "source": breaker.get("source"),
            "steps": int(breaker["steps"]) if "steps" in breaker else None,
            "opened_ms": int(breaker["opened_ms"]) if "opened_ms" in breaker else None,
            "probe_ms": int(breaker["probe_ms"]) if "probe_ms" in breaker else None,
        },
        "breaker_events": events,
    }


def runs_cursor(last_call_ms: int, run_id: str) -> str:
    """Where a page of recent runs ended: its last run's last call and id."""
    return f"{last_call_ms}:{run_id}"


async def _runs_page(
    client: redis.Redis, key: str, count: int, before: str | None
) -> tuple[list[tuple[Any, float]], str | None]:
    """``count`` index entries after the cursor ``before`` (newest first), and the
    cursor of the next page (None: this was the last). Runs that share a millisecond
    are ordered by id, newest-first order taking the larger id first, so the ones the
    cursor's page already had are skipped by id."""
    # One more than asked for: whether there is a next page at all.
    if before is None:
        rows = await client.zrevrange(key, 0, count, withscores=True)
    else:
        ms, _, after = before.partition(":")
        ties = await client.zcount(key, ms, ms)  # at most this many to skip
        rows = await client.zrange(
            key,
            ms,
            "-inf",
            desc=True,
            byscore=True,
            offset=0,
            num=count + 1 + ties,
            withscores=True,
        )
        rows = [(r, s) for r, s in rows if int(s) != int(ms) or _s(r) < after]
    if len(rows) <= count:
        return rows, None
    rows = rows[:count]
    last, score = rows[-1]
    return rows, runs_cursor(int(score), _s(last))


async def recent_runs(
    client: redis.Redis, count: int, agent: str | None = None, before: str | None = None
) -> tuple[list[dict[str, Any]], str | None]:
    """The newest ``count`` runs (or ``agent``'s), most recent call first: when, the
    agent and team, calls settled, steps, the run's money and its breaker. The breaker's
    ``agent_open`` says the run's agent breaker is open: every call of the run is refused
    then, whatever the run's own state. Runs whose data has expired are left out.

    ``before`` (a previous page's cursor) gives the runs after that page; the cursor of
    the next page is returned with them (None: no older runs). A run that makes a call
    meanwhile moves to the top, so it isn't on the later pages."""
    rows, older = await _runs_page(client, recent_runs_key(agent), count, before)
    async with client.pipeline(transaction=False) as pipe:
        for run_id, _ in rows:
            run_id = _s(run_id)
            pipe.hmget(run_stats_key(run_id), "agent", "team", "calls")
            pipe.hmget(run_key(run_id), "limit", "spent", "reserved")
            pipe.hmget(breaker_key(run_id), "reason", "probe_ms")
            pipe.get(steps_key(run_id))  # a run refused for budget has nothing else
        replies = await pipe.execute()
    named = (replies[4 * i][0] for i in range(len(rows)))
    agents = sorted({_s(a) if a is not None else agent for a in named} - {None, ""})
    stopped: set[str] = set()
    if agents:
        async with client.pipeline(transaction=False) as pipe:
            for name in agents:
                pipe.exists(agent_breaker_key(name))
            stopped = {n for n, on in zip(agents, await pipe.execute(), strict=True) if on}
    runs = []
    for i, (run_id, score) in enumerate(rows):
        stats, budget, breaker, steps = replies[4 * i : 4 * i + 4]
        if steps is None and not any(v is not None for v in (*stats, *budget, *breaker)):
            continue  # expired
        (run_agent, team, calls), (limit, spent, reserved) = stats, budget
        reason, probe_ms = breaker
        state = "closed" if reason is None else "half_open" if probe_ms is not None else "open"
        run_agent = _s(run_agent) if run_agent is not None else agent
        runs.append(
            {
                "run_id": _s(run_id),
                "last_call_ms": int(score),
                "agent": run_agent,
                "team": _s(team) if team is not None else None,
                "calls": int(calls or 0),
                "steps": int(steps or 0),
                "limit_micro": int(limit) if limit is not None else None,
                "spent_micro": int(spent or 0),
                "reserved_micro": int(reserved or 0),
                "breaker": {
                    "state": state,
                    "reason": _s(reason) if reason else None,
                    "agent_open": run_agent in stopped,
                },
            }
        )
    return runs, older
