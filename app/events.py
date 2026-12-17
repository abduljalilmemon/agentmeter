"""The event stream (PLAN §3, step 7) and alert formatting (PLAN §3.4).

One Redis Stream, ``am:events``, written only from inside the Lua scripts, so an event
exists exactly when the state change it describes happened:

    call_settled       settle.lua   every settled call (M5 builds the run report from it)
                                    fields: run, agent, team, model, prompt_tokens,
                                    completion_tokens, cost_micro, estimate_micro, how,
                                    reservation, reservation_state (released | gone)
    threshold_crossed  settle.lua   a budget level's ``spent`` reached a threshold; once per
                                    (level key, threshold), guarded by a SET NX flag
                                    fields: level, key, threshold_bp, spent, limit, run,
                                    agent, team
    breaker_open       gate.lua,    a run's breaker opened
                       toolcall.lua fields: run, agent, team, reason, source, spent, and
                       probe.lua    steps (gate: request repeats, step cap) or count and
                                    cycle (toolcall: a repeated cycle of tool calls)
                       agenttrip.lua  with level=agent: an agent's breaker opened
                                    fields: level, agent, team, run (the last run stopped),
                                    reason (runs_stopped), runs, open_ms
    breaker_closed     probe.lua    a half-open probe closed a run's breaker
    threshold_committed reserve.lua  early warning: a level's spent + reserved reached an
                                    alerts.committed_thresholds value; once per (level
                                    key, threshold), flag am:alert:committed:...
                                    fields: level, key, threshold_bp, committed, limit,
                                    run, agent, team

Every field is a string; money is integer micro-USD, thresholds integer basis points.
Each XADD uses ``MAXLEN ~ events.stream_maxlen``.

Threshold flags: ``am:alert:{level key without am:b:}:{bp}``, for example
``am:alert:run:r1:5000``. A flag expires with its budget key (the run TTL, or the end
of the agent's day / team's month plus grace).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import redis.asyncio as redis

STREAM_KEY = "am:events"
ALERTS_GROUP = "am:alerts"
DEAD_LETTER_KEY = "am:alerts:dead"
AUDIT_KEY = "am:audit"  # admin_action events, capped by events.audit_maxlen (0: never)

CALL_SETTLED = "call_settled"
THRESHOLD_CROSSED = "threshold_crossed"
THRESHOLD_COMMITTED = "threshold_committed"
BREAKER_OPEN = "breaker_open"
ADMIN_ACTION = "admin_action"  # in am:audit: run_reset, agent_reset, alerts_replayed
ADMIN_DENIED = "admin_denied"  # in am:audit: a read-only operator asked for an action
ALERT_TYPES = frozenset({THRESHOLD_CROSSED, THRESHOLD_COMMITTED, BREAKER_OPEN})
AUDIT_ACTIONS = frozenset({"run_reset", "agent_reset", "alerts_replayed"})
# A filtered audit read pages back through am:audit this many entries at a time, and
# stops after this many (then ``next`` says where to go on), so one request stays cheap.
AUDIT_SCAN_BATCH = 500
AUDIT_SCAN_MAX = 10_000

BPS = 10_000
_BUDGET_PREFIX = "am:b:"


async def add_audit(client: redis.Redis, maxlen: int, event: Mapping[str, Any]) -> None:
    """XADD an event to am:audit, trimmed to ``maxlen`` (events.audit_maxlen; 0: never)."""
    if maxlen:
        await client.xadd(AUDIT_KEY, dict(event), maxlen=maxlen, approximate=True)
    else:
        await client.xadd(AUDIT_KEY, dict(event))


async def read_audit(
    client: redis.Redis,
    count: int,
    before: str | None = None,
    operator: str | None = None,
    action: str | None = None,
) -> tuple[list[dict[str, str]], str | None]:
    """Up to ``count`` audit entries older than the id ``before``, newest first, of one
    ``operator`` and/or ``action`` if given (refused attempts included). Also the id to
    pass as ``before`` for the next page, or None when nothing older is left.

    A stream can't be filtered in Redis, so a filtered read pages back through it and
    stops after AUDIT_SCAN_MAX entries; ``next`` is then the last entry looked at, so the
    next page goes on from there, even when this one found fewer than ``count``."""
    filtered = operator is not None or action is not None
    newest = f"({before}" if before else "+"
    entries: list[dict[str, str]] = []
    last: str | None = None
    scanned = 0
    while len(entries) < count and scanned < AUDIT_SCAN_MAX:
        batch = min(AUDIT_SCAN_BATCH, AUDIT_SCAN_MAX - scanned) if filtered else count
        rows = await client.xrevrange(AUDIT_KEY, max=newest, min="-", count=batch)
        for i, (entry_id, raw) in enumerate(rows):
            fields = decode(raw)
            last = _str(entry_id)
            scanned += 1
            if (operator is None or fields.get("operator") == operator) and (
                action is None or fields.get("action") == action
            ):
                entries.append({"id": last, **fields})
                if len(entries) == count:
                    if i == len(rows) - 1 and len(rows) < batch:
                        return entries, None  # the page ended with the stream
                    return entries, last
        if len(rows) < batch:
            return entries, None  # the start of the stream
        newest = f"({last}"
    return entries, last


async def read_dead_letters(
    client: redis.Redis, count: int, before: str | None = None
) -> tuple[list[dict[str, str]], str | None]:
    """Up to ``count`` dead-lettered alerts older than the id ``before``, newest first,
    each with its ``id``, stored fields and ``text`` (what a replay posts, without
    ``(replayed)``). Also the id to pass as ``before`` for the next page, or None."""
    newest = f"({before}" if before else "+"
    rows = await client.xrevrange(DEAD_LETTER_KEY, max=newest, min="-", count=count + 1)
    entries = []
    for entry_id, raw in rows[:count]:
        fields = decode(raw)
        entries.append({"id": _str(entry_id), **fields, "text": dead_letter_text(fields)})
    return entries, (entries[-1]["id"] if len(rows) > count else None)


def threshold_flag_key(level_key: str, bp: int) -> str:
    return f"am:alert:{level_key.removeprefix(_BUDGET_PREFIX)}:{bp}"


def threshold_reached(spent: int, limit: int, bp: int) -> bool:
    """Reference rule (settle.lua implements the same, without large products)."""
    return limit > 0 and spent * BPS >= limit * bp


def format_usd(micro: int) -> str:
    """Integer micro-USD as a USD string, without floats: 1_234_500 -> '$1.2345'."""
    sign = "-" if micro < 0 else ""
    whole, frac = divmod(abs(micro), 1_000_000)
    frac_s = f"{frac:06d}".rstrip("0")
    frac_s = frac_s.ljust(2, "0")
    return f"{sign}${whole}.{frac_s}"


def format_bp(bp: int) -> str:
    """Basis points as a percentage string: 5000 -> '50%', 1250 -> '12.5%'."""
    whole, frac = divmod(bp, 100)
    return f"{whole}%" if frac == 0 else f"{whole}.{f'{frac:02d}'.rstrip('0')}%"


def _str(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


def decode(fields: Mapping[Any, Any]) -> dict[str, str]:
    return {_str(k): _str(v) for k, v in fields.items()}


def _int(fields: Mapping[str, str], name: str) -> int:
    try:
        return int(fields.get(name, "0"))
    except ValueError:
        return 0


def _after(fields: Mapping[str, str]) -> str:
    if "count" in fields:  # response side: identical tool calls in a row
        return f"{_int(fields, 'count')} identical tool calls in a row"
    return f"{_int(fields, 'steps')} steps"


def _who(fields: Mapping[str, str]) -> str:
    parts = [f"run `{fields.get('run', '?')}`"]
    if fields.get("agent"):
        parts.append(f"agent `{fields['agent']}`")
    if fields.get("team"):
        parts.append(f"team `{fields['team']}`")
    return ", ".join(parts)


def alert_text(fields: Mapping[str, str], entry_id: str | None = None) -> str:
    """Slack-compatible message text for an alert event.

    With ``entry_id`` (the am:events stream id) the text ends with ``(event <id>)``, so a
    duplicate delivery (at least once) can be recognized as the same alert.
    """
    text = _alert_text(fields)
    return f"{text} (event {entry_id})" if entry_id else text


def dead_letter_text(fields: Mapping[str, str]) -> str:
    """A dead letter's alert text, with the original am:events id (not the dead letter's)."""
    alert = {k: v for k, v in fields.items() if k not in ("event_id", "attempts")}
    return alert_text(alert, fields.get("event_id"))


def _alert_text(fields: Mapping[str, str]) -> str:
    kind = fields.get("type")
    if kind == THRESHOLD_CROSSED:
        spent, limit = _int(fields, "spent"), _int(fields, "limit")
        key = fields.get("key", "").removeprefix(_BUDGET_PREFIX)
        return (
            f":warning: AgentMeter: {fields.get('level', '?')} budget `{key}` crossed "
            f"{format_bp(_int(fields, 'threshold_bp'))}: spent {format_usd(spent)} of "
            f"{format_usd(limit)} (last call: {_who(fields)})"
        )
    if kind == THRESHOLD_COMMITTED:
        committed, limit = _int(fields, "committed"), _int(fields, "limit")
        key = fields.get("key", "").removeprefix(_BUDGET_PREFIX)
        return (
            f":hourglass: AgentMeter: {fields.get('level', '?')} budget `{key}` is "
            f"{format_bp(_int(fields, 'threshold_bp'))} committed: spent plus calls in "
            f"progress {format_usd(committed)} of {format_usd(limit)} (last call: "
            f"{_who(fields)})"
        )
    if kind == BREAKER_OPEN and fields.get("level") == "agent":
        agent = fields.get("agent", "?")
        minutes = _int(fields, "open_ms") // 60_000
        return (
            f":no_entry: AgentMeter: agent `{agent}` STOPPED: {fields.get('runs', '?')} of "
            f"its runs were stopped recently (last: {fields.get('run', '?')}). Every call "
            f"of the agent is refused for {minutes} min. "
            f"Reset: POST /admin/agents/{agent}/reset"
        )
    if kind == BREAKER_OPEN:
        run = fields.get("run", "?")
        return (
            f":no_entry: AgentMeter: circuit breaker OPEN for {_who(fields)}: "
            f"reason {fields.get('reason', '?')} ({fields.get('source', '?')}) after "
            f"{_after(fields)}, spent {format_usd(_int(fields, 'spent'))}. "
            f"Reset: POST /admin/runs/{run}/reset"
        )
    return f"AgentMeter event {kind}: {dict(fields)}"
