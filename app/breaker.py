"""Per-run circuit breaker, step cap and loop detection (PLAN §3.2, §3.3).

Keys (all expire with the run's budget key, ``now + run_ttl_seconds``):

    am:brk:{run_id}     the breaker: present = OPEN. Fields: reason (loop | step_cap),
                        source (request_repeats | response_tool_calls | step_cap),
                        steps, opened_ms, and probe_ms + probe_id while HALF-OPEN
    am:steps:{run_id}   calls that passed the breaker check (step_cap + 1 opens it)
    am:fp:{run_id}      hash: request fingerprint -> times seen (repeat_threshold opens)
    am:tch:{run_id}     the run's last response tool-call fingerprints (a list, newest
                        first): the same call, or a cycle of calls, repeated opens it
    am:agbrk:{agent}    the agent's breaker: present = every run of the agent is refused.
                        Fields: reason (runs_stopped), runs, opened_ms, last_run. It
                        expires after loop.agent_breaker.open_seconds.
    am:agtrips:{agent}  ZSET: run id -> when its breaker last opened (ms), trimmed to
                        loop.agent_breaker.window_seconds (agenttrip.lua)

``gate`` (gate.lua) runs before the budget reserve. ``record_tool_call`` (toolcall.lua)
runs after a successful response. Both are atomic, so concurrent calls on any number of
replicas see one count. ``reset`` clears all four keys and never touches budget keys.

Half-open (``loop.cooldown_seconds`` > 0): ``cooldown_seconds`` after a loop opened the
breaker, gate.lua lets one call through as a probe and marks the breaker with its
``probe_ms``. Other calls are refused while the probe is out. The probe passes the same
checks as any call, so repeating a looping request reopens the breaker at once. Once its
response is in, probe.lua (in finish.lua) closes the breaker, or reopens it if the
response's tool call repeats the loop. A probe that failed or was cut releases the mark,
and the next call probes. A step-cap breaker never goes half-open.

Agent breaker (``loop.agent_breaker.runs`` > 0): every time a run's breaker opens, the
script that opens it also runs agenttrip.lua, which counts the run in its agent's trip
set. ``runs`` distinct runs within ``window_seconds`` open the agent's breaker for
``open_seconds``: gate.lua then refuses every call of that agent (reason ``agent``)
before it counts a step. ``reset_agent`` closes it early.

The proxy itself doesn't call ``gate`` and ``record_tool_call`` on their own: it runs
gate.lua together with reserve.lua, and settle.lua together with toolcall.lua, as one
script each (app/call_scripts.py), so a call costs two Redis round trips, not four.
"""

from __future__ import annotations

import enum
import json
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import redis.asyncio as redis

from app.budget import run_key
from app.config import LoopLimits, Settings
from app.events import AUDIT_KEY, STREAM_KEY
from app.lua_source import compose

_INT_FIELDS = frozenset({"steps", "opened_ms"})


def breaker_key(run_id: str) -> str:
    return f"am:brk:{run_id}"


def steps_key(run_id: str) -> str:
    return f"am:steps:{run_id}"


def fingerprints_key(run_id: str) -> str:
    return f"am:fp:{run_id}"


def tool_calls_key(run_id: str) -> str:
    """The response tool-call history (toolcall.lua). A list, under a new name: the old
    ``am:tc:{run}`` was a hash, and replicas on the old code may still write it."""
    return f"am:tch:{run_id}"


def legacy_tool_calls_key(run_id: str) -> str:
    """The pre-cycle streak (a hash). Only deleted by ``reset``; otherwise it expires."""
    return f"am:tc:{run_id}"


def agent_breaker_key(agent: str) -> str:
    return f"am:agbrk:{agent}"


def agent_trips_key(agent: str) -> str:
    return f"am:agtrips:{agent}"


def _agent_keys(agent: str | None) -> list[str]:
    # A run without an agent has nothing to count: the scripts skip these keys (agent
    # ""), but Redis still needs real key names.
    return [agent_breaker_key(agent or ""), agent_trips_key(agent or "")]


def history_key(run_id: str) -> str:
    """Breaker events for the run report: JSON entries, the last HISTORY_LEN."""
    return f"am:run:{run_id}:breaker"


HISTORY_LEN = 20  # also hard-coded in gate.lua / toolcall.lua (LTRIM -20 -1)


def _s(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _hash(flat: list[Any]) -> dict[str, str | int]:
    """A hash returned by a script as HGETALL's flat field, value list."""
    return {_s(flat[i]): _s(flat[i + 1]) for i in range(0, len(flat), 2)}


def _pairs(audit: Mapping[str, str] | None) -> list[str]:
    """Audit fields as the scripts' trailing field, value ARGV pairs."""
    return [str(x) for k, v in (audit or {}).items() for x in (k, v)]


@dataclass(frozen=True, slots=True)
class GateResult:
    allowed: bool
    reason: str | None  # "loop" | "step_cap" when refused
    spent: int  # the run's spent micro-USD (for the 429 body)
    steps: int
    repeats: int  # times this request's fingerprint has been seen, this call included
    opened_now: bool  # this call opened the breaker
    retry_after_ms: int | None = None  # refused: when a call may go (None: reset only)
    probe: str = ""  # allowed as the half-open breaker's probe: its marker
    agent_opened: bool = False  # opening the run's breaker also opened the agent's


@dataclass(frozen=True, slots=True)
class ToolCallResult:
    count: int  # repetitions in a row of the latest cycle of tool calls
    opened: bool  # this response's tool call opened the breaker
    cycle: int  # calls per cycle (1: the same call repeated; 0: no tool call)
    agent_opened: bool = False  # opening the run's breaker also opened the agent's


class ProbeResult(enum.Enum):
    STALE = 0  # the breaker moved on (reset, reopened, a newer probe): nothing changed
    CLOSED = 1
    REOPENED = 2
    RELEASED = 3  # the probe failed or was cut: still open, the next call probes


@dataclass(frozen=True, slots=True)
class ResetResult:
    breaker: dict[str, str | int] | None  # the breaker's fields before the reset, if open
    steps: int


@dataclass(frozen=True, slots=True)
class AgentResetResult:
    breaker: dict[str, str | int] | None  # the agent breaker's fields, if it was open
    runs: int  # stopped runs that were counted in the window


class BreakerClient:
    def __init__(self, client: redis.Redis, settings: Settings) -> None:
        self._redis = client
        self._settings = settings
        self._gate = client.register_script(compose("gate", "agenttrip"))
        self._toolcall = client.register_script(compose("toolcall", "agenttrip"))
        self._reset = client.register_script(compose("reset"))
        self._agent_reset = client.register_script(compose("agentreset"))

    def limits(self, agent: str | None) -> LoopLimits:
        return self._settings.loop.limits_for(agent)

    def _expire_at(self) -> int:
        return int(time.time()) + self._settings.run_ttl_seconds

    def _agent_args(self, limits: LoopLimits) -> list[int | str]:
        """agenttrip.lua's settings: runs, window ms, open ms."""
        cfg = self._settings.loop.agent_breaker
        return [limits.agent_breaker_runs, cfg.window_seconds * 1000, cfg.open_seconds * 1000]

    def gate_call(
        self,
        run_id: str,
        agent: str | None,
        fingerprint: str | None,
        team: str | None = None,
        call_id: str | None = None,
    ) -> tuple[list[str], list[int | str]]:
        """gate.lua's keys and args (also used by admit.lua, app/call_scripts.py).

        ``call_id`` becomes the probe's marker if the call is a half-open probe: the
        reservation id when there is one, otherwise a fresh random id.
        """
        limits = self.limits(agent)
        keys = [
            breaker_key(run_id),
            steps_key(run_id),
            fingerprints_key(run_id),
            run_key(run_id),
            STREAM_KEY,
            history_key(run_id),
            *_agent_keys(agent),
        ]
        args: list[int | str] = [
            limits.step_cap,
            limits.repeat_threshold,
            fingerprint or "",
            self._expire_at(),
            self._settings.events.stream_maxlen,
            run_id,
            agent or "",
            team or "",
            limits.cooldown_seconds * 1000,
            self.probe_lease_ms,
            *self._agent_args(limits),
            call_id or uuid.uuid4().hex,
        ]
        return keys, args

    @property
    def probe_lease_ms(self) -> int:
        """How long a probe may be out before another call probes: the longest an
        upstream call waits (a stream's chunks can outlast it; its result then counts
        for nothing)."""
        return int(self._settings.upstream_timeout_seconds * 1000)

    @staticmethod
    def gate_outcome(result: list) -> GateResult:
        if int(result[0]) == 1:
            _, steps, repeats, probe = result
            return GateResult(True, None, 0, int(steps), int(repeats), False, None, _s(probe))
        _, reason, spent, steps, repeats, new, retry, agent_opened = result
        retry_ms = int(retry)
        return GateResult(
            False,
            _s(reason),
            int(spent),
            int(steps),
            int(repeats),
            bool(int(new)),
            retry_ms if retry_ms >= 0 else None,
            agent_opened=bool(int(agent_opened)),
        )

    async def gate(
        self,
        run_id: str,
        agent: str | None,
        fingerprint: str | None,
        team: str | None = None,
    ) -> GateResult:
        keys, args = self.gate_call(run_id, agent, fingerprint, team)
        return self.gate_outcome(await self._gate(keys=keys, args=args))

    def tool_call_call(
        self,
        run_id: str,
        agent: str | None,
        fingerprint: str | None,
        team: str | None = None,
    ) -> tuple[list[str], list[int | str]]:
        """toolcall.lua's keys and args (also used by finish.lua, app/call_scripts.py)."""
        keys = [
            tool_calls_key(run_id),
            breaker_key(run_id),
            STREAM_KEY,
            run_key(run_id),
            history_key(run_id),
            *_agent_keys(agent),
        ]
        limits = self.limits(agent)
        args: list[int | str] = [
            fingerprint or "",
            limits.consecutive_tool_calls,
            self._expire_at(),
            self._settings.events.stream_maxlen,
            run_id,
            agent or "",
            team or "",
            limits.max_cycle,
            *self._agent_args(limits),
        ]
        return keys, args

    def probe_call(
        self,
        run_id: str,
        agent: str | None,
        probe: str,
        completed: bool,
        team: str | None = None,
    ) -> tuple[list[str], list[int | str]]:
        """probe.lua's keys and args, without the two finish.lua appends."""
        keys = [
            breaker_key(run_id),
            STREAM_KEY,
            run_key(run_id),
            history_key(run_id),
            *_agent_keys(agent),
        ]
        args: list[int | str] = [
            probe,
            "1" if completed else "0",
            self._expire_at(),
            self._settings.events.stream_maxlen,
            run_id,
            agent or "",
            team or "",
            *self._agent_args(self.limits(agent)),
        ]
        return keys, args

    @staticmethod
    def tool_call_outcome(result: list) -> ToolCallResult:
        count, opened, cycle, agent_opened = (int(x) for x in result)
        return ToolCallResult(count, bool(opened), cycle, bool(agent_opened))

    async def record_tool_call(
        self,
        run_id: str,
        agent: str | None,
        fingerprint: str | None,
        team: str | None = None,
    ) -> ToolCallResult:
        """Record the response's tool call and check the history for a repeated cycle."""
        keys, args = self.tool_call_call(run_id, agent, fingerprint, team)
        return self.tool_call_outcome(await self._toolcall(keys=keys, args=args))

    async def reset(self, run_id: str, audit: Mapping[str, str] | None = None) -> ResetResult:
        """Close the breaker and forget the step count and fingerprints (not the money).

        reset.lua also writes an ``admin_action`` event, with ``audit`` (who asked: via,
        token, client) and the state before, in the same atomic step."""
        keys = [
            breaker_key(run_id),
            steps_key(run_id),
            fingerprints_key(run_id),
            tool_calls_key(run_id),
            legacy_tool_calls_key(run_id),
            history_key(run_id),
            AUDIT_KEY,
        ]
        # The report's breaker history keeps the reset too (beyond the spec: who reads
        # the history should see why an open breaker is closed again).
        entry = json.dumps({"event": "reset", "at_ms": int(time.time() * 1000)})
        args = [
            entry,
            HISTORY_LEN,
            self._expire_at(),
            self._settings.events.audit_maxlen,
            run_id,
            *_pairs(audit),
        ]
        breaker, steps = await self._reset(keys=keys, args=args)
        fields: dict[str, str | int] = _hash(breaker)
        for name in _INT_FIELDS & fields.keys():
            fields[name] = int(fields[name])
        return ResetResult(fields or None, int(steps or 0))

    async def reset_agent(
        self, agent: str, audit: Mapping[str, str] | None = None
    ) -> AgentResetResult:
        """Close the agent's breaker and forget its stopped runs. Each run's own breaker
        is left as it is: reset those one by one. Writes an ``admin_action`` event, like
        ``reset``."""
        keys = [agent_breaker_key(agent), agent_trips_key(agent), AUDIT_KEY]
        args = [self._settings.events.audit_maxlen, agent, *_pairs(audit)]
        breaker, runs = await self._agent_reset(keys=keys, args=args)
        fields: dict[str, str | int] = _hash(breaker)
        for name in ("runs", "opened_ms"):
            if name in fields:
                fields[name] = int(fields[name])
        return AgentResetResult(fields or None, int(runs))

    async def agent_breaker(self, agent: str) -> dict[str, str | int] | None:
        """The agent breaker's fields plus ``closes_in_ms``, or None when it's closed."""
        async with self._redis.pipeline(transaction=False) as pipe:
            pipe.hgetall(agent_breaker_key(agent))
            pipe.pttl(agent_breaker_key(agent))
            breaker, ttl = await pipe.execute()
        if not breaker:
            return None
        fields: dict[str, str | int] = {_s(k): _s(v) for k, v in breaker.items()}
        for name in ("runs", "opened_ms"):
            if name in fields:
                fields[name] = int(fields[name])
        fields["closes_in_ms"] = max(int(ttl), 0)
        return fields
