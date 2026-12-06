"""Per-run circuit breaker, step cap and loop detection (PLAN §3.2, §3.3).

Keys (all expire with the run's budget key, ``now + run_ttl_seconds``):

    am:brk:{run_id}     the breaker: present = OPEN. Fields: reason (loop | step_cap),
                        source (request_repeats | response_tool_calls | step_cap),
                        steps, opened_ms
    am:steps:{run_id}   calls that passed the breaker check (step_cap + 1 opens it)
    am:fp:{run_id}      hash: request fingerprint -> times seen (repeat_threshold opens)
    am:tch:{run_id}     the run's last response tool-call fingerprints (a list, newest
                        first): the same call, or a cycle of calls, repeated opens it

``gate`` (gate.lua) runs before the budget reserve. ``record_tool_call`` (toolcall.lua)
runs after a successful response. Both are atomic, so concurrent calls on any number of
replicas see one count. ``reset`` clears all four keys and never touches budget keys.

The proxy itself doesn't call ``gate`` and ``record_tool_call`` on their own: it runs
gate.lua together with reserve.lua, and settle.lua together with toolcall.lua, as one
script each (app/call_scripts.py), so a call costs two Redis round trips, not four.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import redis.asyncio as redis

from app.budget import run_key
from app.config import LoopLimits, Settings
from app.events import STREAM_KEY

_LUA_DIR = Path(__file__).parent / "lua"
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


def history_key(run_id: str) -> str:
    """Breaker events for the run report: JSON entries, the last HISTORY_LEN."""
    return f"am:run:{run_id}:breaker"


HISTORY_LEN = 20  # also hard-coded in gate.lua / toolcall.lua (LTRIM -20 -1)


def _s(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


@dataclass(frozen=True, slots=True)
class GateResult:
    allowed: bool
    reason: str | None  # "loop" | "step_cap" when refused
    spent: int  # the run's spent micro-USD (for the 429 body)
    steps: int
    repeats: int  # times this request's fingerprint has been seen, this call included
    opened_now: bool  # this call opened the breaker


@dataclass(frozen=True, slots=True)
class ToolCallResult:
    count: int  # repetitions in a row of the latest cycle of tool calls
    opened: bool  # this response's tool call opened the breaker
    cycle: int  # calls per cycle (1: the same call repeated; 0: no tool call)


@dataclass(frozen=True, slots=True)
class ResetResult:
    breaker: dict[str, str | int] | None  # the breaker's fields before the reset, if open
    steps: int


class BreakerClient:
    def __init__(self, client: redis.Redis, settings: Settings) -> None:
        self._redis = client
        self._settings = settings
        self._gate = client.register_script((_LUA_DIR / "gate.lua").read_text("utf-8"))
        self._toolcall = client.register_script((_LUA_DIR / "toolcall.lua").read_text("utf-8"))

    def limits(self, agent: str | None) -> LoopLimits:
        return self._settings.loop.limits_for(agent)

    def _expire_at(self) -> int:
        return int(time.time()) + self._settings.run_ttl_seconds

    def gate_call(
        self,
        run_id: str,
        agent: str | None,
        fingerprint: str | None,
        team: str | None = None,
    ) -> tuple[list[str], list[int | str]]:
        """gate.lua's keys and args (also used by admit.lua, app/call_scripts.py)."""
        limits = self.limits(agent)
        keys = [
            breaker_key(run_id),
            steps_key(run_id),
            fingerprints_key(run_id),
            run_key(run_id),
            STREAM_KEY,
            history_key(run_id),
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
        ]
        return keys, args

    @staticmethod
    def gate_outcome(result: list) -> GateResult:
        if int(result[0]) == 1:
            return GateResult(True, None, 0, int(result[1]), int(result[2]), False)
        _, reason, spent, steps, repeats, new = result
        return GateResult(False, _s(reason), int(spent), int(steps), int(repeats), bool(int(new)))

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
        ]
        return keys, args

    @staticmethod
    def tool_call_outcome(result: list) -> ToolCallResult:
        count, opened, cycle = (int(x) for x in result)
        return ToolCallResult(count, bool(opened), cycle)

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

    async def reset(self, run_id: str) -> ResetResult:
        """Close the breaker and forget the step count and fingerprints (not the money)."""
        keys = [breaker_key(run_id), steps_key(run_id), fingerprints_key(run_id)]
        # The report's breaker history keeps the reset too (beyond the spec: who reads
        # the history should see why an open breaker is closed again).
        entry = json.dumps({"event": "reset", "at_ms": int(time.time() * 1000)})
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.hgetall(breaker_key(run_id))
            pipe.get(steps_key(run_id))
            pipe.delete(*keys, tool_calls_key(run_id), legacy_tool_calls_key(run_id))
            pipe.rpush(history_key(run_id), entry)
            pipe.ltrim(history_key(run_id), -HISTORY_LEN, -1)
            pipe.expireat(history_key(run_id), self._expire_at())
            breaker, steps, *_ = await pipe.execute()
        fields: dict[str, str | int] = {_s(k): _s(v) for k, v in breaker.items()}
        for name in _INT_FIELDS & fields.keys():
            fields[name] = int(fields[name])
        return ResetResult(fields or None, int(steps or 0))
