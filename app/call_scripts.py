"""The proxy's two Redis round trips per call: admit.lua and finish.lua.

Each proxied call used to run four scripts: gate, reserve, settle and the tool-call
record. A CPU profile put the four round trips at about a fifth of the proxy's CPU per
call, so they are paired:

- ``admit`` runs gate.lua then reserve.lua (before the call is forwarded).
- ``finish`` runs settle.lua then, when asked, toolcall.lua (after the response).

The paired scripts are composed from the existing files, not copies of them: each part's
source is wrapped, unchanged, in ``local function <name>(KEYS, ARGV) ... end`` in front
of the glue file, which slices its own KEYS and ARGV for each part. So gate, reserve,
settle and toolcall keep a single definition, and their own tests cover the logic.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import redis.asyncio as redis

from app.breaker import BreakerClient, GateResult
from app.budget import SETTLE_RESULTS, BudgetClient, Rejection, Reservation, SettleResult
from app.identity import Identity

_LUA_DIR = Path(__file__).parent / "lua"


def _source(name: str) -> str:
    return (_LUA_DIR / f"{name}.lua").read_text("utf-8")


def compose(main: str, *parts: str) -> str:
    """``main``'s source, preceded by each part wrapped as a local Lua function."""
    wrapped = [f"local function {part}(KEYS, ARGV)\n{_source(part)}\nend\n" for part in parts]
    return "".join(wrapped) + _source(main)


@dataclass(frozen=True, slots=True)
class Finished:
    settle: SettleResult
    tool_calls: int | None  # repetitions of the latest tool-call cycle; None: not checked
    breaker_opened: bool  # this response's tool call opened the breaker
    tool_call_cycle: int = 0  # calls per cycle (1: the same call in a row)


class CallScripts:
    def __init__(self, client: redis.Redis, budget: BudgetClient, breaker: BreakerClient) -> None:
        self._budget = budget
        self._breaker = breaker
        self._admit = client.register_script(compose("admit", "gate", "reserve"))
        self._finish = client.register_script(compose("finish", "settle", "toolcall"))

    async def admit(
        self,
        identity: Identity,
        fingerprint: str | None,
        estimate: int,
        now: datetime | None = None,
    ) -> GateResult | Rejection | Reservation:
        """Breaker gate, then budget reserve, atomically.

        Returns the refusing ``GateResult`` (nothing reserved), the refusing level's
        ``Rejection``, or the ``Reservation``.
        """
        gate_keys, gate_args = self._breaker.gate_call(
            identity.run_id, identity.agent, fingerprint, identity.team
        )
        reservation, resv_keys, resv_args = self._budget.reserve_call(identity, estimate, now)
        reply = await self._admit(
            keys=[*gate_keys, *resv_keys],
            args=[len(gate_keys), len(gate_args), *gate_args, *resv_args],
        )
        gate = self._breaker.gate_outcome(reply[0])
        if not gate.allowed:
            return gate
        return self._budget.reserve_outcome(reservation, reply[1])

    async def finish(
        self,
        reservation: Reservation,
        actual: int,
        details: Mapping[str, str | int] | None = None,
        *,
        check_tool_call: bool = False,
        tool_call: str | None = None,
    ) -> Finished:
        """Settle, then (with ``check_tool_call``) the response tool-call loop check.

        ``tool_call`` is the fingerprint of the response's first tool call, or None when
        the response had none (which breaks the streak).
        """
        keys, args = self._budget.settle_call(reservation, actual, details)
        all_keys: list[str] = [*keys]
        all_args: list[str | int] = [len(keys), len(args), *args]
        if check_tool_call:
            tc_keys, tc_args = self._breaker.tool_call_call(
                reservation.run_id, reservation.agent, tool_call, reservation.team
            )
            all_keys += tc_keys
            all_args += tc_args
        reply = await self._finish(keys=all_keys, args=all_args)
        settled = SETTLE_RESULTS[int(reply[0])]
        if not check_tool_call:
            return Finished(settled, None, False)
        streak = self._breaker.tool_call_outcome(reply[1:])
        return Finished(settled, streak.count, streak.opened, streak.cycle)
