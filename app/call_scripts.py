"""The proxy's two Redis round trips per call: admit.lua and finish.lua.

Each proxied call used to run four scripts: gate, reserve, settle and the tool-call
record. A CPU profile put the four round trips at about a fifth of the proxy's CPU per
call, so they are paired:

- ``admit`` runs gate.lua then reserve.lua (before the call is forwarded).
- ``finish`` runs settle.lua then, when asked, toolcall.lua, then, for a half-open
  breaker's probe call, probe.lua (after the response).

The paired scripts are composed from the existing files, not copies of them: each part's
source is wrapped, unchanged, in ``local function <name>(KEYS, ARGV) ... end`` in front
of the glue file, which slices its own KEYS and ARGV for each part. So gate, reserve,
settle and toolcall keep a single definition, and their own tests cover the logic.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime

import redis.asyncio as redis

from app.breaker import BreakerClient, GateResult, ProbeResult
from app.budget import SETTLE_RESULTS, BudgetClient, Rejection, Reservation, SettleResult
from app.identity import Identity
from app.lua_source import compose
from app.report import RECENT_RUNS_MAX, recent_runs_keys

__all__ = ["CallScripts", "Finished", "compose"]


@dataclass(frozen=True, slots=True)
class Finished:
    settle: SettleResult
    tool_calls: int | None  # repetitions of the latest tool-call cycle; None: not checked
    breaker_opened: bool  # this response's tool call opened the breaker
    tool_call_cycle: int = 0  # calls per cycle (1: the same call in a row)
    probe: ProbeResult | None = None  # what a probe call did to the breaker; None: no probe
    agent_opened: bool = False  # the run's breaker opening also opened its agent's


class CallScripts:
    def __init__(
        self,
        client: redis.Redis,
        budget: BudgetClient,
        breaker: BreakerClient,
        run_ttl_seconds: int = 7 * 86_400,
    ) -> None:
        self._budget = budget
        self._breaker = breaker
        self._run_ttl_ms = run_ttl_seconds * 1000
        self._admit = client.register_script(
            compose("admit", "agenttrip", "thresholds", "gate", "reserve")
        )
        self._finish = client.register_script(
            compose("finish", "agenttrip", "thresholds", "settle", "toolcall", "probe")
        )

    async def admit(
        self,
        identity: Identity,
        fingerprint: str | None,
        estimate: int,
        now: datetime | None = None,
    ) -> GateResult | Rejection | Reservation:
        """Breaker gate, then budget reserve, atomically.

        Returns the refusing ``GateResult`` (nothing reserved), the refusing level's
        ``Rejection``, or the ``Reservation`` (with ``probe`` set when the call is a
        half-open breaker's probe).
        """
        reservation, resv_keys, resv_args = self._budget.reserve_call(identity, estimate, now)
        gate_keys, gate_args = self._breaker.gate_call(
            identity.run_id, identity.agent, fingerprint, identity.team, reservation.id
        )
        index_keys = recent_runs_keys(identity.agent)
        reply = await self._admit(
            keys=[*gate_keys, *resv_keys, *index_keys],
            args=[
                len(gate_keys),
                len(gate_args),
                len(index_keys),
                identity.run_id,
                RECENT_RUNS_MAX,
                self._run_ttl_ms,
                *gate_args,
                *resv_args,
            ],
        )
        gate = self._breaker.gate_outcome(reply[0])
        if not gate.allowed:
            return gate
        outcome = self._budget.reserve_outcome(reservation, reply[1])
        if gate.probe and isinstance(outcome, Reservation):
            return replace(outcome, probe=gate.probe)
        return outcome

    async def finish(
        self,
        reservation: Reservation,
        actual: int,
        details: Mapping[str, str | int] | None = None,
        *,
        check_tool_call: bool = False,
        tool_call: str | None = None,
        completed: bool = False,
    ) -> Finished:
        """Settle, then (with ``check_tool_call``) the response tool-call loop check,
        then, if the reservation is a probe, the probe's verdict on the breaker.

        ``tool_call`` is the fingerprint of the response's first tool call, or None when
        the response had none (which breaks the streak). ``completed``: the call returned
        a whole response (a probe that failed or was cut can't close the breaker).
        """
        keys, args = self._budget.settle_call(reservation, actual, details)
        tc_keys: list[str] = []
        tc_args: list[int | str] = []
        if check_tool_call:
            tc_keys, tc_args = self._breaker.tool_call_call(
                reservation.run_id, reservation.agent, tool_call, reservation.team
            )
        all_keys = [*keys, *tc_keys]
        all_args = [len(keys), len(args), len(tc_keys), len(tc_args), *args, *tc_args]
        if reservation.probe:
            p_keys, p_args = self._breaker.probe_call(
                reservation.run_id,
                reservation.agent,
                reservation.probe,
                completed,
                reservation.team,
            )
            all_keys += p_keys
            all_args += p_args
        reply = await self._finish(keys=all_keys, args=all_args)
        settled = SETTLE_RESULTS[int(reply[0])]
        probe = ProbeResult(int(reply[4])) if int(reply[4]) >= 0 else None
        agent_opened = bool(int(reply[5]))
        if not check_tool_call:
            return Finished(settled, None, False, probe=probe, agent_opened=agent_opened)
        streak = self._breaker.tool_call_outcome([*reply[1:4], 0])
        return Finished(settled, streak.count, streak.opened, streak.cycle, probe, agent_opened)
