"""Background sweeper: reclaims reservations that expired without a settle (PLAN §3.1).

A call that crashes, or a replica that dies mid-call, leaves its reservation in
``reserved``. Every ``sweep_interval_seconds`` each replica runs sweep.lua, which
atomically takes up to SWEEP_BATCH expired ids, releases them at every level and (with
``sweep_charges_estimate``, the default) charges their estimate, since the upstream may
have billed the call. Replicas may sweep at the same time: each id is reclaimed by
exactly one script call.
"""

from __future__ import annotations

import asyncio
import logging

import redis.asyncio as redis

from app.budget import SWEEP_BATCH, BudgetClient
from app.metrics import ProxyMetrics

log = logging.getLogger("agentmeter")

MAX_BATCHES_PER_TICK = 50  # bound one tick's work; the rest waits for the next tick


async def sweep_once(
    budget: BudgetClient, batch: int = SWEEP_BATCH, metrics: ProxyMetrics | None = None
) -> int:
    """Sweep until a batch comes back short. Returns how many reservations were released.

    Each charged estimate is added to the spend metric, and logged at WARNING: a call
    that never settled, so its real cost is unknown."""
    released = 0
    for _ in range(MAX_BATCHES_PER_TICK):
        result = await budget.sweep(batch)
        released += result.released
        if metrics is not None:
            for agent, team, micro in result.charged:
                metrics.record_spend(agent, team, micro)
        if result.charged:
            log.warning(
                "sweeper charged the estimate of %d call(s) that never settled: %d micro-USD",
                len(result.charged),
                sum(micro for _, _, micro in result.charged),
            )
        if result.examined < batch:
            break
    return released


async def run_sweeper(
    budget: BudgetClient, interval: float, metrics: ProxyMetrics | None = None
) -> None:
    """Sweep now, then every ``interval`` seconds, until cancelled."""
    while True:
        try:
            released = await sweep_once(budget, metrics=metrics)
        except (redis.RedisError, OSError) as exc:
            log.warning("sweep failed: %r", exc)
        else:
            if released:
                log.info("sweeper reclaimed %d expired reservation(s)", released)
            else:
                log.debug("sweeper reclaimed 0 expired reservations")
        await asyncio.sleep(interval)
