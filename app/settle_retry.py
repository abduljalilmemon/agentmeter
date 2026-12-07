"""Retry settles that failed, so a Redis blip doesn't lose a call's cost.

When a call's settle fails (Redis unreachable or timed out), its cost hasn't been added
to ``spent``. The sweeper will release the reservation once it expires, but without a
retry nothing ever records the cost. This queue retries the settle in the background,
with backoff, until it lands or its retry window closes.

Why retrying is safe: settle.lua is idempotent per reservation. A successful settle
leaves a ``settled`` tombstone for ``reservation_ttl_seconds``, and a settle that finds
it changes nothing (DUPLICATE). That covers the case where the first attempt actually
ran in Redis but its reply was lost. A retry after the sweep released the reservation
still adds the cost once (GONE).

Why the window is half the tombstone's life: a retry after the tombstone has expired
could add the cost a second time, if the first attempt had in fact succeeded. Retries
stop at ``reservation_ttl_seconds / 2`` after the failure, well inside it.

Only the settle is retried, never the response tool-call check that runs with it in
finish.lua: that check isn't idempotent (a lost reply would count the tool call twice).

The queue is in memory. A graceful shutdown tries every pending settle once more; one
that still fails, a full queue, or a closed window is logged at ERROR ("cost NOT
recorded") and counted in ``am_settle_failures_total``, as a failed settle was before.
If the process is killed, the pending settles are lost, but the WARNING logged when each
was queued carries what's needed to reconcile it by hand.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass

import redis.asyncio as redis

from app.budget import Reservation, SettleResult
from app.call_scripts import CallScripts
from app.metrics import ProxyMetrics

log = logging.getLogger("agentmeter")

FIRST_DELAY_S = 0.5
MAX_DELAY_S = 30.0
MAX_PENDING = 10_000  # bound memory if Redis stays down under heavy traffic
CLOSE_TIMEOUT_S = 5.0


@dataclass(slots=True)
class PendingSettle:
    reservation: Reservation
    actual: int
    details: dict[str, str | int]
    deadline: float  # monotonic: give up after this
    due: float  # monotonic: next attempt
    attempts: int = 1  # the failed settle in the request counts as the first


class SettleRetries:
    def __init__(
        self,
        scripts: CallScripts,
        metrics: ProxyMetrics,
        window_s: float,
        *,
        first_delay_s: float = FIRST_DELAY_S,
        max_delay_s: float = MAX_DELAY_S,
        max_pending: int = MAX_PENDING,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._scripts = scripts
        self._metrics = metrics
        self._window = window_s
        self._first_delay = first_delay_s
        self._max_delay = max_delay_s
        self._max_pending = max_pending
        self._clock = clock
        self._pending: list[PendingSettle] = []
        self._wake = asyncio.Event()

    @property
    def pending(self) -> int:
        return len(self._pending)

    def add(
        self,
        reservation: Reservation,
        actual: int,
        details: Mapping[str, str | int],
        error: BaseException,
    ) -> None:
        """Queue a settle that just failed with ``error``."""
        now = self._clock()
        item = PendingSettle(
            reservation, actual, dict(details), now + self._window, now + self._first_delay
        )
        if len(self._pending) >= self._max_pending:
            self._give_up(item, "retry queue full", error)
            return
        self._pending.append(item)
        self._metrics.settles_pending.set(len(self._pending))
        log.warning(
            "settle failed, retrying in the background run_id=%s reservation_id=%s "
            "actual_micro=%d how=%s: %r",
            reservation.run_id,
            reservation.id,
            actual,
            item.details.get("how", ""),
            error,
        )
        self._wake.set()

    async def run(self) -> None:
        """Retry due settles until cancelled (one task per app)."""
        while True:
            for item in [p for p in self._pending if p.due <= self._clock()]:
                await self._attempt(item)
            self._wake.clear()
            timeout = None
            if self._pending:
                timeout = max(0.0, min(p.due for p in self._pending) - self._clock())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout)

    async def close(self, timeout_s: float = CLOSE_TIMEOUT_S) -> None:
        """At shutdown (after ``run`` is cancelled): one last try for each pending settle."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout_s):
                for item in list(self._pending):
                    await self._attempt(item, final=True)
        for item in list(self._pending):
            self._remove(item)
            self._give_up(item, "shutting down", None)

    async def _attempt(self, item: PendingSettle, final: bool = False) -> None:
        try:
            # A probe's reservation also ends its probe here, as not completed: the
            # breaker stays open and the next call probes (a no-op if the first try did
            # reach Redis, as probe.lua only acts on its own marker).
            result = await self._scripts.finish(item.reservation, item.actual, item.details)
        except (redis.RedisError, OSError) as exc:
            item.attempts += 1
            if final or self._clock() >= item.deadline:
                self._remove(item)
                self._give_up(item, "retry window closed" if not final else "shutting down", exc)
                return
            backoff = self._first_delay * 2 ** (item.attempts - 2)
            item.due = self._clock() + min(self._max_delay, backoff)
            return
        self._remove(item)
        # DUPLICATE means an earlier attempt had landed (its reply was lost): the cost is
        # in Redis, but no metric counted it yet. RELEASED and GONE both added it now.
        reservation = item.reservation
        self._metrics.record_spend(reservation.agent, reservation.team, item.actual)
        log.warning(
            "settle recorded on retry run_id=%s reservation_id=%s actual_micro=%d "
            "tries=%d result=%s",
            reservation.run_id,
            reservation.id,
            item.actual,
            item.attempts + 1,  # the failed ones, plus this one
            result.settle.value if result.settle is not SettleResult.DUPLICATE else "earlier",
        )

    def _remove(self, item: PendingSettle) -> None:
        with contextlib.suppress(ValueError):
            self._pending.remove(item)
        self._metrics.settles_pending.set(len(self._pending))

    def _give_up(self, item: PendingSettle, why: str, error: BaseException | None) -> None:
        self._metrics.settle_failures.inc()
        # The sweeper releases the reservation once it expires, but this call's cost is
        # never added to `spent`: log enough to reconcile it by hand.
        log.error(
            "settle failed: cost NOT recorded run_id=%s reservation_id=%s actual_micro=%d "
            "how=%s attempts=%d (%s)",
            item.reservation.run_id,
            item.reservation.id,
            item.actual,
            item.details.get("how", ""),
            item.attempts,
            why,
            exc_info=error,
        )
