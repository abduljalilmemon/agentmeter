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

The queue is in memory, and with ``settle_journal`` set also on local disk
(app/settle_journal.py): the next start replays what a killed or stopped process left
pending, as long as its window (measured on the wall clock, from the first failure) is
still open. A graceful shutdown tries every pending settle once more; with a journal,
the ones that still fail stay in it for the next start.

A full queue, a closed window, or (without a journal) a shutdown is logged at ERROR
("cost NOT recorded") and counted in ``am_settle_failures_total``. Without a journal, a
killed process loses its pending settles, but the WARNING logged when each was queued
carries what's needed to reconcile it by hand.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import redis.asyncio as redis

from app.budget import Reservation, SettleResult, spend_added
from app.call_scripts import CallScripts
from app.metrics import ProxyMetrics
from app.settle_journal import SettleJournal, reservation_from_json, reservation_to_json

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
    failed_at: float = 0.0  # unix seconds of the first failure (the journal's clock)

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.reservation.id,
            "reservation": reservation_to_json(self.reservation),
            "actual": self.actual,
            "details": self.details,
            "failed_at": self.failed_at,
            "attempts": self.attempts,
        }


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
        journal: SettleJournal | None = None,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self._scripts = scripts
        self._metrics = metrics
        self._window = window_s
        self._first_delay = first_delay_s
        self._max_delay = max_delay_s
        self._max_pending = max_pending
        self._clock = clock
        self._wall = wall
        self._journal = journal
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
            reservation,
            actual,
            dict(details),
            now + self._window,
            now + self._first_delay,
            failed_at=self._wall(),
        )
        if len(self._pending) >= self._max_pending:
            self._give_up(item, "retry queue full", error)
            return
        self._journal_write("add", item)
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

    def restore(self) -> int:
        """Queue what the journal kept from the last process (call once, at start-up).

        Each entry keeps its window from its first failure: one whose window has closed
        is given up on now, as a retry could count it twice. Returns how many were
        queued."""
        if self._journal is None:
            return 0
        try:
            entries = self._journal.load()
        except OSError:
            log.exception("settle journal %s unreadable: nothing restored", self._journal.path)
            return 0
        now, wall = self._clock(), self._wall()
        restored: list[PendingSettle] = []
        for entry in entries:
            try:
                item = PendingSettle(
                    reservation_from_json(entry["reservation"]),
                    int(entry["actual"]),
                    dict(entry["details"]),
                    now + float(entry["failed_at"]) + self._window - wall,
                    now,
                    int(entry["attempts"]),
                    float(entry["failed_at"]),
                )
            except (KeyError, TypeError, ValueError):
                log.error("settle journal %s: unusable entry %r", self._journal.path, entry)
                continue
            if item.deadline <= now:
                self._give_up(item, "retry window closed before the restart", None, False)
            elif len(self._pending) + len(restored) >= self._max_pending:
                self._give_up(item, "retry queue full", None, False)
            else:
                restored.append(item)
        self._pending.extend(restored)
        try:
            self._journal.rewrite([item.to_json() for item in self._pending])
        except OSError:
            log.exception("settle journal %s: rewrite failed", self._journal.path)
        self._metrics.settles_pending.set(len(self._pending))
        if restored:
            log.warning(
                "settle journal %s: %d failed settle(s) from the last run queued for retry",
                self._journal.path,
                len(restored),
            )
        self._wake.set()
        return len(restored)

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
        if self._journal is not None and self._pending:
            # Kept on disk: the next start retries them (their windows still apply).
            with contextlib.suppress(OSError):  # their attempt counts, up to date
                self._journal.rewrite([item.to_json() for item in self._pending])
            log.warning(
                "settle journal %s: %d failed settle(s) kept for the next start",
                self._journal.path,
                len(self._pending),
            )
            self._pending.clear()
            self._metrics.settles_pending.set(0)
            return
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
            if self._clock() >= item.deadline or (final and self._journal is None):
                self._remove(item)
                self._give_up(item, "retry window closed" if not final else "shutting down", exc)
                return
            if final:
                return  # stays pending: close() leaves it in the journal
            backoff = self._first_delay * 2 ** (item.attempts - 2)
            item.due = self._clock() + min(self._max_delay, backoff)
            return
        self._remove(item)
        self._journal_write("done", item)
        # DUPLICATE means an earlier attempt had landed (its reply was lost): the cost is
        # in Redis, but no metric counted it yet. RELEASED and GONE both added it now.
        reservation = item.reservation
        # A SWEPT settle adds only what goes beyond the estimate the sweep counted.
        added = item.actual
        if result.settle is SettleResult.SWEPT:
            added = spend_added(result.settle, item.actual, reservation)
        self._metrics.record_spend(reservation.agent, reservation.team, added)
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

    def _journal_write(self, op: str, item: PendingSettle) -> None:
        if self._journal is None:
            return
        try:
            if op == "add":
                self._journal.add(item.to_json())
            elif not self._pending:
                self._journal.rewrite([])  # the queue is empty: start the file over
            else:
                self._journal.done(item.reservation.id)
        except OSError:
            # The retry still runs from memory; only a restart would lose it now.
            log.exception(
                "settle journal %s: write failed run_id=%s reservation_id=%s",
                self._journal.path,
                item.reservation.run_id,
                item.reservation.id,
            )

    def _give_up(
        self, item: PendingSettle, why: str, error: BaseException | None, journal: bool = True
    ) -> None:
        if journal:
            self._journal_write("done", item)  # given up: not retried at the next start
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
