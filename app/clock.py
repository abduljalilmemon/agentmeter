"""The Redis server's clock, for naming budget periods.

An agent's daily key (``am:b:agent:{agent}:{YYYYMMDD}``) and a team's monthly key are
named outside the scripts, as their names go into KEYS. Named from each replica's own
clock, replicas whose clocks disagree would count a call made near midnight UTC in
different days. So each replica measures how far its clock is from the Redis server's
(``TIME``) and names periods from the corrected time: replicas then agree to within the
measuring error, half a Redis round trip plus the drift since the last measurement
(milliseconds), whatever their own clocks say.

The offset is measured at startup (``sync``), then every ``SYNC_SECONDS`` (``run``).
Until a measurement succeeds (Redis down at startup), the local clock is used as is.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime

import redis.asyncio as redis

log = logging.getLogger("agentmeter")

SYNC_SECONDS = 60.0
# An offset this large is logged: the replica's clock is off, or NTP isn't running.
WARN_OFFSET_SECONDS = 1.0


class RedisClock:
    def __init__(
        self,
        client: redis.Redis,
        on_offset: Callable[[float], None] | None = None,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self._redis = client
        self._on_offset = on_offset
        self._wall = wall
        self.offset = 0.0  # Redis time minus local time, seconds
        self.synced = False

    def now(self) -> datetime:
        """The current time by the Redis server's clock (UTC)."""
        return datetime.fromtimestamp(self._wall() + self.offset, UTC)

    async def sync(self) -> bool:
        """Measure the offset once. On failure the last offset is kept."""
        try:
            before = self._wall()
            seconds, micros = await self._redis.time()
            after = self._wall()
        except (redis.RedisError, OSError) as exc:
            log.warning("redis clock sync failed: %r", exc)
            return False
        # The reply was made somewhere in the round trip: assume its middle.
        offset = seconds + micros / 1_000_000 - (before + after) / 2
        if abs(offset) >= WARN_OFFSET_SECONDS > abs(self.offset):  # newly off
            log.warning(
                "this replica's clock is %.3f s %s the Redis server's: budget days and "
                "months follow the Redis clock",
                abs(offset),
                "behind" if offset > 0 else "ahead of",
            )
        self.offset = offset
        self.synced = True
        if self._on_offset is not None:
            self._on_offset(offset)
        return True

    async def run(self, interval: float = SYNC_SECONDS) -> None:
        """Measure every ``interval`` seconds until cancelled. The first measurement is one
        interval in, so call ``sync`` before starting it."""
        while True:
            await asyncio.sleep(interval)
            await self.sync()
