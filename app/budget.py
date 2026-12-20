"""Atomic hierarchical budgets in Redis (PLAN §3.1).

Keys (all integer micro-USD, each a hash with fields ``limit``, ``spent``, ``reserved``):

    am:b:run:{run_id}                 the run's budget; limit fixed at the first reserve
    am:b:agent:{agent}:{YYYYMMDD}     the agent's daily budget (UTC day)
    am:b:team:{team}:{YYYYMM}         the team's monthly budget (UTC month)
    am:r:{reservation_id}             one in-flight reservation: amount + level keys
    am:resv                           ZSET of in-flight reservation ids, score = expiry (unix ms)

Levels:
- run: always present. Limit = X-AM-Run-Budget, else ``budgets.default_run``. The limit is
  written with HSETNX, so a later request with a different header can't change it.
- agent / team: only when the header is set *and* a budget is configured for that name.
  Otherwise the level has no limit and is skipped. Their limit is written with HSET, so a
  config change applies on the next request.

Expiry (EXPIREAT, absolute):
- run keys: now + ``run_ttl_seconds``, refreshed on every reserve (a busy run never expires).
- agent / team keys: end of their UTC period + PERIOD_GRACE_SECONDS.

Periods (and these expiries) follow the Redis server's clock (app/clock.py), so every
replica names the same day and month whatever its own clock says.
- reservations: their score in ``am:resv`` is Redis TIME + ``reservation_ttl_seconds``.
  Long streams push it forward (extend.lua, every ``reservation_heartbeat_seconds``). The
  sweeper (sweep.lua, app/sweeper.py) releases any reservation whose score has passed
  and, with ``sweep_charges_estimate`` (the default), charges its estimate. The hash
  itself has no TTL: only a sweep or a settle replaces it.

Exactly once: settle.lua replaces the hash with a ``settled`` tombstone and drops the id
from ``am:resv``; sweep.lua replaces it with a ``swept`` tombstone (the estimate it
charged). Both are atomic, so whichever runs first owns the release; a settle after a
sweep corrects ``spent`` from the estimate to the actual cost, so the call is counted
once, at its actual cost.

Reserve checks ``spent + reserved + estimate <= limit`` at every level before writing
anything (reserve.lua). Settle releases the reservation and adds the actual cost
(settle.lua). Both run as one Lua script each, so concurrent requests on any number of
proxy replicas see a consistent budget.

Assumes a single Redis node: a request's keys span hash slots, so this does not work on
Redis Cluster as is.
"""

from __future__ import annotations

import calendar
import enum
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import redis.asyncio as redis

from app.config import Settings
from app.events import STREAM_KEY, threshold_flag_key
from app.identity import Identity
from app.lua_source import compose, source

PERIOD_GRACE_SECONDS = 2 * 86_400  # keep yesterday's / last month's numbers readable
RESERVATIONS_KEY = "am:resv"
RESERVATION_PREFIX = "am:r:"
SWEEP_BATCH = 100


def run_key(run_id: str) -> str:
    return f"am:b:run:{run_id}"


def agent_key(agent: str, now: datetime) -> str:
    return f"am:b:agent:{agent}:{now:%Y%m%d}"


def team_key(team: str, now: datetime) -> str:
    return f"am:b:team:{team}:{now:%Y%m}"


def global_key(now: datetime) -> str:
    return f"am:b:global:{now:%Y%m%d}"


def run_stats_key(run_id: str) -> str:
    """The run report's running totals (settle.lua), expiring with the run key."""
    return f"am:run:{run_id}:stats"


def reservation_key(reservation_id: str) -> str:
    return f"{RESERVATION_PREFIX}{reservation_id}"


def _end_of_day(now: datetime) -> int:
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int((start + timedelta(days=1)).timestamp())


def _end_of_month(now: datetime) -> int:
    days = calendar.monthrange(now.year, now.month)[1]
    start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return int((start + timedelta(days=days)).timestamp())


@dataclass(frozen=True, slots=True)
class Level:
    name: str  # "run" | "agent" | "team" | "global"
    key: str
    limit: int  # micro-USD
    expire_at: int  # unix seconds
    fixed_limit: bool  # HSETNX (run) vs HSET (configured levels)


@dataclass(frozen=True, slots=True)
class Reservation:
    id: str
    amount: int  # micro-USD
    levels: tuple[Level, ...]
    # Who made it: copied into the call_settled / threshold_crossed events.
    run_id: str = ""
    agent: str | None = None
    team: str | None = None
    # Set when this call is a half-open breaker's probe (app/breaker.py): the marker
    # finish.lua needs to close or reopen that breaker.
    probe: str = ""

    @property
    def key(self) -> str:
        return reservation_key(self.id)


@dataclass(frozen=True, slots=True)
class Rejection:
    level: Level
    spent: int
    reserved: int
    limit: int  # the effective limit (for a run: the stored one)
    estimate: int


class SettleResult(enum.Enum):
    RELEASED = "released"  # the reservation was released and the cost added
    GONE = "gone"  # a sweep had already released it: the cost was added only
    DUPLICATE = "duplicate"  # already settled: nothing changed
    SWEPT = "swept"  # a sweep had charged the estimate: spent corrected to the actual cost


SETTLE_RESULTS = {
    1: SettleResult.RELEASED,
    0: SettleResult.GONE,
    2: SettleResult.DUPLICATE,
    3: SettleResult.SWEPT,
}


@dataclass(frozen=True, slots=True)
class SweepResult:
    released: int
    examined: int
    # (agent, team, micro-USD) of each reservation whose estimate was charged
    charged: tuple[tuple[str | None, str | None, int], ...] = ()


@dataclass(frozen=True, slots=True)
class LevelState:
    limit: int | None
    spent: int
    reserved: int


def spend_added(outcome: SettleResult, actual: int, reservation: Reservation) -> int:
    """What a settle with this outcome newly counts for the spend metric (a counter, so
    never negative). After a sweep, the sweep already counted the estimate: only a cost
    above it is new, and an over-estimate stays counted (the counter can't go down)."""
    if outcome is SettleResult.DUPLICATE:
        return 0
    if outcome is SettleResult.SWEPT:
        return max(actual - reservation.amount, 0)
    return actual


def _s(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class BudgetClient:
    def __init__(
        self,
        client: redis.Redis,
        settings: Settings,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._redis = client
        self._settings = settings
        # The time periods are named from: the Redis server's (RedisClock.now) in the proxy.
        self.now = clock or (lambda: datetime.now(UTC))
        self._ttl_ms = settings.reservation_ttl_seconds * 1000
        self._reserve = client.register_script(compose("reserve", "thresholds"))
        self._settle = client.register_script(compose("settle", "thresholds"))
        self._extend = self._script(client, "extend")
        self._sweep = client.register_script(compose("sweep", "thresholds"))

    @staticmethod
    def _script(client: redis.Redis, name: str):
        return client.register_script(source(name))

    def levels(self, identity: Identity, now: datetime | None = None) -> tuple[Level, ...]:
        now = now or self.now()
        budgets = self._settings.budgets
        run_limit = identity.run_budget if identity.run_budget is not None else budgets.default_run
        if budgets.max_run is not None:
            run_limit = min(run_limit, budgets.max_run)
        levels = [
            Level(
                "run",
                run_key(identity.run_id),
                run_limit,
                int(now.timestamp()) + self._settings.run_ttl_seconds,
                fixed_limit=True,
            )
        ]
        if identity.agent and (agent := budgets.agents.get(identity.agent)):
            levels.append(
                Level(
                    "agent",
                    agent_key(identity.agent, now),
                    agent.daily,
                    _end_of_day(now) + PERIOD_GRACE_SECONDS,
                    fixed_limit=False,
                )
            )
        if identity.team and (team := budgets.teams.get(identity.team)):
            levels.append(
                Level(
                    "team",
                    team_key(identity.team, now),
                    team.monthly,
                    _end_of_month(now) + PERIOD_GRACE_SECONDS,
                    fixed_limit=False,
                )
            )
        if budgets.global_daily is not None:
            levels.append(
                Level(
                    "global",
                    global_key(now),
                    budgets.global_daily,
                    _end_of_day(now) + PERIOD_GRACE_SECONDS,
                    fixed_limit=False,
                )
            )
        return tuple(levels)

    def reserve_call(
        self, identity: Identity, estimate: int, now: datetime | None = None
    ) -> tuple[Reservation, list[str], list[int | str]]:
        """reserve.lua's keys and args (also used by admit.lua, app/call_scripts.py)."""
        if estimate < 0:
            raise ValueError("estimate must be >= 0")
        levels = self.levels(identity, now)
        reservation = Reservation(
            uuid.uuid4().hex, estimate, levels, identity.run_id, identity.agent, identity.team
        )
        args: list[int | str] = [reservation.id, estimate, self._ttl_ms]
        for level in levels:
            args += [level.limit, level.expire_at, "1" if level.fixed_limit else "0"]
        args += [identity.run_id, identity.agent or "", identity.team or ""]
        args += [self._settings.events.stream_maxlen, *self._settings.alerts.committed_bps]
        keys = [RESERVATIONS_KEY, reservation.key, *(lv.key for lv in levels), STREAM_KEY]
        return reservation, keys, args

    @staticmethod
    def reserve_outcome(reservation: Reservation, result: list) -> Reservation | Rejection:
        """Turn reserve.lua's reply into the reservation, or the level that refused it."""
        status = int(result[0])
        if status == 1:
            return reservation
        if status == 0:
            _, index, spent, reserved, limit = (int(x) for x in result)
            level = reservation.levels[index - 1]
            return Rejection(level, spent, reserved, limit, reservation.amount)
        raise RuntimeError(f"reservation id collision: {reservation.id}")

    async def reserve(
        self, identity: Identity, estimate: int, now: datetime | None = None
    ) -> Reservation | Rejection:
        reservation, keys, args = self.reserve_call(identity, estimate, now)
        return self.reserve_outcome(reservation, await self._reserve(keys=keys, args=args))

    def settle_call(
        self,
        reservation: Reservation,
        actual: int,
        details: Mapping[str, str | int] | None = None,
    ) -> tuple[list[str], list[str | int]]:
        """settle.lua's keys and args (also used by finish.lua, app/call_scripts.py)."""
        if actual < 0:
            raise ValueError("actual cost must be >= 0")
        levels = reservation.levels
        thresholds = self._settings.alerts.thresholds_bps
        flags = [threshold_flag_key(lv.key, bp) for lv in levels for bp in thresholds]
        args: list[str | int] = [
            reservation.id,
            actual,
            self._ttl_ms,  # tombstone lifetime
            self._settings.events.stream_maxlen,
            len(levels),
            len(thresholds),
            *thresholds,
        ]
        for lv in levels:
            args += [lv.name, lv.expire_at]
        args += [reservation.run_id, reservation.agent or "", reservation.team or ""]
        for name, value in (details or {}).items():
            args += [name, value]
        keys = [
            RESERVATIONS_KEY,
            reservation.key,
            STREAM_KEY,
            *(lv.key for lv in levels),
            *flags,
            run_stats_key(reservation.run_id),
        ]
        return keys, args

    async def settle(
        self,
        reservation: Reservation,
        actual: int,
        details: Mapping[str, str | int] | None = None,
    ) -> SettleResult:
        """Release the reservation and add ``actual``. Safe to call more than once.

        Atomically with the settle, emits ``call_settled`` (with ``details`` as extra
        fields: model, tokens, ...) and a ``threshold_crossed`` for every alert
        threshold a level's ``spent`` reached for the first time.
        """
        keys, args = self.settle_call(reservation, actual, details)
        return SETTLE_RESULTS[int(await self._settle(keys=keys, args=args))]

    async def extend(self, reservation: Reservation) -> bool:
        """Push the reservation's expiry to now + TTL. False if it is already gone."""
        alive = await self._extend(
            keys=[RESERVATIONS_KEY, reservation.key], args=[reservation.id, self._ttl_ms]
        )
        return bool(int(alive))

    async def sweep(self, batch: int = SWEEP_BATCH) -> SweepResult:
        """Reclaim up to ``batch`` expired reservations (one atomic script call), charging
        each one's estimate unless ``sweep_charges_estimate`` is off."""
        reply = await self._sweep(
            keys=[RESERVATIONS_KEY, STREAM_KEY],
            args=[
                batch,
                RESERVATION_PREFIX,
                "1" if self._settings.sweep_charges_estimate else "0",
                self._settings.run_ttl_seconds * 1000,  # the swept tombstone's life
                self._settings.events.stream_maxlen,
                *self._settings.alerts.thresholds_bps,
            ],
        )
        released, examined, *rest = reply
        charged = tuple(
            (_s(rest[i]) or None, _s(rest[i + 1]) or None, int(rest[i + 2]))
            for i in range(0, len(rest), 3)
        )
        return SweepResult(int(released), int(examined), charged)

    async def state(self, key: str) -> LevelState:
        (state,) = await self.states([key])
        return state

    async def states(self, keys: list[str]) -> list[LevelState]:
        """Each budget key's limit, spent and reserved, in one round trip. A missing key
        (no call yet in the period) is ``LevelState(None, 0, 0)``."""
        async with self._redis.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.hgetall(key)
            raws = await pipe.execute()
        states = []
        for raw in raws:
            values = {_s(k): int(v) for k, v in raw.items()}
            states.append(
                LevelState(values.get("limit"), values.get("spent", 0), values.get("reserved", 0))
            )
        return states
