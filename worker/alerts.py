"""Alert worker (PLAN §3.4): am:events → Slack-compatible webhook.

Run with ``python -m worker.alerts``. It reads ``am:events`` in the consumer group
``am:alerts`` (created with MKSTREAM from the stream's start if missing, so alerts emitted
before the worker first ran are still delivered):

- ``threshold_crossed``, ``threshold_committed`` and ``breaker_open`` are POSTed as
  ``{"text": ...}`` to
  ``alerts.webhook_url``, signed when ``alerts.webhook_secret`` is set
  (worker/webhook.py). The entry is XACKed only after a 2xx. Otherwise it stays
  pending and is retried, by this or any other worker, once it has been idle for
  ``alerts.retry_idle_seconds`` (XAUTOCLAIM). Delivery is at least once.
- Every other event type is acked without posting.
- With no ``webhook_url``, alerts are logged at WARNING and acked.
- An alert delivered more than ``alerts.max_attempts`` times (XPENDING) is logged at
  ERROR, copied to the ``am:alerts:dead`` stream and acked: a poison alert stops
  being retried.

Any number of workers can share the group: each entry goes to one of them.

Dead letters, once the cause is fixed (``docker compose run --rm worker python -m
worker.alerts replay-dead``):

- ``list-dead [--limit N]`` prints the oldest dead-lettered alerts.
- ``replay-dead [--id ID ...] [--limit N]`` posts them to the webhook again, oldest
  first (or only the given ``am:alerts:dead`` ids), with ``(replayed)`` at the end of
  the text. Each is deleted from ``am:alerts:dead`` only after a 2xx; a failed one stays
  for the next replay. Exits 1 if any failed. Run one replay at a time: two at once can
  post an alert twice.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import logging
import math
import os
import socket
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx
import redis.asyncio as redis

from app.config import Settings, load_settings, warn_expiring
from app.events import (
    ADMIN_ACTION,
    ALERT_TYPES,
    ALERTS_GROUP,
    DEAD_LETTER_KEY,
    STREAM_KEY,
    add_audit,
    alert_text,
    dead_letter_text,
    decode,
)
from app.metrics import WorkerMetrics
from worker.metrics_http import serve_metrics
from worker.webhook import post_alert

log = logging.getLogger("agentmeter.worker")

BATCH = 50
BLOCK_MS = 5_000
REPLAY_LIMIT = 100


def worker_redis(settings: Settings, block_ms: int = BLOCK_MS) -> redis.Redis:
    """The worker's Redis client: ``redis_timeout_seconds`` to connect, and for each
    command that plus the blocking read (``block_ms``), so a quiet XREADGROUP isn't taken
    for a dead Redis while a silent one still raises instead of hanging."""
    timeout = settings.redis_timeout_seconds
    return redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=timeout,
        socket_timeout=timeout + block_ms / 1000,
    )


class AlertWorker:
    def __init__(
        self,
        client: redis.Redis,
        settings: Settings,
        http: httpx.AsyncClient,
        consumer: str,
        metrics: WorkerMetrics | None = None,
    ) -> None:
        self.metrics = metrics or WorkerMetrics()
        self._redis = client
        self._settings = settings
        self._http = http
        self.consumer = consumer
        self._claim_cursor = "0-0"
        self.retry_pause = 1.0  # seconds to wait after a Redis error before trying again
        # The newest am:events id this worker has seen. A lost group is recreated just
        # after it, so old alerts aren't posted again but newer ones still are.
        self.last_seen: str | None = None
        self.clock = time.time
        self.posted = 0  # webhook posts that got a 2xx (for logs and tests)
        self.dead = 0  # alerts dead-lettered after max_attempts

    async def ensure_group(self, start: str = "0") -> None:
        """Create the consumer group (and the stream) if missing, delivering entries after
        ``start``: "0" is the whole stream."""
        try:
            await self._redis.xgroup_create(STREAM_KEY, ALERTS_GROUP, id=start, mkstream=True)
            log.info("created consumer group %s on %s from %s", ALERTS_GROUP, STREAM_KEY, start)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def run_once(self, block_ms: int | None = None) -> int:
        """Retry idle pending entries, then read new ones. Returns entries handled."""
        handled = 0
        min_idle = int(self._settings.alerts.retry_idle_seconds * 1000)
        cursor, claimed, *_ = await self._redis.xautoclaim(
            STREAM_KEY, ALERTS_GROUP, self.consumer, min_idle, self._claim_cursor, count=BATCH
        )
        self._claim_cursor = _s(cursor)
        live = [(_s(i), f) for i, f in claimed if f is not None]  # None: trimmed by MAXLEN
        deliveries = await self._delivery_counts([i for i, _ in live])
        for entry_id, fields in live:
            self._saw(entry_id)
            if deliveries.get(entry_id, 0) > self._settings.alerts.max_attempts:
                await self._dead_letter(entry_id, decode(fields), deliveries[entry_id])
            else:
                await self._handle(entry_id, decode(fields), retry=True)
            handled += 1

        response = await self._redis.xreadgroup(
            ALERTS_GROUP, self.consumer, {STREAM_KEY: ">"}, count=BATCH, block=block_ms
        )
        for _stream, entries in response or []:
            for entry_id, fields in entries:
                self._saw(_s(entry_id))
                await self._handle(_s(entry_id), decode(fields), retry=False)
                handled += 1
        return handled

    def _saw(self, entry_id: str) -> None:
        if self.last_seen is None or _id_key(entry_id) > _id_key(self.last_seen):
            self.last_seen = entry_id

    async def run_forever(self) -> None:
        """Deliver until cancelled. Redis being unreachable, at startup or later, is
        logged and retried; so is a lost consumer group (the stream deleted, a FLUSHDB),
        which is recreated after the last entry seen."""
        group_ready = False
        while True:
            try:
                if not group_ready:
                    await self.ensure_group(self.last_seen or "0")
                    group_ready = True
                    log.info(
                        "alert worker %s started (webhook %s)",
                        self.consumer,
                        self._webhook_state(),
                    )
                await self.run_once(block_ms=BLOCK_MS)
                await self.observe()
            except redis.ResponseError as exc:
                if "NOGROUP" not in str(exc):
                    log.warning("worker loop error: %r", exc)
                    await asyncio.sleep(self.retry_pause)
                    continue
                log.warning(
                    "consumer group %s is gone (stream deleted or flushed?); recreating it "
                    "after %s. Alerts pending in the old group are lost.",
                    ALERTS_GROUP,
                    self.last_seen or "the start of the stream",
                )
                group_ready = False
            except (redis.RedisError, OSError) as exc:
                log.warning("worker loop error: %r", exc)
                await asyncio.sleep(self.retry_pause)

    async def observe(self) -> None:
        """Update the health gauges after a pass of the loop: the group's backlog and when
        this worker last got through to Redis. A stuck or failing loop stops the clock."""
        for group in await self._redis.xinfo_groups(STREAM_KEY):
            if _s(group["name"]) == ALERTS_GROUP:
                self.metrics.pending.set(int(group["pending"]))
                lag = group.get("lag")  # None when entries were deleted or trimmed unread
                self.metrics.lag.set(math.nan if lag is None else int(lag))
                break
        self.metrics.last_loop.set(self.clock())

    async def _delivery_counts(self, entry_ids: list[str]) -> dict[str, int]:
        """times_delivered for claimed entries (XAUTOCLAIM has just incremented it)."""
        if not entry_ids:
            return {}
        rows = await self._redis.xpending_range(
            STREAM_KEY,
            ALERTS_GROUP,
            min=entry_ids[0],
            max=entry_ids[-1],
            count=len(entry_ids),
            consumername=self.consumer,
        )
        return {_s(row["message_id"]): int(row["times_delivered"]) for row in rows}

    async def _dead_letter(self, entry_id: str, fields: dict[str, str], deliveries: int) -> None:
        attempts = deliveries - 1  # this delivery is not attempted
        log.error(
            "alert %s dead-lettered after %d failed attempts: %s",
            entry_id,
            attempts,
            alert_text(fields, entry_id),
        )
        # Copy and ack in one MULTI, so a crash can't leave it acked but not dead-lettered.
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.xadd(
                DEAD_LETTER_KEY,
                {**fields, "event_id": entry_id, "attempts": attempts},
                maxlen=self._settings.events.stream_maxlen,
                approximate=True,
            )
            pipe.xack(STREAM_KEY, ALERTS_GROUP, entry_id)
            await pipe.execute()
        self.dead += 1
        self.metrics.dead.inc()

    def _webhook_state(self) -> str:
        return "set" if self._settings.alerts.webhook_url else "not set: alerts are logged"

    async def _ack(self, entry_id: str) -> None:
        await self._redis.xack(STREAM_KEY, ALERTS_GROUP, entry_id)

    async def _handle(self, entry_id: str, fields: dict[str, str], *, retry: bool) -> None:
        if fields.get("type") not in ALERT_TYPES:
            await self._ack(entry_id)
            return
        text = alert_text(fields, entry_id)
        url = self._settings.alerts.webhook_url
        if not url:
            log.warning("ALERT (no webhook_url) %s: %s", entry_id, text)
            await self._ack(entry_id)
            return
        try:
            resp = await post_alert(self._http, self._settings, text)
        except httpx.HTTPError as exc:
            log.warning("webhook post failed for %s (will retry): %r", entry_id, exc)
            return
        if not resp.is_success:
            log.warning("webhook answered %d for %s (will retry)", resp.status_code, entry_id)
            return
        await self._ack(entry_id)
        self.posted += 1
        self.metrics.delivered.inc()
        log.info("alert %s delivered%s: %s", entry_id, " on retry" if retry else "", text)


@dataclass
class ReplayResult:
    replayed: list[str] = field(default_factory=list)  # am:alerts:dead ids, now deleted
    failed: list[str] = field(default_factory=list)  # still in am:alerts:dead
    missing: list[str] = field(default_factory=list)  # asked for by id, not there
    remaining: int = 0  # entries left in am:alerts:dead


async def dead_letters(
    client: redis.Redis, ids: list[str] | None = None, limit: int = REPLAY_LIMIT
) -> tuple[list[tuple[str, dict[str, str]]], list[str]]:
    """The given dead letters (and the ids not found), or the ``limit`` oldest."""
    if not ids:
        rows = await client.xrange(DEAD_LETTER_KEY, count=limit)
        return [(_s(i), decode(f)) for i, f in rows], []
    found, missing = [], []
    for dead_id in ids:
        rows = await client.xrange(DEAD_LETTER_KEY, min=dead_id, max=dead_id)
        if rows:
            found.append((_s(rows[0][0]), decode(rows[0][1])))
        else:
            missing.append(dead_id)
    return found, missing


async def replay_dead(
    client: redis.Redis,
    settings: Settings,
    http: httpx.AsyncClient,
    ids: list[str] | None = None,
    limit: int = REPLAY_LIMIT,
    audit: Mapping[str, str] | None = None,
) -> ReplayResult:
    """Post dead-lettered alerts to the webhook again; delete each after a 2xx.

    When any was tried, an ``admin_action`` event (``alerts_replayed``) records the ids
    replayed and failed, with ``audit`` (who ran it)."""
    url = settings.alerts.webhook_url
    if not url:
        raise ValueError("alerts.webhook_url is not set: there is nowhere to replay to")
    entries, missing = await dead_letters(client, ids, limit)
    result = ReplayResult(missing=missing)
    for dead_id, fields in entries:
        text = f"{dead_letter_text(fields)} (replayed)"
        try:
            resp = await post_alert(http, settings, text)
            ok = resp.is_success
            why = f"webhook answered {resp.status_code}"
        except httpx.HTTPError as exc:
            ok, why = False, repr(exc)
        if ok:
            await client.xdel(DEAD_LETTER_KEY, dead_id)
            result.replayed.append(dead_id)
            log.info("dead letter %s replayed: %s", dead_id, text)
        else:
            result.failed.append(dead_id)
            log.warning("dead letter %s not replayed (%s); it stays", dead_id, why)
    result.remaining = await client.xlen(DEAD_LETTER_KEY)
    if entries:
        event = {
            "type": ADMIN_ACTION,
            "action": "alerts_replayed",
            "replayed": ",".join(result.replayed),
            "failed": ",".join(result.failed),
            "remaining": result.remaining,
            **(audit or {}),
        }
        await add_audit(client, settings.events.audit_maxlen, event)
    return result


def _id_key(entry_id: str) -> tuple[int, int]:
    ms, _, seq = entry_id.partition("-")
    return int(ms), int(seq or 0)


def _s(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def consumer_name() -> str:
    # Stable across restarts of the same container, so its own pending entries are
    # picked up again; another worker's are claimed once idle.
    return os.environ.get("AGENTMETER_WORKER_NAME") or socket.gethostname()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m worker.alerts")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("run", help="deliver alerts (the default)")
    listing = sub.add_parser("list-dead", help="print dead-lettered alerts, oldest first")
    listing.add_argument("--limit", type=int, default=REPLAY_LIMIT)
    replay = sub.add_parser("replay-dead", help="post dead-lettered alerts again")
    replay.add_argument(
        "--id", dest="ids", action="append", metavar="ID", help="am:alerts:dead id (repeatable)"
    )
    replay.add_argument("--limit", type=int, default=REPLAY_LIMIT)
    replay.add_argument(
        "--operator",
        default=_os_user(),
        help="who is replaying, for the audit trail (default: the OS user)",
    )
    return parser


def _os_user() -> str:
    try:
        return getpass.getuser()
    except (OSError, KeyError):  # no login name (a container without a passwd entry)
        return ""


async def dead_letter_command(args: argparse.Namespace, settings: Settings) -> int:
    """``list-dead`` and ``replay-dead``. Returns the exit code."""
    if args.limit < 1:
        print("--limit must be at least 1", file=sys.stderr)
        return 2
    client = worker_redis(settings)
    try:
        if args.command == "list-dead":
            entries, _ = await dead_letters(client, limit=args.limit)
            for dead_id, fields in entries:
                attempts = fields.get("attempts", "?")
                print(f"{dead_id} attempts={attempts} {dead_letter_text(fields)}")
            total = await client.xlen(DEAD_LETTER_KEY)
            print(f"{len(entries)} shown, {total} dead-lettered")
            return 0
        if not settings.alerts.webhook_url:
            print("alerts.webhook_url is not set: nowhere to replay to", file=sys.stderr)
            return 2
        timeout = settings.alerts.webhook_timeout_seconds
        async with httpx.AsyncClient(timeout=timeout) as http:
            audit = {"via": "cli", "operator": args.operator, "client": socket.gethostname()}
            result = await replay_dead(client, settings, http, args.ids, args.limit, audit)
        for dead_id in result.missing:
            print(f"{dead_id}: not in {DEAD_LETTER_KEY}", file=sys.stderr)
        print(
            f"{len(result.replayed)} replayed, {len(result.failed)} failed, "
            f"{result.remaining} left in {DEAD_LETTER_KEY}"
        )
        return 1 if result.failed or result.missing else 0
    finally:
        await client.aclose()


async def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    settings = load_settings()
    logging.basicConfig(level=settings.log_level, format="%(levelname)s %(name)s: %(message)s")
    if args.command in ("list-dead", "replay-dead"):
        return await dead_letter_command(args, settings)
    client = worker_redis(settings)
    metrics = WorkerMetrics()
    serve_metrics(metrics.registry, settings)
    if settings.metrics_token is not None:  # tokens matter here only for /metrics
        warn_expiring([*settings.metrics_credentials(), *settings.admin_credentials()], log)
    log.info(
        "worker metrics on :%d/metrics (%s)",
        settings.worker_metrics_port,
        "metrics_token required" if settings.metrics_token else "open",
    )
    timeout = settings.alerts.webhook_timeout_seconds
    async with httpx.AsyncClient(timeout=timeout) as http:
        try:
            worker = AlertWorker(client, settings, http, consumer_name(), metrics)
            await worker.run_forever()
        finally:
            await client.aclose()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
