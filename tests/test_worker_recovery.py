"""The alert worker survives Redis trouble: unreachable at startup, and a consumer group
that disappears (the stream deleted, a FLUSHDB) is recreated without re-posting old
alerts."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable

import httpx
import pytest
import redis
import redis.asyncio as aredis

from app.events import ALERTS_GROUP, STREAM_KEY
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_worker import BREAKER, HOOK, THRESHOLD, Hook
from worker.alerts import AlertWorker

pytestmark = pytest.mark.usefixtures("redis_db")


@pytest.fixture
async def make_worker() -> AsyncIterator[Callable[[Hook], AlertWorker]]:
    closers: list = []

    def make(hook: Hook) -> AlertWorker:
        client = aredis.from_url(TEST_REDIS_URL, decode_responses=True)
        http = httpx.AsyncClient(transport=httpx.MockTransport(hook))
        closers.extend([client, http])
        settings = make_settings(alerts={"webhook_url": HOOK, "retry_idle_seconds": 0.2})
        return AlertWorker(client, settings, http, "w1")

    yield make
    for c in closers:
        await c.aclose()


async def until(check: Callable[[], bool], seconds: float = 15) -> None:
    """Wait for ``check`` (loose bound: it only fails if it never happens)."""
    deadline = asyncio.get_running_loop().time() + seconds
    while not check():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.02)


async def running(worker: AlertWorker) -> asyncio.Task:
    worker.retry_pause = 0.05
    return asyncio.create_task(worker.run_forever())


async def stop(task: asyncio.Task) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def fast_blocks(worker: AlertWorker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Short XREADGROUP blocks, so the loop turns quickly in tests."""
    real = worker.run_once
    monkeypatch.setattr(worker, "run_once", lambda block_ms=None: real(block_ms=50))


async def test_redis_unreachable_at_startup_is_retried(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    hook = Hook()
    worker = make_worker(hook)
    await fast_blocks(worker, monkeypatch)
    real = worker.ensure_group
    failures = [redis.ConnectionError("down"), redis.ConnectionError("still down")]

    async def flaky(start: str = "0") -> None:
        if failures:
            raise failures.pop(0)
        await real(start)

    monkeypatch.setattr(worker, "ensure_group", flaky)
    redis_db.xadd(STREAM_KEY, THRESHOLD)
    with caplog.at_level(logging.WARNING, logger="agentmeter.worker"):
        task = await running(worker)
        await until(lambda: len(hook.delivered) == 1)
        await stop(task)
    assert not failures  # both failures were met, and it went on
    assert caplog.text.count("worker loop error") == 2


async def test_a_deleted_stream_is_recreated_and_new_alerts_still_arrive(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    hook = Hook()
    worker = make_worker(hook)
    await fast_blocks(worker, monkeypatch)
    redis_db.xadd(STREAM_KEY, THRESHOLD)
    with caplog.at_level(logging.WARNING, logger="agentmeter.worker"):
        task = await running(worker)
        await until(lambda: len(hook.delivered) == 1)
        redis_db.flushdb()  # stream and group gone
        new = redis_db.xadd(STREAM_KEY, BREAKER)  # the proxy writes again
        await until(lambda: len(hook.delivered) == 2)
        await stop(task)
    assert hook.delivered[1].endswith(f"(event {new})")
    assert "consumer group am:alerts is gone" in caplog.text
    assert redis_db.xinfo_groups(STREAM_KEY)[0]["name"] == ALERTS_GROUP


async def test_a_destroyed_group_does_not_repost_old_alerts(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = Hook()
    worker = make_worker(hook)
    await fast_blocks(worker, monkeypatch)
    for _ in range(3):
        redis_db.xadd(STREAM_KEY, THRESHOLD)
    task = await running(worker)
    await until(lambda: len(hook.delivered) == 3)
    redis_db.xgroup_destroy(STREAM_KEY, ALERTS_GROUP)  # the stream and its entries stay
    new = redis_db.xadd(STREAM_KEY, BREAKER)
    await until(lambda: len(hook.delivered) == 4)
    await asyncio.sleep(0.3)  # time enough for a replay of the old three to show up
    await stop(task)
    assert len(hook.delivered) == 4  # recreated after the last one seen, not from "0"
    assert hook.delivered[3].endswith(f"(event {new})")


async def test_other_errors_are_retried_too(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    hook = Hook()
    worker = make_worker(hook)
    real = worker.run_once
    errors = [redis.ResponseError("BUSY Redis is busy"), redis.TimeoutError("slow")]

    async def flaky(block_ms: int | None = None) -> int:
        if errors:
            raise errors.pop(0)
        return await real(block_ms=50)

    monkeypatch.setattr(worker, "run_once", flaky)
    redis_db.xadd(STREAM_KEY, THRESHOLD)
    with caplog.at_level(logging.WARNING, logger="agentmeter.worker"):
        task = await running(worker)
        await until(lambda: len(hook.delivered) == 1)
        await stop(task)
    assert caplog.text.count("worker loop error") == 2
    assert "is gone" not in caplog.text  # not mistaken for a lost group


async def test_a_retried_older_alert_does_not_move_the_marker_back(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = Hook([500])  # the first post (A) fails; it's retried once idle
    worker = make_worker(hook)
    await fast_blocks(worker, monkeypatch)
    a = redis_db.xadd(STREAM_KEY, THRESHOLD)
    b = redis_db.xadd(STREAM_KEY, BREAKER)
    task = await running(worker)
    await until(lambda: len(hook.delivered) == 2)  # B, then A on retry
    assert worker.last_seen == b  # still the newest, after handling the older A
    redis_db.xgroup_destroy(STREAM_KEY, ALERTS_GROUP)
    c = redis_db.xadd(STREAM_KEY, THRESHOLD)
    await until(lambda: len(hook.delivered) == 3)
    await asyncio.sleep(0.3)
    await stop(task)
    assert [t.rsplit("(event ", 1)[1].rstrip(")") for t in hook.delivered] == [b, a, c]


async def test_entries_claimed_from_another_consumer_count_as_seen(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = Hook()
    worker = make_worker(hook)
    await fast_blocks(worker, monkeypatch)
    await worker.ensure_group()
    ids = [redis_db.xadd(STREAM_KEY, THRESHOLD) for _ in range(2)]
    # Another worker read them and died before acking: this one only ever claims them.
    redis_db.xreadgroup(ALERTS_GROUP, "dead-worker", {STREAM_KEY: ">"})
    await asyncio.sleep(0.25)  # past retry_idle_seconds
    task = await running(worker)
    await until(lambda: len(hook.delivered) == 2)
    assert worker.last_seen == ids[1]
    redis_db.xgroup_destroy(STREAM_KEY, ALERTS_GROUP)
    redis_db.xadd(STREAM_KEY, BREAKER)
    await until(lambda: len(hook.delivered) == 3)
    await asyncio.sleep(0.3)
    await stop(task)
    assert len(hook.delivered) == 3  # the claimed two weren't posted again


def test_the_marker_orders_ids_by_number_not_text(make_worker) -> None:
    worker = make_worker(Hook())
    for entry_id in ("5-2", "5-10", "5-9", "4-99"):
        worker._saw(entry_id)
    assert worker.last_seen == "5-10"  # as text, "5-2" > "5-10"


@pytest.mark.parametrize("error", [redis.ConnectionError("down"), redis.ResponseError("BUSY")])
async def test_a_lasting_error_is_retried_at_a_pause_not_in_a_tight_loop(
    make_worker, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    worker = make_worker(Hook())
    tries = 0

    async def down(start: str = "0") -> None:
        nonlocal tries
        tries += 1
        raise error

    monkeypatch.setattr(worker, "ensure_group", down)
    task = await running(worker)  # retry_pause 0.05 s
    await asyncio.sleep(0.5)
    await stop(task)
    # About 10 at that pause; a loop with no pause would try thousands of times. Only an
    # upper bound, so a slow machine can't fail it.
    assert 1 <= tries <= 50
