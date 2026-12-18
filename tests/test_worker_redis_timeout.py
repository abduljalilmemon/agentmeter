"""The worker's Redis client has timeouts (redis_timeout_seconds), sized so its own
blocking XREADGROUP isn't mistaken for a dead Redis."""

import asyncio
import socket
from collections.abc import Iterator

import httpx
import pytest
import redis
import redis.asyncio as aredis

import worker.alerts as alerts
from tests.conftest import make_settings
from worker.alerts import BLOCK_MS, AlertWorker, worker_redis

pytestmark = pytest.mark.usefixtures("redis_db")


@pytest.fixture
def silent_redis() -> Iterator[str]:
    """A port that accepts connections (the backlog) but never answers a command."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen(16)
        yield f"redis://127.0.0.1:{s.getsockname()[1]}/0"


async def run_once(settings, block_ms: int) -> int:
    client = worker_redis(settings, block_ms)
    try:
        async with httpx.AsyncClient() as http:
            worker = AlertWorker(client, settings, http, "c1")
            return await worker.run_once(block_ms=block_ms)
    finally:
        await client.aclose()


def test_timeouts_come_from_the_setting() -> None:
    client = worker_redis(make_settings(redis_timeout_seconds=2.5))
    kwargs = client.connection_pool.connection_kwargs
    assert kwargs["socket_connect_timeout"] == 2.5
    assert kwargs["socket_timeout"] == 2.5 + BLOCK_MS / 1000  # room for the blocking read
    assert kwargs["decode_responses"] is True


async def test_a_silent_redis_raises_instead_of_hanging(silent_redis: str) -> None:
    settings = make_settings(redis_url=silent_redis, redis_timeout_seconds=0.2)
    with pytest.raises(redis.TimeoutError):  # run_forever logs it and tries again
        # The outer bound is loose: it only fails if the worker would hang.
        await asyncio.wait_for(run_once(settings, block_ms=100), timeout=15)


async def test_a_blocking_read_longer_than_the_timeout_is_not_an_error(
    redis_db: redis.Redis,
) -> None:
    # Nothing to read: XREADGROUP waits the whole 1.5 s, past redis_timeout_seconds.
    settings = make_settings(redis_timeout_seconds=0.2)
    async with aredis.from_url(settings.redis_url) as client, httpx.AsyncClient() as http:
        await AlertWorker(client, settings, http, "c1").ensure_group()
    assert await run_once(settings, block_ms=1500) == 0


async def test_the_worker_and_the_dead_letter_commands_use_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = make_settings(redis_timeout_seconds=3.0)
    made: list[float] = []
    real = alerts.worker_redis

    def spy(s, block_ms: int = BLOCK_MS):
        client = real(s, block_ms)
        made.append(client.connection_pool.connection_kwargs["socket_connect_timeout"])
        return client

    async def stop(self: AlertWorker) -> None:
        return None

    monkeypatch.setattr(alerts, "load_settings", lambda: settings)
    monkeypatch.setattr(alerts, "worker_redis", spy)
    monkeypatch.setattr(alerts, "serve_metrics", lambda reg, s: None)
    monkeypatch.setattr(AlertWorker, "run_forever", stop)
    assert await alerts.main([]) == 0
    assert await alerts.main(["list-dead"]) == 0
    assert made == [3.0, 3.0]
