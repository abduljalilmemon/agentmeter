import asyncio
import socket
import time
from collections.abc import Iterator

import pytest
import redis
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from tests.conftest import NO_REDIS, TEST_REDIS_URL


def test_healthz_redis_down() -> None:
    with TestClient(create_app(Settings(redis_url=NO_REDIS))) as client:
        resp = client.get("/healthz")
    assert resp.status_code == 503
    assert resp.json() == {"status": "degraded", "redis": False}


def test_healthz_redis_up(redis_db: redis.Redis) -> None:
    with TestClient(create_app(Settings(redis_url=TEST_REDIS_URL))) as client:
        resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "redis": True}


@pytest.fixture
def silent_redis() -> Iterator[str]:
    """A port that accepts connections (the backlog) but never answers a command."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen(16)
        yield f"redis://127.0.0.1:{s.getsockname()[1]}/0"


def test_redis_timeout_is_configurable(silent_redis: str) -> None:
    app = create_app(Settings(redis_url=silent_redis, redis_timeout_seconds=0.2))
    with TestClient(app) as client:
        kwargs = app.state.redis.connection_pool.connection_kwargs
        assert kwargs["socket_timeout"] == kwargs["socket_connect_timeout"] == 0.2
        resp = client.get("/healthz")
    assert resp.status_code == 503


def test_redis_timeout_defaults_to_one_second() -> None:
    app = create_app(Settings(redis_url=NO_REDIS))
    with TestClient(app):
        assert app.state.redis.connection_pool.connection_kwargs["socket_timeout"] == 1.0


@pytest.mark.parametrize("value", [0, -1, 61])
def test_redis_timeout_bounds(value: float) -> None:
    with pytest.raises(ValueError, match="redis_timeout_seconds"):
        Settings(redis_timeout_seconds=value)


def test_redis_timeout_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_REDIS_TIMEOUT_SECONDS", "2.5")
    assert Settings().redis_timeout_seconds == 2.5


def healthz_with_slow_ping(ping_seconds: float, timeout: float) -> tuple[int, float]:
    """/healthz's status and how long it took, with a ping that answers after
    ``ping_seconds`` (as if waiting for a free connection, not on a socket)."""
    app = create_app(Settings(redis_url=TEST_REDIS_URL, redis_timeout_seconds=timeout))
    with TestClient(app) as client:

        async def slow_ping() -> bool:
            await asyncio.sleep(ping_seconds)
            return True

        app.state.redis.ping = slow_ping
        start = time.monotonic()
        status = client.get("/healthz").status_code
        return status, time.monotonic() - start


def test_healthz_gives_up_on_a_hung_ping(redis_db: redis.Redis) -> None:
    status, elapsed = healthz_with_slow_ping(30, timeout=0.2)
    assert status == 503
    assert elapsed < 15  # gave up; didn't wait the 30 s out (loose: no speed assumed)


def test_healthz_waits_as_long_as_configured(redis_db: redis.Redis) -> None:
    # A 1.5 s ping is too slow for the 1 s default but well inside 10 s, so this
    # shows the setting is used without timing anything tightly.
    status, _ = healthz_with_slow_ping(1.5, timeout=10)
    assert status == 200
