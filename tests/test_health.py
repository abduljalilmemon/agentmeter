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
        start = time.monotonic()
        resp = client.get("/healthz")
        elapsed = time.monotonic() - start
    assert resp.status_code == 503
    assert elapsed < 0.8  # the configured 0.2 s, not the 1 s default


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


def test_healthz_gives_up_on_a_ping_after_the_timeout(redis_db: redis.Redis) -> None:
    import asyncio

    app = create_app(Settings(redis_url=TEST_REDIS_URL, redis_timeout_seconds=0.2))
    with TestClient(app) as client:

        async def hang() -> bool:  # e.g. waiting for a free connection, not on a socket
            await asyncio.sleep(30)
            return True

        app.state.redis.ping = hang
        start = time.monotonic()
        resp = client.get("/healthz")
        elapsed = time.monotonic() - start
    assert resp.status_code == 503 and elapsed < 0.8
