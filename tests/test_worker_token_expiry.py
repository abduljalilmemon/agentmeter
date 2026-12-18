"""The worker warns at startup about tokens its /metrics accepts that have expired or
expire within a week, as the proxy does (app.config.warn_expiring)."""

import logging
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import SecretStr

import worker.alerts as alerts
from app.config import EXPIRY_WARNING, Credential, warn_expiring
from tests.conftest import make_settings
from worker.alerts import AlertWorker

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)


def at(delta: timedelta) -> str:
    return (datetime.now(UTC) + delta).isoformat()


async def worker_startup_log(caplog: pytest.LogCaptureFixture, monkeypatch, **settings) -> str:
    async def stop(self: AlertWorker) -> None:
        return None

    monkeypatch.setattr(alerts, "load_settings", lambda: make_settings(**settings))
    monkeypatch.setattr(alerts, "serve_metrics", lambda reg, s: None)
    monkeypatch.setattr(AlertWorker, "run_forever", stop)
    with caplog.at_level(logging.WARNING, logger="agentmeter.worker"):
        assert await alerts.main([]) == 0
    return "\n".join(r.getMessage() for r in caplog.records if r.name == "agentmeter.worker")


async def test_warns_about_a_metrics_token_expiring_soon(caplog, monkeypatch) -> None:
    text = await worker_startup_log(
        caplog, monkeypatch, metrics_token="met", metrics_token_expires=at(timedelta(days=2))
    )
    assert "metrics token operator=metrics token=current expires" in text


async def test_warns_about_expired_tokens_it_accepts(caplog, monkeypatch) -> None:
    text = await worker_startup_log(
        caplog,
        monkeypatch,
        metrics_token="met",
        metrics_token_previous="old",
        metrics_token_previous_expires=at(-timedelta(days=1)),
        admin_tokens={"alice": {"token": "tok-a", "expires": at(timedelta(days=1))}},
    )
    assert "metrics token operator=metrics token=previous expired" in text
    assert "admin token operator=alice token=current expires" in text  # accepted on /metrics


async def test_quiet_when_nothing_expires_soon(caplog, monkeypatch) -> None:
    text = await worker_startup_log(
        caplog, monkeypatch, metrics_token="met", metrics_token_expires=at(timedelta(days=30))
    )
    assert "token operator" not in text


async def test_quiet_while_its_metrics_are_open(caplog, monkeypatch) -> None:
    # Without metrics_token the worker checks no token: the proxy warns about admin ones.
    text = await worker_startup_log(
        caplog, monkeypatch, admin_tokens={"alice": {"token": "t", "expires": at(timedelta(0))}}
    )
    assert "token operator" not in text


@pytest.mark.parametrize(
    ("left", "warned"),
    [
        (EXPIRY_WARNING, False),  # exactly a week: not yet
        (EXPIRY_WARNING - timedelta(seconds=1), True),
        (timedelta(0), True),  # expires now: expired
        (-timedelta(days=3), True),
    ],
)
def test_warn_expiring_window(left: timedelta, warned: bool, caplog) -> None:
    cred = Credential("alice", "current", SecretStr("t"), "admin", NOW + left)
    never = Credential("bob", "current", SecretStr("u"))  # no expiry: never warned
    log = logging.getLogger("test.expiry")
    with caplog.at_level(logging.WARNING, logger="test.expiry"):
        assert warn_expiring([cred, never], log, now=NOW) == ([cred] if warned else [])
    assert ("operator=alice" in caplog.text) is warned
    assert "operator=bob" not in caplog.text
    if warned:
        assert ("expired" in caplog.text) is (left <= timedelta(0))
