"""The alert worker's /metrics follows the proxy's metrics_token rule (worker/metrics_http.py)."""

import logging
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from prometheus_client import CollectorRegistry

from app.metrics import WorkerMetrics
from tests.conftest import make_settings
from worker.metrics_http import metrics_app, serve_metrics

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
PAST = (NOW - timedelta(hours=1)).isoformat()
FUTURE = (NOW + timedelta(hours=1)).isoformat()


def scrape(token: str | None = None, **settings: object) -> httpx.Response:
    metrics = WorkerMetrics()
    metrics.delivered.inc()
    app = metrics_app(metrics.registry, make_settings(**settings), now=lambda: NOW)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    with httpx.Client(transport=httpx.WSGITransport(app=app), base_url="http://w") as c:
        return c.get("/metrics", headers=headers)


def served(resp: httpx.Response) -> bool:
    return resp.status_code == 200 and "am_alerts_delivered_total 1.0" in resp.text


def test_open_without_a_metrics_token() -> None:
    assert served(scrape())
    assert served(scrape(admin_token="adm"))  # an admin token alone doesn't close it


@pytest.mark.parametrize("token", [None, "wrong", "Bearer"])
def test_needs_the_token_once_it_is_set(token: str | None) -> None:
    resp = scrape(token, metrics_token="met")
    assert resp.status_code == 401
    assert resp.json() == {"detail": "Invalid or missing metrics token"}
    assert resp.headers["www-authenticate"] == "Bearer"
    assert "am_alerts" not in resp.text


def test_the_wrong_scheme_is_refused() -> None:
    metrics = WorkerMetrics()
    app = metrics_app(metrics.registry, make_settings(metrics_token="met"))
    with httpx.Client(transport=httpx.WSGITransport(app=app), base_url="http://w") as c:
        assert c.get("/metrics", headers={"Authorization": "Basic met"}).status_code == 401


@pytest.mark.parametrize(
    ("token", "settings"),
    [
        ("met", {}),
        ("old", {"metrics_token_previous": "old"}),  # during a rotation
        ("adm", {"admin_token": "adm"}),
        ("tok-alice", {"admin_tokens": {"alice": "tok-alice"}}),
        ("tok-rita", {"admin_tokens": {"rita": {"token": "tok-rita", "scope": "read"}}}),
        ("met", {"metrics_token_expires": FUTURE}),
    ],
)
def test_accepts_the_same_tokens_as_the_proxy(token: str, settings: dict) -> None:
    assert served(scrape(token, metrics_token="met", **settings))


@pytest.mark.parametrize(
    ("token", "settings"),
    [
        ("met", {"metrics_token_expires": PAST}),
        ("old", {"metrics_token_previous": "old", "metrics_token_previous_expires": PAST}),
        ("tok-alice", {"admin_tokens": {"alice": {"token": "tok-alice", "expires": PAST}}}),
    ],
)
def test_an_expired_token_is_refused(
    token: str, settings: dict, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="agentmeter.worker"):
        resp = scrape(token, metrics_token="met", **settings)
    assert resp.status_code == 401 and resp.json() == {"detail": "Token expired"}
    assert "expired token refused" in caplog.text


def test_serves_over_http_on_the_port() -> None:
    registry = CollectorRegistry()
    WorkerMetrics(registry).dead.inc()
    server, thread = serve_metrics(
        registry, make_settings(metrics_token="met"), host="127.0.0.1", port=0
    )
    try:
        assert server.server_port != 9101  # port=0: a free one, not worker_metrics_port
        url = f"http://127.0.0.1:{server.server_port}/metrics"
        assert httpx.get(url).status_code == 401
        resp = httpx.get(url, headers={"Authorization": "Bearer met"})
        assert resp.status_code == 200 and "am_alerts_dead_total 1.0" in resp.text
    finally:
        server.shutdown()
        server.server_close()
    thread.join(timeout=5)
    assert not thread.is_alive()


async def test_the_worker_serves_its_metrics_through_it(monkeypatch: pytest.MonkeyPatch) -> None:
    import worker.alerts as alerts

    settings = make_settings(metrics_token="met")
    served_with: list[tuple[CollectorRegistry, object]] = []

    async def stop(self: alerts.AlertWorker) -> None:
        served_with.append(("ran", self.metrics.registry))

    monkeypatch.setattr(alerts, "load_settings", lambda: settings)
    monkeypatch.setattr(alerts, "serve_metrics", lambda reg, s: served_with.append((reg, s)))
    monkeypatch.setattr(alerts.AlertWorker, "run_forever", stop)
    assert await alerts.main([]) == 0
    (registry, given), (ran, worker_registry) = served_with
    assert given is settings and ran == "ran"
    assert registry is worker_registry  # the worker's own counters are the ones served
