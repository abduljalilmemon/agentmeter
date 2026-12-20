"""Container healthchecks (app/healthcheck.py) and their compose wiring."""

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml
from prometheus_client import CollectorRegistry

from app import healthcheck
from app.healthcheck import Unhealthy, check_proxy, check_worker
from app.metrics import WorkerMetrics
from tests.conftest import make_settings
from worker.metrics_http import serve_metrics

NOW = 1_765_000_000.0
COMPOSE = (Path(__file__).resolve().parent.parent / "docker-compose.yml").read_text("utf-8")


@contextmanager
def healthz(status: int) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(status)
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/healthz"
    finally:
        server.shutdown()
        server.server_close()


@contextmanager
def worker(last_loop: float | None, token: str | None = None) -> Iterator[dict]:
    """A worker /metrics on a free port; yields the settings that point at it."""
    registry = CollectorRegistry()
    metrics = WorkerMetrics(registry)
    if last_loop is not None:
        metrics.last_loop.set(last_loop)
    else:
        registry.unregister(metrics.last_loop)
    server, thread = serve_metrics(
        registry, make_settings(metrics_token=token), host="127.0.0.1", port=0
    )
    try:
        yield {"worker_metrics_port": server.server_port, "metrics_token": token}
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


# --- proxy


def test_proxy_healthy_on_200() -> None:
    with healthz(200) as url:
        assert check_proxy(url) == "proxy healthy"


def test_proxy_unhealthy_on_503() -> None:
    with healthz(503) as url, pytest.raises(Unhealthy, match="answered 503"):
        check_proxy(url)


def test_proxy_unhealthy_when_nothing_listens() -> None:
    with healthz(200) as url:
        pass  # closed again: nothing listens there now
    with pytest.raises(Unhealthy, match="healthz"):
        check_proxy(url)


# --- worker


def test_worker_healthy_after_a_recent_pass() -> None:
    with worker(NOW - 5) as s:
        assert check_worker(make_settings(**s), now=NOW) == "worker healthy (last pass 5 s ago)"


@pytest.mark.parametrize(("age", "ok"), [(60, True), (61, False)])
def test_worker_unhealthy_once_the_loop_is_too_old(age: int, ok: bool) -> None:
    with worker(NOW - age) as s:
        if ok:
            check_worker(make_settings(**s), now=NOW)
        else:
            with pytest.raises(Unhealthy, match="61 s ago"):
                check_worker(make_settings(**s), now=NOW)


def test_max_age_is_configurable() -> None:
    with worker(NOW - 30) as s:
        with pytest.raises(Unhealthy, match="limit 10"):
            check_worker(make_settings(**s), now=NOW, max_age=10)


def test_worker_unhealthy_before_its_first_pass() -> None:
    with worker(0) as s, pytest.raises(Unhealthy, match="hasn't completed a pass"):
        check_worker(make_settings(**s), now=NOW)


def test_worker_unhealthy_without_the_metric() -> None:
    with worker(None) as s, pytest.raises(Unhealthy, match="missing"):
        check_worker(make_settings(**s), now=NOW)


def test_worker_sends_the_metrics_token() -> None:
    with worker(NOW, token="met") as s:
        assert check_worker(make_settings(**s), now=NOW).startswith("worker healthy")
        wrong = {**s, "metrics_token": "nope"}
        with pytest.raises(Unhealthy, match="answered 401"):
            check_worker(make_settings(**wrong), now=NOW)


# --- the command


def test_main_exit_codes(monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    with healthz(200) as url:
        monkeypatch.setattr(healthcheck, "PROXY_URL", url)
        assert healthcheck.main(["proxy"]) == 0
    assert healthcheck.main(["proxy"]) == 1  # the server is gone
    assert "unhealthy:" in capsys.readouterr().err


def test_main_worker_reads_the_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    with worker(NOW - 90) as s:
        monkeypatch.setattr("app.config.load_settings", lambda: make_settings(**s))
        assert healthcheck.main(["worker"]) == 1
        assert healthcheck.main(["worker", "--max-age", "1000000000000"]) == 0


# --- compose


@pytest.mark.parametrize("service", ["proxy", "worker"])
def test_compose_runs_the_healthcheck(service: str) -> None:
    check = yaml.safe_load(COMPOSE)["services"][service]["healthcheck"]
    assert check["test"] == ["CMD", "python", "-m", "app.healthcheck", service]
    assert "start_period" in check


def test_the_proxy_url_matches_the_port_compose_runs_it_on() -> None:
    services = yaml.safe_load(COMPOSE)["services"]
    assert "8080:8080" in services["proxy"]["ports"]
    assert healthcheck.PROXY_URL == "http://127.0.0.1:8080/healthz"
