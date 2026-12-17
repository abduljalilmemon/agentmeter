"""The alert worker's /metrics, with the proxy's ``metrics_token`` rule.

prometheus_client's ``start_http_server`` can't ask for a token, so this wraps its WSGI
app: open while ``metrics_token`` is unset; once it is set, a request needs
``Authorization: Bearer <token>`` with ``metrics_token`` (or the token it replaces, or
an admin token), unexpired, exactly as the proxy's ``GET /metrics``.
"""

from __future__ import annotations

import hmac
import json
import logging
import threading
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from socketserver import ThreadingMixIn
from typing import Any
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from prometheus_client import CollectorRegistry, make_wsgi_app

from app.config import Credential, Settings

log = logging.getLogger("agentmeter.worker")

WSGIApp = Callable[[dict[str, Any], Callable[..., Any]], Iterable[bytes]]


def _given_token(environ: dict[str, Any]) -> str | None:
    scheme, _, given = environ.get("HTTP_AUTHORIZATION", "").partition(" ")
    given = given.strip()
    return given if scheme.lower() == "bearer" and given else None


def _match(given: str | None, creds: list[Credential]) -> Credential | None:
    if given is None:
        return None
    for cred in creds:
        if hmac.compare_digest(given.encode(), cred.secret.get_secret_value().encode()):
            return cred
    return None


def metrics_app(
    registry: CollectorRegistry,
    settings: Settings,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> WSGIApp:
    """The registry's WSGI app, behind ``metrics_token`` when it is set."""
    inner = make_wsgi_app(registry)
    if settings.metrics_token is None:
        return inner
    creds = [*settings.metrics_credentials(), *settings.admin_credentials()]

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        cred = _match(_given_token(environ), creds)
        if cred is not None and not cred.expired(now()):
            return inner(environ, start_response)
        if cred is not None:
            log.warning("expired token refused operator=%s token=%s", cred.operator, cred.kind)
            detail = "Token expired"
        else:
            detail = "Invalid or missing metrics token"
        body = json.dumps({"detail": detail}).encode()
        start_response(
            "401 Unauthorized",
            [
                ("Content-Type", "application/json"),
                ("Content-Length", str(len(body))),
                ("WWW-Authenticate", "Bearer"),
            ],
        )
        return [body]

    return app


class _Server(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class _QuietHandler(WSGIRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass  # one line per scrape is noise


def serve_metrics(
    registry: CollectorRegistry,
    settings: Settings,
    host: str = "0.0.0.0",
    port: int | None = None,
) -> tuple[WSGIServer, threading.Thread]:
    """Serve /metrics on ``port`` (default ``worker_metrics_port``) in a daemon thread."""
    server = make_server(
        host,
        settings.worker_metrics_port if port is None else port,
        metrics_app(registry, settings),
        server_class=_Server,
        handler_class=_QuietHandler,
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="metrics")
    thread.start()
    return server, thread
