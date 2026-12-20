"""Container healthchecks, for docker compose (standard library and prometheus_client only).

    python -m app.healthcheck proxy    # GET /healthz answers 200 (Redis reachable)
    python -m app.healthcheck worker   # the alert loop got through to Redis recently

The worker check reads ``am_worker_last_loop_timestamp_seconds`` from the worker's own
``/metrics`` (with ``metrics_token`` when set): the process answering is not enough,
since a worker whose loop is stuck or can't reach Redis still serves ``/metrics``.
Exit 0: healthy. Exit 1: not, with the reason on stderr.
"""

from __future__ import annotations

import argparse
import sys
import time
import urllib.error
import urllib.request
from typing import TYPE_CHECKING

from prometheus_client.parser import text_string_to_metric_families

if TYPE_CHECKING:
    from app.config import Settings

PROXY_URL = "http://127.0.0.1:8080/healthz"
LAST_LOOP = "am_worker_last_loop_timestamp_seconds"
MAX_AGE_SECONDS = 60.0  # the loop passes at least every 5 s while Redis answers
TIMEOUT_SECONDS = 3.0


class Unhealthy(Exception):
    pass


def _get(url: str, token: str | None = None) -> str:
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return response.read().decode()
    except urllib.error.HTTPError as exc:
        raise Unhealthy(f"{url} answered {exc.code}") from exc
    except (urllib.error.URLError, OSError) as exc:
        raise Unhealthy(f"{url}: {exc}") from exc


def check_proxy(url: str | None = None) -> str:
    _get(url or PROXY_URL)  # /healthz answers 503 without Redis
    return "proxy healthy"


def check_worker(
    settings: Settings, now: float | None = None, max_age: float = MAX_AGE_SECONDS
) -> str:
    token = settings.metrics_token.get_secret_value() if settings.metrics_token else None
    text = _get(f"http://127.0.0.1:{settings.worker_metrics_port}/metrics", token)
    last = next(
        (
            s.value
            for f in text_string_to_metric_families(text)
            if f.name == LAST_LOOP
            for s in f.samples
        ),
        None,
    )
    if last is None:
        raise Unhealthy(f"{LAST_LOOP} is missing from /metrics")
    if last <= 0:
        raise Unhealthy("the alert loop hasn't completed a pass yet")
    age = (time.time() if now is None else now) - last
    if age > max_age:
        raise Unhealthy(f"the alert loop's last pass was {age:.0f} s ago (limit {max_age:.0f})")
    return f"worker healthy (last pass {age:.0f} s ago)"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.healthcheck")
    parser.add_argument("service", choices=["proxy", "worker"])
    parser.add_argument("--max-age", type=float, default=MAX_AGE_SECONDS)
    args = parser.parse_args(argv)
    try:
        if args.service == "proxy":
            print(check_proxy())
        else:
            from app.config import load_settings  # slow to import: only where needed

            print(check_worker(load_settings(), max_age=args.max_age))
    except Unhealthy as exc:
        print(f"unhealthy: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
