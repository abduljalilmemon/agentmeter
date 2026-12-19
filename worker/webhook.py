"""Posting alerts to the webhook, signed when ``alerts.webhook_secret`` is set.

A signed post carries two headers::

    X-AgentMeter-Timestamp: 1765000000
    X-AgentMeter-Signature: v1=<hex HMAC-SHA256 of "<timestamp>.<body>" with the secret>

The body is signed exactly as sent. A receiver recomputes the HMAC over the raw body
(before parsing the JSON), compares it in constant time and rejects timestamps too far
from its own clock, so a captured post can't be replayed later. :func:`verify` does that
and can be copied as is. Each retry is signed again with a fresh timestamp.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import Callable

import httpx

from app.config import Settings

TIMESTAMP_HEADER = "X-AgentMeter-Timestamp"
SIGNATURE_HEADER = "X-AgentMeter-Signature"
VERSION = "v1"
TOLERANCE_SECONDS = 300  # what verify() accepts by default, either side of now


def sign(secret: str, timestamp: int, body: bytes) -> str:
    """The signature header's value for ``body`` posted at ``timestamp`` (Unix seconds)."""
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256)
    return f"{VERSION}={mac.hexdigest()}"


def verify(
    secret: str,
    timestamp: str,
    body: bytes,
    signature: str,
    now: float | None = None,
    tolerance: int = TOLERANCE_SECONDS,
) -> bool:
    """True when ``signature`` is ``body``'s, made at ``timestamp``, within ``tolerance``
    seconds of ``now``. For receivers: pass the two headers and the raw body."""
    try:
        ts = int(timestamp)
    except ValueError:
        return False
    if abs((time.time() if now is None else now) - ts) > tolerance:
        return False
    return hmac.compare_digest(sign(secret, ts, body).encode(), signature.encode())


async def post_alert(
    http: httpx.AsyncClient,
    settings: Settings,
    text: str,
    clock: Callable[[], float] = time.time,
) -> httpx.Response:
    """POST ``{"text": text}`` to ``alerts.webhook_url``, signed if there's a secret."""
    url = settings.alerts.webhook_url
    if not url:
        raise ValueError("alerts.webhook_url is not set")
    body = json.dumps({"text": text}).encode()
    headers = {"Content-Type": "application/json"}
    secret = settings.alerts.webhook_secret
    if secret is not None:
        timestamp = int(clock())
        headers[TIMESTAMP_HEADER] = str(timestamp)
        headers[SIGNATURE_HEADER] = sign(secret.get_secret_value(), timestamp, body)
    return await http.post(url, content=body, headers=headers)
