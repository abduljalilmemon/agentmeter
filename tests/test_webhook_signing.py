"""Signed alert webhooks (worker/webhook.py, alerts.webhook_secret)."""

import hashlib
import hmac
import json
from pathlib import Path

import httpx
import pytest
import redis
import redis.asyncio as aredis
import yaml

from app.config import load_settings
from app.events import STREAM_KEY
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_dead_letter_replay import dead
from tests.test_worker import BREAKER, HOOK, THRESHOLD
from worker.alerts import AlertWorker, replay_dead
from worker.webhook import (
    SIGNATURE_HEADER,
    TIMESTAMP_HEADER,
    TOLERANCE_SECONDS,
    post_alert,
    sign,
    verify,
)

SECRET = "whsec-test"
NOW = 1_765_000_000
REPO_ROOT = Path(__file__).resolve().parent.parent


class Receiver:
    """A webhook that records each request and answers ``status``."""

    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status)

    def check(self, request: httpx.Request, secret: str = SECRET) -> bool:
        """What a receiver does: verify the raw body against the two headers."""
        return verify(
            secret,
            request.headers[TIMESTAMP_HEADER],
            request.content,
            request.headers[SIGNATURE_HEADER],
            now=int(request.headers[TIMESTAMP_HEADER]),
        )


def settings(secret: str | None = SECRET):
    return make_settings(alerts={"webhook_url": HOOK, "webhook_secret": secret})


# --- sign / verify


def test_sign_is_hmac_sha256_of_timestamp_dot_body() -> None:
    body = b'{"text": "hi"}'
    want = hmac.new(SECRET.encode(), b"1765000000." + body, hashlib.sha256).hexdigest()
    assert sign(SECRET, NOW, body) == f"v1={want}"


def test_verify_accepts_its_own_signature() -> None:
    body = b'{"text": "hi"}'
    assert verify(SECRET, str(NOW), body, sign(SECRET, NOW, body), now=NOW)


@pytest.mark.parametrize(
    ("secret", "timestamp", "body", "why"),
    [
        ("other-secret", str(NOW), b'{"text": "hi"}', "wrong secret"),
        (SECRET, str(NOW), b'{"text": "hi!"}', "body changed"),
        (SECRET, str(NOW + 1), b'{"text": "hi"}', "timestamp changed"),
        (SECRET, "soon", b'{"text": "hi"}', "timestamp not a number"),
    ],
)
def test_verify_rejects_anything_changed(secret, timestamp, body, why) -> None:
    signature = sign(SECRET, NOW, b'{"text": "hi"}')
    assert not verify(secret, timestamp, body, signature, now=NOW), why


def test_verify_rejects_another_scheme() -> None:
    body = b"{}"
    v0 = sign(SECRET, NOW, body).replace("v1=", "v0=")
    assert not verify(SECRET, str(NOW), body, v0, now=NOW)


@pytest.mark.parametrize(
    ("age", "ok"),
    [
        (TOLERANCE_SECONDS, True),
        (TOLERANCE_SECONDS + 1, False),
        (-TOLERANCE_SECONDS, True),
        (-TOLERANCE_SECONDS - 1, False),
    ],
)
def test_verify_rejects_old_and_future_timestamps(age: int, ok: bool) -> None:
    body = b"{}"
    signature = sign(SECRET, NOW, body)
    assert verify(SECRET, str(NOW), body, signature, now=NOW + age) is ok


# --- post_alert


async def test_unsigned_without_a_secret() -> None:
    receiver = Receiver()
    async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as http:
        await post_alert(http, settings(secret=None), "budget at 50%")
    (request,) = receiver.requests
    assert json.loads(request.content) == {"text": "budget at 50%"}
    assert request.headers["content-type"] == "application/json"
    assert TIMESTAMP_HEADER not in request.headers
    assert SIGNATURE_HEADER not in request.headers


async def test_signed_with_a_secret() -> None:
    receiver = Receiver()
    async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as http:
        await post_alert(http, settings(), "budget at 50%", clock=lambda: NOW + 0.9)
    (request,) = receiver.requests
    assert json.loads(request.content) == {"text": "budget at 50%"}
    assert request.headers[TIMESTAMP_HEADER] == str(NOW)
    assert request.headers[SIGNATURE_HEADER] == sign(SECRET, NOW, request.content)
    assert receiver.check(request)
    assert not receiver.check(request, secret="other-secret")


async def test_each_post_is_signed_at_its_own_time() -> None:
    receiver = Receiver()
    times = iter([NOW, NOW + 60])
    async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as http:
        for _ in range(2):
            await post_alert(http, settings(), "same text", clock=lambda: next(times))
    first, again = receiver.requests
    assert first.content == again.content
    assert first.headers[TIMESTAMP_HEADER] != again.headers[TIMESTAMP_HEADER]
    assert first.headers[SIGNATURE_HEADER] != again.headers[SIGNATURE_HEADER]
    assert receiver.check(first) and receiver.check(again)


async def test_post_alert_needs_a_webhook() -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(Receiver())) as http:
        with pytest.raises(ValueError, match="webhook_url"):
            await post_alert(http, make_settings(alerts={"webhook_secret": SECRET}), "x")


# --- the worker and replay-dead sign their posts


@pytest.mark.usefixtures("redis_db")
async def test_the_worker_signs_what_it_delivers(redis_db: redis.Redis) -> None:
    redis_db.xadd(STREAM_KEY, THRESHOLD)
    redis_db.xadd(STREAM_KEY, BREAKER)
    receiver = Receiver()
    client = aredis.from_url(TEST_REDIS_URL, decode_responses=True)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as http:
            worker = AlertWorker(client, settings(), http, "w1")
            await worker.ensure_group()
            await worker.run_once(block_ms=None)
    finally:
        await client.aclose()
    assert worker.posted == 2
    assert [receiver.check(r) for r in receiver.requests] == [True, True]


@pytest.mark.usefixtures("redis_db")
async def test_replay_dead_signs_what_it_posts(redis_db: redis.Redis) -> None:
    dead(redis_db, THRESHOLD)
    receiver = Receiver()
    client = aredis.from_url(TEST_REDIS_URL, decode_responses=True)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as http:
            result = await replay_dead(client, settings(), http)
    finally:
        await client.aclose()
    assert len(result.replayed) == 1
    (request,) = receiver.requests
    assert receiver.check(request)
    assert json.loads(request.content)["text"].endswith("(replayed)")


# --- configuration


def test_an_empty_secret_is_no_secret() -> None:
    assert settings(secret="").alerts.webhook_secret is None


def test_the_secret_stays_out_of_reprs() -> None:
    assert SECRET not in repr(settings().alerts)


def test_the_shipped_config_reads_the_secret_from_the_environment(monkeypatch) -> None:
    config = REPO_ROOT / "agentmeter.yaml"
    assert load_settings(config).alerts.webhook_secret is None
    monkeypatch.setenv("ALERT_WEBHOOK_SECRET", SECRET)
    assert load_settings(config).alerts.webhook_secret.get_secret_value() == SECRET


def test_compose_passes_the_secret_to_the_worker() -> None:
    services = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    env = services["services"]["worker"]["environment"]
    assert env["ALERT_WEBHOOK_SECRET"] == "${ALERT_WEBHOOK_SECRET:-}"
