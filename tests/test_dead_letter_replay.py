"""Replaying dead-lettered alerts (python -m worker.alerts list-dead / replay-dead)."""

import asyncio
from collections.abc import AsyncIterator

import httpx
import pytest
import redis
import redis.asyncio as aredis

import worker.alerts as alerts
from app.config import Settings
from app.events import AUDIT_KEY, DEAD_LETTER_KEY, STREAM_KEY
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_worker import BREAKER, HOOK, THRESHOLD, Hook
from worker.alerts import AlertWorker, replay_dead

pytestmark = pytest.mark.usefixtures("redis_db")

REAL_ASYNC_CLIENT = httpx.AsyncClient


def dead(r: redis.Redis, fields: dict[str, str], event_id: str = "1-0") -> str:
    return r.xadd(DEAD_LETTER_KEY, {**fields, "event_id": event_id, "attempts": "10"})


@pytest.fixture
async def aclient() -> AsyncIterator[aredis.Redis]:
    client = aredis.from_url(TEST_REDIS_URL, decode_responses=True)
    yield client
    await client.aclose()


async def replay(client, hook: Hook, **kwargs) -> alerts.ReplayResult:
    async with httpx.AsyncClient(transport=httpx.MockTransport(hook)) as http:
        return await replay_dead(
            client, make_settings(alerts={"webhook_url": HOOK}), http, **kwargs
        )


async def test_replays_oldest_first_and_deletes_each_after_a_2xx(redis_db, aclient) -> None:
    first = dead(redis_db, THRESHOLD, "5-0")
    second = dead(redis_db, BREAKER, "6-0")
    hook = Hook()
    result = await replay(aclient, hook)
    assert (result.replayed, result.failed, result.remaining) == ([first, second], [], 0)
    assert hook.delivered[0].endswith("(event 5-0) (replayed)")
    assert "crossed 50%" in hook.delivered[0] and "attempts" not in hook.delivered[0]
    assert hook.delivered[1].endswith("(event 6-0) (replayed)")
    assert redis_db.xlen(DEAD_LETTER_KEY) == 0


@pytest.mark.parametrize("failure", [500, httpx.ConnectError("down")])
async def test_a_failed_replay_stays_dead_lettered(redis_db, aclient, failure) -> None:
    first = dead(redis_db, THRESHOLD)
    second = dead(redis_db, BREAKER)
    result = await replay(aclient, Hook([failure]))  # the first fails, the rest go on
    assert (result.replayed, result.failed, result.remaining) == ([second], [first], 1)
    ((left, fields),) = redis_db.xrange(DEAD_LETTER_KEY)
    assert left == first and fields["attempts"] == "10"  # untouched, for the next replay


async def test_replay_by_id_and_limit(redis_db, aclient) -> None:
    ids = [dead(redis_db, THRESHOLD, f"{i}-0") for i in range(1, 5)]
    result = await replay(aclient, Hook(), ids=[ids[2], "9-9"])
    assert (result.replayed, result.missing, result.remaining) == ([ids[2]], ["9-9"], 3)
    result = await replay(aclient, Hook(), limit=2)
    assert (result.replayed, result.remaining) == ([ids[0], ids[1]], 1)


async def test_nothing_to_replay_to_without_a_webhook(redis_db, aclient) -> None:
    dead(redis_db, THRESHOLD)
    async with httpx.AsyncClient() as http:
        with pytest.raises(ValueError, match="webhook_url"):
            await replay_dead(aclient, make_settings(), http)
    assert redis_db.xlen(DEAD_LETTER_KEY) == 1


async def test_a_worker_dead_letter_can_be_replayed(redis_db, aclient) -> None:
    """End to end: the worker dead-letters an alert, the replay delivers it."""
    entry = redis_db.xadd(STREAM_KEY, THRESHOLD)
    settings = make_settings(
        alerts={"webhook_url": HOOK, "retry_idle_seconds": 0.05, "max_attempts": 1}
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(Hook([500]))) as http:
        worker = AlertWorker(aclient, settings, http, "w1")
        await worker.ensure_group()
        await worker.run_once()  # delivery 1 fails
        await asyncio.sleep(0.1)
        await worker.run_once()  # delivery 2 exceeds max_attempts: dead-lettered
    assert worker.dead == 1
    hook = Hook()
    result = await replay(aclient, hook)
    assert len(result.replayed) == 1
    assert hook.delivered == [
        f":warning: AgentMeter: run budget `run:r1` crossed 50%: spent $0.0005 of $0.001 "
        f"(last call: run `r1`) (event {entry}) (replayed)"
    ]


# --- the command line ---------------------------------------------------------------


@pytest.fixture
def cli(monkeypatch: pytest.MonkeyPatch):
    """main() with settings and the webhook replaced."""

    def run(argv: list[str], hook: Hook | None = None, webhook: str | None = HOOK) -> int:
        alerts_cfg = {"webhook_url": webhook} if webhook else {}
        settings: Settings = make_settings(redis_url=TEST_REDIS_URL, alerts=alerts_cfg)
        monkeypatch.setattr(alerts, "load_settings", lambda: settings)
        transport = httpx.MockTransport(hook or Hook())
        monkeypatch.setattr(
            alerts.httpx, "AsyncClient", lambda **kw: REAL_ASYNC_CLIENT(transport=transport, **kw)
        )
        return asyncio.run(alerts.main(argv))

    return run


def test_list_dead(redis_db, cli, capsys: pytest.CaptureFixture[str]) -> None:
    first = dead(redis_db, THRESHOLD, "5-0")
    dead(redis_db, BREAKER, "6-0")
    assert cli(["list-dead", "--limit", "1"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith(f"{first} attempts=10 :warning: AgentMeter: run budget")
    assert out[0].endswith("(event 5-0)")
    assert out[1] == "1 shown, 2 dead-lettered"
    assert redis_db.xlen(DEAD_LETTER_KEY) == 2  # listing changes nothing


def test_replay_dead_exit_codes(redis_db, cli, capsys: pytest.CaptureFixture[str]) -> None:
    first = dead(redis_db, THRESHOLD)
    assert cli(["replay-dead"], Hook([500])) == 1
    assert capsys.readouterr().out.strip() == f"0 replayed, 1 failed, 1 left in {DEAD_LETTER_KEY}"
    assert cli(["replay-dead", "--id", first]) == 0
    assert capsys.readouterr().out.strip() == f"1 replayed, 0 failed, 0 left in {DEAD_LETTER_KEY}"
    assert cli(["replay-dead", "--id", first]) == 1  # gone now
    assert "not in am:alerts:dead" in capsys.readouterr().err


def test_replay_dead_needs_a_webhook(redis_db, cli, capsys: pytest.CaptureFixture[str]) -> None:
    dead(redis_db, THRESHOLD)
    assert cli(["replay-dead"], webhook=None) == 2
    assert "webhook_url is not set" in capsys.readouterr().err
    assert cli(["list-dead", "--limit", "0"]) == 2
    assert redis_db.xlen(DEAD_LETTER_KEY) == 1


def test_replay_dead_records_the_operator(redis_db, cli, monkeypatch) -> None:
    dead(redis_db, THRESHOLD)
    dead(redis_db, THRESHOLD)
    assert cli(["replay-dead", "--operator", "carol", "--limit", "1"]) == 0
    monkeypatch.setattr(alerts, "_os_user", lambda: "dave")  # the default
    assert cli(["replay-dead"]) == 0
    events = [f for _, f in redis_db.xrange(AUDIT_KEY)]
    assert [(e["via"], e["operator"]) for e in events] == [("cli", "carol"), ("cli", "dave")]
    assert all(e["client"] for e in events)  # the host it ran on
