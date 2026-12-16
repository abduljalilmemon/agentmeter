"""Audit trail: every admin action writes an admin_action event to am:audit, atomically
with the change, saying what it did, to what, and who asked. GET /admin/audit reads it."""

import httpx
import pytest
import redis
import redis.asyncio as aredis
from fastapi.testclient import TestClient

from app.breaker import BreakerClient, agent_breaker_key, agent_trips_key, breaker_key
from app.events import ALERT_TYPES, AUDIT_KEY, DEAD_LETTER_KEY, STREAM_KEY
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_worker import HOOK, THRESHOLD, Hook
from worker.alerts import replay_dead

pytestmark = pytest.mark.usefixtures("redis_db")

MSGS = [{"role": "user", "content": "step 0"}, {"role": "assistant", "content": "ok"}]


def client(**settings: object) -> TestClient:
    settings = {"admin_token": "new", "admin_token_previous": "old", **settings}
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def admin_actions(r: redis.Redis) -> list[dict[str, str]]:
    return [f for _, f in r.xrange(AUDIT_KEY)]


def loop_run(c: TestClient, run: str = "r1") -> None:
    for _ in range(3):  # the 3rd repeat opens the breaker (repeat_threshold 3)
        c.post(
            "/v1/chat/completions",
            json={"model": "gpt-4o-mini", "messages": MSGS},
            headers={"X-AM-Run-Id": run},
        )


def test_a_run_reset_records_who_and_the_state_before(redis_db: redis.Redis) -> None:
    with client() as c:
        loop_run(c)
        assert redis_db.exists(breaker_key("r1"))
        assert c.post("/admin/runs/r1/reset", headers=bearer("new")).status_code == 200
        assert c.post("/admin/runs/r1/reset", headers=bearer("old")).status_code == 200
    first, second = admin_actions(redis_db)
    assert first == {
        "type": "admin_action",
        "action": "run_reset",
        "run": "r1",
        "breaker_was": "loop",
        "steps_was": "3",
        "via": "http",
        "operator": "admin",
        "token": "current",
        "client": "testclient",
    }
    # Nothing was open the second time, and it used the token being rotated out.
    assert (second["breaker_was"], second["steps_was"], second["token"]) == ("", "0", "previous")
    # Not in the event stream: the worker never sees them.
    assert not [f for _, f in redis_db.xrange(STREAM_KEY) if f["type"] == "admin_action"]


def test_an_agent_reset_is_recorded(redis_db: redis.Redis) -> None:
    redis_db.hset(agent_breaker_key("bot"), mapping={"reason": "agent", "runs": 3})
    redis_db.zadd(agent_trips_key("bot"), {"a": 1, "b": 2, "c": 3})
    with client() as c:
        assert c.post("/admin/agents/bot/reset", headers=bearer("new")).status_code == 200
        assert c.post("/admin/agents/bot/reset", headers=bearer("new")).status_code == 200
    first, second = admin_actions(redis_db)
    assert {k: first[k] for k in ("action", "agent", "breaker_was", "runs_was", "token")} == {
        "action": "agent_reset",
        "agent": "bot",
        "breaker_was": "open",
        "runs_was": "3",
        "token": "current",
    }
    assert (second["breaker_was"], second["runs_was"]) == ("closed", "0")


@pytest.mark.parametrize("auth", [None, "wrong"])
def test_a_refused_request_records_nothing(redis_db: redis.Redis, auth: str | None) -> None:
    with client() as c:
        headers = bearer(auth) if auth else {}
        assert c.post("/admin/runs/r1/reset", headers=headers).status_code == 401
        assert c.post("/admin/agents/bot/reset", headers=headers).status_code == 401
        assert c.get("/admin/audit", headers=headers).status_code == 401
        assert c.get("/runs/r1", headers=bearer("new")).status_code == 404  # reads aren't
        assert c.get("/admin/audit", headers=bearer("new")).status_code == 200
    assert admin_actions(redis_db) == []


async def test_the_event_is_written_by_the_reset_itself(redis_db: redis.Redis) -> None:
    """Called without audit fields (from code), the reset still records itself."""
    r = aredis.from_url(TEST_REDIS_URL)
    try:
        await BreakerClient(r, make_settings()).reset("r9")
    finally:
        await r.aclose()
    assert admin_actions(redis_db) == [
        {
            "type": "admin_action",
            "action": "run_reset",
            "run": "r9",
            "breaker_was": "",
            "steps_was": "0",
        }
    ]


async def test_a_replay_is_recorded(redis_db: redis.Redis) -> None:
    ok = redis_db.xadd(DEAD_LETTER_KEY, {**THRESHOLD, "event_id": "1-0", "attempts": "10"})
    bad = redis_db.xadd(DEAD_LETTER_KEY, {**THRESHOLD, "event_id": "2-0", "attempts": "10"})
    r = aredis.from_url(TEST_REDIS_URL, decode_responses=True)
    settings = make_settings(alerts={"webhook_url": HOOK})
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(Hook([200, 500]))) as http:
            audit = {"via": "cli", "operator": "alice", "client": "ops-box"}
            await replay_dead(r, settings, http, audit=audit)
            # Nothing left to try (an unknown id): no event.
            await replay_dead(r, settings, http, ids=["9-9"], audit=audit)
    finally:
        await r.aclose()
    assert admin_actions(redis_db) == [
        {
            "type": "admin_action",
            "action": "alerts_replayed",
            "replayed": ok,
            "failed": bad,
            "remaining": "1",
            "via": "cli",
            "operator": "alice",
            "client": "ops-box",
        }
    ]


def test_admin_actions_are_not_posted() -> None:
    assert "admin_action" not in ALERT_TYPES


# --- its own stream ---------------------------------------------------------------------


def test_traffic_never_trims_the_audit_trail(redis_db: redis.Redis) -> None:
    with client(events={"stream_maxlen": 1}) as c:
        assert c.post("/admin/runs/r0/reset", headers=bearer("new")).status_code == 200
        for i in range(30):  # far more events than am:events keeps
            loop_run(c, f"run{i}")
    assert redis_db.xlen(STREAM_KEY) < 200  # trimmed (approximately)
    assert [f["run"] for f in admin_actions(redis_db)] == ["r0"]


@pytest.mark.parametrize(("audit_maxlen", "kept"), [(0, 300), (10, None)])
def test_audit_maxlen(redis_db: redis.Redis, audit_maxlen: int, kept: int | None) -> None:
    with client(events={"audit_maxlen": audit_maxlen}) as c:
        for i in range(150):  # both scripts honour it
            c.post("/admin/agents/bot/reset", headers=bearer("new"))
            c.post(f"/admin/runs/r{i}/reset", headers=bearer("new"))
    if kept is not None:
        assert redis_db.xlen(AUDIT_KEY) == kept  # 0: never trimmed
    else:
        assert 10 <= redis_db.xlen(AUDIT_KEY) < 300  # MAXLEN ~ trims whole nodes


# --- GET /admin/audit -------------------------------------------------------------------


def test_reading_the_trail_newest_first_with_paging(redis_db: redis.Redis) -> None:
    with client() as c:
        for i in range(5):
            c.post(f"/admin/runs/r{i}/reset", headers=bearer("new"))
        page = c.get("/admin/audit?count=2", headers=bearer("new")).json()
        assert page["total"] == 5
        assert [e["run"] for e in page["entries"]] == ["r4", "r3"]
        assert page["entries"][0]["operator"] == "admin" and "id" in page["entries"][0]
        older = c.get(
            f"/admin/audit?count=10&before={page['entries'][-1]['id']}", headers=bearer("new")
        ).json()
        assert [e["run"] for e in older["entries"]] == ["r2", "r1", "r0"]
        assert len(admin_actions(redis_db)) == 5  # reading wrote nothing


def seed(r: redis.Redis, entries: list[tuple[str, str]]) -> None:
    """(operator, action) entries, oldest first, with ids 1-0, 2-0, ...; an action ending
    in "!" is written as refused (admin_denied)."""
    for n, (operator, action) in enumerate(entries, 1):
        kind = "admin_denied" if action.endswith("!") else "admin_action"
        r.xadd(
            AUDIT_KEY,
            {"type": kind, "action": action.rstrip("!"), "operator": operator, "run": f"r{n}"},
            id=f"{n}-0",
        )


def audit(c: TestClient, **query: object) -> dict:
    resp = c.get("/admin/audit", params=query, headers=bearer("new"))
    assert resp.status_code == 200, resp.text
    return resp.json()


def runs_of(page: dict) -> list[str]:
    return [e["run"] for e in page["entries"]]


def test_filtering_by_operator_and_action(redis_db: redis.Redis) -> None:
    seed(
        redis_db,
        [
            ("alice", "run_reset"),
            ("bob", "agent_reset"),
            ("alice", "agent_reset!"),
            ("bob", "run_reset"),
            ("alice", "agent_reset"),
            ("deploy-bot", "alerts_replayed"),
        ],
    )
    with client() as c:
        alice = audit(c, operator="alice")
        resets = audit(c, action="agent_reset")
        both = audit(c, operator="alice", action="agent_reset", count=1)
        rest = audit(c, operator="alice", action="agent_reset", before=both["next"])
        nobody = audit(c, operator="carol")
        everything = audit(c, count=4)
    assert runs_of(alice) == ["r5", "r3", "r1"] and alice["next"] is None
    assert runs_of(resets) == ["r5", "r3", "r2"]  # the refused attempt included
    assert alice["total"] == resets["total"] == 6  # the whole trail, not the matches
    assert runs_of(both) == ["r5"] and both["next"] == "5-0"
    assert runs_of(rest) == ["r3"] and rest["next"] is None
    assert nobody == {"entries": [], "total": 6, "next": None}
    assert runs_of(everything) == ["r6", "r5", "r4", "r3"] and everything["next"] == "3-0"


def test_a_filtered_read_stops_after_the_scan_limit(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("app.events.AUDIT_SCAN_BATCH", 2)
    monkeypatch.setattr("app.events.AUDIT_SCAN_MAX", 5)
    seed(
        redis_db, [("alice", "run_reset")] + [("bob", "run_reset")] * 10 + [("alice", "run_reset")]
    )
    with client() as c:
        first = audit(c, operator="alice")
        pages = [first]
        while pages[-1]["next"] is not None:
            pages.append(audit(c, operator="alice", before=pages[-1]["next"]))
    # 12 entries, 5 looked at per request: r12 found, then nothing in r7..r3, then r1.
    assert [(runs_of(p), p["next"]) for p in pages] == [
        (["r12"], "8-0"),
        ([], "3-0"),
        (["r1"], None),
    ]


def test_the_last_page_has_no_next(redis_db: redis.Redis) -> None:
    seed(redis_db, [("alice", "run_reset"), ("bob", "run_reset"), ("alice", "run_reset")])
    with client() as c:
        exact = audit(c, operator="alice", count=2)  # the 2nd match is the oldest entry
        whole = audit(c, count=5)
    assert runs_of(exact) == ["r3", "r1"] and exact["next"] is None
    assert runs_of(whole) == ["r3", "r2", "r1"] and whole["next"] is None


@pytest.mark.parametrize(
    "query",
    [
        "count=0",
        "count=1001",
        "before=abc",
        "before=1-2-3",
        "operator=a%20b",
        "operator=",
        "action=delete",
        "action=admin_action",
    ],
)
def test_reading_the_trail_rejects_bad_queries(query: str) -> None:
    with client() as c:
        assert c.get(f"/admin/audit?{query}", headers=bearer("new")).status_code == 400


def test_no_audit_endpoint_without_admin_tokens() -> None:
    app = create_app(make_settings(), upstream_transport=httpx.ASGITransport(app=mock_app))
    with TestClient(app) as c:
        assert c.get("/admin/audit").status_code == 404
