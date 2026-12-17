"""GET /admin/alerts/dead: the dead-lettered alerts, newest first, for the console.
Replaying them stays a worker command (tests/test_dead_letter_replay.py)."""

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.events import DEAD_LETTER_KEY
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings
from tests.test_worker import BREAKER, THRESHOLD
from worker.alerts import dead_letter_text

pytestmark = pytest.mark.usefixtures("redis_db")

READER = {"rita": {"token": "tok-rita", "scope": "read"}}


def client(**settings: object) -> TestClient:
    settings = {"admin_token": "tok", "admin_tokens": READER, **settings}
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str = "tok") -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def dead(r: redis.Redis, fields: dict[str, str], event_id: str, attempts: int = 10) -> str:
    return r.xadd(DEAD_LETTER_KEY, {**fields, "event_id": event_id, "attempts": attempts})


def page(c: TestClient, **query: object) -> dict:
    resp = c.get("/admin/alerts/dead", params=query, headers=bearer())
    assert resp.status_code == 200, resp.text
    return resp.json()


def test_lists_dead_letters_newest_first_with_their_text(redis_db: redis.Redis) -> None:
    first = dead(redis_db, THRESHOLD, "5-0", attempts=10)
    second = dead(redis_db, BREAKER, "6-0", attempts=3)
    with client() as c:
        body = page(c)
    assert body["total"] == 2 and body["next"] is None
    newest, oldest = body["entries"]
    assert (newest["id"], oldest["id"]) == (second, first)
    assert (newest["type"], newest["attempts"], newest["event_id"]) == ("breaker_open", "3", "6-0")
    assert oldest["level"] == THRESHOLD["level"]  # every stored field is there
    # The text a replay would post, without "(replayed)", ending with the original event.
    fields = redis_db.xrange(DEAD_LETTER_KEY)[0][1]
    assert oldest["text"] == dead_letter_text(fields)
    assert oldest["text"].endswith("(event 5-0)") and "crossed 50%" in oldest["text"]


def test_pages_back_through_them(redis_db: redis.Redis) -> None:
    ids = [dead(redis_db, THRESHOLD, f"{n}-0") for n in range(1, 6)]
    with client() as c:
        seen, before, pages = [], None, 0
        while pages < 10:  # a next that never ends fails below rather than hangs
            body = page(c, count=2, **({"before": before} if before else {}))
            seen += [e["id"] for e in body["entries"]]
            pages += 1
            before = body["next"]
            if before is None:
                break
    assert seen == ids[::-1] and pages == 3
    assert body["total"] == 5


def test_an_exact_last_page_has_no_next(redis_db: redis.Redis) -> None:
    for n in range(4):
        dead(redis_db, BREAKER, f"{n}-1")
    with client() as c:
        first = page(c, count=2)
        assert first["next"] == first["entries"][-1]["id"]
        second = page(c, count=2, before=first["next"])
    assert len(second["entries"]) == 2 and second["next"] is None


def test_empty(redis_db: redis.Redis) -> None:
    with client() as c:
        assert page(c) == {"entries": [], "total": 0, "next": None}


def test_reading_them_changes_nothing(redis_db: redis.Redis) -> None:
    dead(redis_db, THRESHOLD, "5-0")
    with client() as c:
        page(c)
    assert redis_db.xlen(DEAD_LETTER_KEY) == 1
    assert not redis_db.exists("am:audit")  # a read is not an admin action


def test_a_read_only_operator_can_list_them(redis_db: redis.Redis) -> None:
    dead(redis_db, THRESHOLD, "5-0")
    with client() as c:
        resp = c.get("/admin/alerts/dead", headers=bearer("tok-rita"))
    assert resp.status_code == 200 and resp.json()["total"] == 1


@pytest.mark.parametrize("auth", [None, "wrong"])
def test_needs_a_token(auth: str | None) -> None:
    headers = bearer(auth) if auth else {}
    with client() as c:
        assert c.get("/admin/alerts/dead", headers=headers).status_code == 401


@pytest.mark.parametrize(
    "query", ["count=0", "count=1001", "count=x", "before=5", "before=x-0", "before=1-0-0"]
)
def test_rejects_bad_queries(query: str) -> None:
    with client() as c:
        assert c.get(f"/admin/alerts/dead?{query}", headers=bearer()).status_code in (400, 422)


def test_no_endpoint_without_admin_tokens() -> None:
    app = create_app(make_settings(), upstream_transport=httpx.ASGITransport(app=mock_app))
    with TestClient(app) as c:
        assert c.get("/admin/alerts/dead").status_code == 404


def test_the_store_down_is_a_503() -> None:
    app = create_app(
        make_settings(admin_token="tok", redis_url="redis://127.0.0.1:1/0"),
        upstream_transport=httpx.ASGITransport(app=mock_app),
    )
    with TestClient(app) as c:
        assert c.get("/admin/alerts/dead", headers=bearer()).status_code == 503
