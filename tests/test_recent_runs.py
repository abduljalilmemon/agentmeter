"""The recent-runs index (admit.lua) and GET /admin/runs, the admin console's Recent runs
card: every call records its run, refused calls included, newest first, per agent too."""

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.breaker import steps_key
from app.main import create_app
from app.report import RECENT_RUNS_KEY, recent_runs_key
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

OPERATORS = {"alice": "tok-alice", "rita": {"token": "tok-rita", "scope": "read"}}
ADMIN = {"Authorization": "Bearer tok-alice"}


def client(**settings: object) -> TestClient:
    settings.setdefault("admin_tokens", OPERATORS)
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def call(c: TestClient, run: str, agent: str | None = None, **headers: str) -> int:
    body = {
        "model": "gpt-4o-mini",
        "messages": [{"role": "user", "content": "step"}, {"role": "assistant", "content": "ok"}],
    }
    h = {"X-AM-Run-Id": run, **({"X-AM-Agent": agent} if agent else {}), **headers}
    return c.post("/v1/chat/completions", json=body, headers=h).status_code


def runs(c: TestClient, **params: object) -> list[dict]:
    resp = c.get("/admin/runs", params=params, headers=ADMIN)
    assert resp.status_code == 200, resp.text
    return resp.json()["runs"]


def test_runs_newest_first_and_per_agent() -> None:
    with client() as c:
        assert call(c, "r1", "bot") == 200
        assert call(c, "r2", "other") == 200
        assert call(c, "r3") == 200
        assert call(c, "r1", "bot", **{"X-AM-Team": "t"}) == 200  # r1 again: newest
        everything = runs(c)
        bot = runs(c, agent="bot")
        assert runs(c, agent="nobody") == []
        assert [r["run_id"] for r in runs(c, count=2)] == ["r1", "r3"]
    assert [r["run_id"] for r in everything] == ["r1", "r3", "r2"]
    r1 = everything[0]
    assert r1["agent"] == "bot" and r1["team"] == "t"
    assert (r1["calls"], r1["steps"], r1["spent_micro"]) == (2, 2, 28)
    assert r1["limit_micro"] == 500_000 and r1["reserved_micro"] == 0
    assert r1["breaker"] == {"state": "closed", "reason": None, "agent_open": False}
    assert everything[0]["last_call_ms"] >= everything[1]["last_call_ms"]
    assert [r["run_id"] for r in bot] == ["r1"]


def test_refused_runs_are_listed() -> None:
    with client() as c:
        statuses = [call(c, "looper", "bot") for _ in range(4)]
        assert call(c, "broke", "bot", **{"X-AM-Run-Budget": "0.000001"}) == 429
        listed = {r["run_id"]: r for r in runs(c, agent="bot")}
    assert statuses[-1] == 429
    assert listed["looper"]["breaker"] == {"state": "open", "reason": "loop", "agent_open": False}
    broke = listed["broke"]  # refused by the budget: no money moved, but it's listed
    assert (broke["spent_micro"], broke["calls"], broke["steps"]) == (0, 0, 1)


def test_expired_runs_are_left_out(redis_db: redis.Redis) -> None:
    redis_db.zadd(RECENT_RUNS_KEY, {"gone": 9_999_999_999_999})  # indexed, no data left
    with client() as c:
        assert call(c, "here") == 200
        assert [r["run_id"] for r in runs(c)] == ["here"]


def test_the_index_is_capped(redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.call_scripts.RECENT_RUNS_MAX", 2)
    with client(run_ttl_seconds=3600) as c:
        for run in ("a", "b", "c"):
            assert call(c, run, "bot") == 200
    assert redis_db.zrange(RECENT_RUNS_KEY, 0, -1) == ["b", "c"]
    assert redis_db.zrange(recent_runs_key("bot"), 0, -1) == ["b", "c"]
    for key in (RECENT_RUNS_KEY, recent_runs_key("bot")):
        assert 0 < redis_db.pttl(key) <= 3_600_000


def test_runs_past_the_run_ttl_leave_the_index(redis_db: redis.Redis) -> None:
    now_ms = int(redis_db.time()[0]) * 1000
    redis_db.zadd(RECENT_RUNS_KEY, {"ancient": now_ms - 3_601_000, "recent": now_ms - 3_000_000})
    with client(run_ttl_seconds=3600) as c:
        assert call(c, "new") == 200
    assert redis_db.zrange(RECENT_RUNS_KEY, 0, -1) == ["recent", "new"]


def test_a_half_open_run(redis_db: redis.Redis) -> None:
    with client() as c:
        assert call(c, "probing") == 200
        redis_db.hset("am:brk:probing", mapping={"reason": "loop", "probe_ms": 1})
        (run,) = runs(c)
    assert run["breaker"] == {"state": "half_open", "reason": "loop", "agent_open": False}


def test_an_open_agent_breaker_shows_on_its_runs() -> None:
    with client(loop={"agent_breaker": {"runs": 1}}) as c:
        assert call(c, "fine", "bot") == 200
        assert call(c, "elsewhere", "other") == 200
        assert call(c, "anon") == 200
        # looper's breaker opens, and with it bot's
        assert any(call(c, "looper", "bot") == 429 for _ in range(10))
        stopped = {r["run_id"]: r["breaker"] for r in runs(c)}
        only_bot = {r["run_id"]: r["breaker"] for r in runs(c, agent="bot")}
        assert c.post("/admin/agents/bot/reset", headers=ADMIN).status_code == 200
        reset = {r["run_id"]: r["breaker"] for r in runs(c)}
    assert stopped["looper"] == {"state": "open", "reason": "loop", "agent_open": True}
    assert stopped["fine"] == {"state": "closed", "reason": None, "agent_open": True}
    assert not stopped["elsewhere"]["agent_open"] and not stopped["anon"]["agent_open"]
    assert only_bot == {"looper": stopped["looper"], "fine": stopped["fine"]}
    assert not any(b["agent_open"] for b in reset.values())
    assert reset["looper"]["state"] == "open"  # an agent reset leaves the run's own


def index(r: redis.Redis, runs: dict[str, int], agent: str | None = None) -> None:
    """Runs straight into the index (run id -> last call ms), each with a step count so
    it isn't skipped as expired."""
    r.zadd(recent_runs_key(agent), runs)
    for run in runs:
        r.set(steps_key(run), 1)


def pages(c: TestClient, **params: object) -> list[tuple[list[str], str | None]]:
    """Every page, following next: (run ids, next) each."""
    out: list[tuple[list[str], str | None]] = []
    before = None
    while True:
        query = {**params, **({"before": before} if before else {})}
        resp = c.get("/admin/runs", params=query, headers=ADMIN)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        out.append(([r["run_id"] for r in body["runs"]], body["next"]))
        if body["next"] is None:
            return out
        before = body["next"]


def test_paging_through_the_runs(redis_db: redis.Redis) -> None:
    index(redis_db, {f"r{i}": 1_000 + i for i in range(5)})
    with client() as c:
        by_two = pages(c, count=2)
        exact = pages(c, count=5)
        more = pages(c, count=4)
    assert by_two == [(["r4", "r3"], "1003:r3"), (["r2", "r1"], "1001:r1"), (["r0"], None)]
    assert exact == [(["r4", "r3", "r2", "r1", "r0"], None)]  # no empty last page
    assert more == [(["r4", "r3", "r2", "r1"], "1001:r1"), (["r0"], None)]


def test_runs_in_the_same_millisecond_are_each_listed_once(redis_db: redis.Redis) -> None:
    index(redis_db, {"a": 7, "b": 7, "c": 7, "d": 7, "early": 5, "late": 9})
    with client() as c:
        one_by_one = pages(c, count=1)
        by_two = pages(c, count=2)
    assert [run for ids, _ in one_by_one for run in ids] == ["late", "d", "c", "b", "a", "early"]
    assert by_two == [(["late", "d"], "7:d"), (["c", "b"], "7:b"), (["a", "early"], None)]


def test_paging_one_agents_runs(redis_db: redis.Redis) -> None:
    index(redis_db, {"x1": 1, "x2": 2, "x3": 3}, agent="bot")
    index(redis_db, {"y1": 4})
    with client() as c:
        bot = pages(c, count=2, agent="bot")
    assert bot == [(["x3", "x2"], "2:x2"), (["x1"], None)]


@pytest.mark.parametrize("before", ["abc", "12", ":r1", "12:", "12:bad run", "1" * 17 + ":r"])
def test_a_bad_cursor_is_rejected(before: str) -> None:
    with client() as c:
        resp = c.get("/admin/runs", params={"before": before}, headers=ADMIN)
    assert resp.status_code == 400


def test_access_and_validation() -> None:
    with client() as c:
        assert c.get("/admin/runs").status_code == 401
        rita = c.get("/admin/runs", headers={"Authorization": "Bearer tok-rita"})
        assert rita.status_code == 200  # read-only may list
        assert c.get("/admin/runs", params={"count": 0}, headers=ADMIN).status_code == 400
        assert c.get("/admin/runs", params={"count": 201}, headers=ADMIN).status_code == 400
        bad = c.get("/admin/runs", params={"agent": "bad agent"}, headers=ADMIN)
        assert bad.status_code == 400
    with client(admin_tokens={}) as c:
        assert c.get("/admin/runs").status_code == 404


def test_runs_when_redis_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    async def down(*_: object, **__: object) -> None:
        raise redis.ConnectionError("down")

    monkeypatch.setattr("app.main.recent_runs", down)
    with client() as c:
        assert c.get("/admin/runs", headers=ADMIN).status_code == 503
