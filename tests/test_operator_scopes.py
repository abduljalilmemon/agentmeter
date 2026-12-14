"""Read-only operators (admin_tokens with ``scope: read``): they can read run reports,
agent breakers, the audit trail and /metrics, but a reset is refused with 403 and the
attempt is written to the audit trail."""

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.breaker import agent_breaker_key, breaker_key
from app.config import Settings
from app.events import ADMIN_DENIED, AUDIT_KEY
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

OPERATORS = {
    "alice": "tok-alice",
    "rita": {"token": "tok-rita-2", "previous": "tok-rita-1", "scope": "read"},
}


def client(**settings: object) -> TestClient:
    settings.setdefault("admin_tokens", OPERATORS)
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def audit(r: redis.Redis) -> list[dict[str, str]]:
    return [f for _, f in r.xrange(AUDIT_KEY)]


def open_breakers(r: redis.Redis) -> None:
    r.hset(breaker_key("r1"), mapping={"reason": "loop", "source": "request"})
    r.hset(agent_breaker_key("bot"), mapping={"reason": "agent", "runs": "3"})


@pytest.mark.parametrize("token", ["tok-rita-2", "tok-rita-1"])
def test_a_read_only_operator_cannot_reset(redis_db: redis.Redis, token: str) -> None:
    open_breakers(redis_db)
    with client() as c:
        run = c.post("/admin/runs/r1/reset", headers=bearer(token))
        agent = c.post("/admin/agents/bot/reset", headers=bearer(token))
    assert run.status_code == agent.status_code == 403
    assert "'rita' is read-only" in run.json()["detail"]
    assert redis_db.exists(breaker_key("r1"), agent_breaker_key("bot")) == 2  # untouched
    kind = "current" if token.endswith("2") else "previous"
    who = {"via": "http", "operator": "rita", "token": kind, "client": "testclient"}
    assert audit(redis_db) == [
        {"type": ADMIN_DENIED, "action": "run_reset", "run": "r1", **who},
        {"type": ADMIN_DENIED, "action": "agent_reset", "agent": "bot", **who},
    ]


def test_a_read_only_operator_can_read(redis_db: redis.Redis) -> None:
    open_breakers(redis_db)
    with client(metrics_token="m") as c:
        assert c.post("/admin/runs/r1/reset", headers=bearer("tok-alice")).status_code == 200
        ro = bearer("tok-rita-2")
        assert c.get("/runs/r1", headers=ro).status_code == 200
        breaker = c.get("/agents/bot/breaker", headers=ro)
        trail = c.get("/admin/audit", headers=ro)
        assert c.get("/metrics", headers=ro).status_code == 200
    assert breaker.json()["state"] == "open"
    assert [e["operator"] for e in trail.json()["entries"]] == ["alice"]
    assert len(audit(redis_db)) == 1  # reads are not audited


def test_the_admin_scope_is_the_default(redis_db: redis.Redis) -> None:
    open_breakers(redis_db)
    with client(admin_token="legacy") as c:
        assert c.post("/admin/runs/r1/reset", headers=bearer("tok-alice")).status_code == 200
        assert c.post("/admin/agents/bot/reset", headers=bearer("legacy")).status_code == 200
    assert redis_db.exists(breaker_key("r1"), agent_breaker_key("bot")) == 0
    s = Settings(admin_token="legacy", admin_tokens=OPERATORS)
    scopes = {(c.operator, c.kind): c.scope for c in s.admin_credentials()}
    assert scopes == {
        ("admin", "current"): "admin",
        ("alice", "current"): "admin",
        ("rita", "current"): "read",
        ("rita", "previous"): "read",
    }


def test_checks_before_the_scope(redis_db: redis.Redis) -> None:
    with client() as c:
        assert c.post("/admin/runs/r1/reset", headers=bearer("nope")).status_code == 401
        bad_id = c.post("/admin/runs/bad%20id/reset", headers=bearer("tok-rita-2"))
    assert bad_id.status_code == 400
    assert audit(redis_db) == []


def test_a_refusal_is_answered_when_the_audit_cannot_be_written(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def down(*_: object) -> None:
        raise redis.ConnectionError("down")

    monkeypatch.setattr("app.main.add_audit", down)
    with client() as c:
        r = c.post("/admin/runs/r1/reset", headers=bearer("tok-rita-2"))
    assert r.status_code == 403


def test_an_unknown_scope_is_rejected() -> None:
    with pytest.raises(ValueError, match="scope"):
        Settings(admin_tokens={"rita": {"token": "t", "scope": "write"}})


def test_scope_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__RITA__TOKEN", "env-rita")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__RITA__SCOPE", "read")
    assert [c.scope for c in Settings().admin_credentials()] == ["read"]
