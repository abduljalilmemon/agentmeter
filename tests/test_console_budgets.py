"""GET /admin/budgets: every configured agent's spend today and team's spend this month,
for the admin console's Budgets card."""

from datetime import UTC, datetime

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.budget import agent_key, team_key
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

BUDGETS = {
    "agents": {"support-bot": {"daily_usd": 5}, "triage": {"daily_usd": "0.5"}},
    "teams": {"platform": {"monthly_usd": 100}},
}
OPERATORS = {"alice": "tok-alice", "rita": {"token": "tok-rita", "scope": "read"}}


def client(**settings: object) -> TestClient:
    settings.setdefault("admin_tokens", OPERATORS)
    settings.setdefault("budgets", BUDGETS)
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_spend_through_the_proxy_shows_up() -> None:
    body = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
    headers = {"X-AM-Run-Id": "r1", "X-AM-Agent": "support-bot", "X-AM-Team": "platform"}
    with client() as c:
        for _ in range(2):
            assert c.post("/v1/chat/completions", json=body, headers=headers).status_code == 200
        resp = c.get("/admin/budgets", headers=bearer("tok-rita"))  # read-only may read
    assert resp.status_code == 200
    data = resp.json()
    now = datetime.now(UTC)
    assert data["day"] == f"{now:%Y-%m-%d}" and data["month"] == f"{now:%Y-%m}"
    assert data["agents"] == [
        {"agent": "support-bot", "limit_micro": 5_000_000, "spent_micro": 28, "reserved_micro": 0},
        {"agent": "triage", "limit_micro": 500_000, "spent_micro": 0, "reserved_micro": 0},
    ]
    assert data["teams"] == [
        {"team": "platform", "limit_micro": 100_000_000, "spent_micro": 28, "reserved_micro": 0}
    ]


def test_reserved_money_and_the_current_period_only(redis_db: redis.Redis) -> None:
    now = datetime.now(UTC)
    redis_db.hset(agent_key("triage", now), mapping={"limit": 1, "spent": 7, "reserved": 3})
    redis_db.hset("am:b:agent:triage:19990101", mapping={"spent": 999})  # another day
    redis_db.hset(team_key("platform", now), mapping={"spent": 40, "reserved": 5})
    with client() as c:
        data = c.get("/admin/budgets", headers=bearer("tok-alice")).json()
    triage = data["agents"][1]
    # The configured limit, not the key's (which is only rewritten on the next call).
    assert triage["limit_micro"] == 500_000
    assert (triage["spent_micro"], triage["reserved_micro"]) == (7, 3)
    assert data["teams"][0]["spent_micro"] == 40 and data["teams"][0]["reserved_micro"] == 5


def test_no_budgets_configured() -> None:
    with client(budgets={}) as c:
        data = c.get("/admin/budgets", headers=bearer("tok-alice")).json()
    assert data["agents"] == [] and data["teams"] == []


def test_access_rules() -> None:
    with client() as c:
        assert c.get("/admin/budgets").status_code == 401
        assert c.get("/admin/budgets", headers=bearer("nope")).status_code == 401
    with client(admin_tokens={}) as c:
        assert c.get("/admin/budgets").status_code == 404


def test_budgets_when_redis_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    async def down(*_: object) -> None:
        raise redis.ConnectionError("down")

    with client() as c:
        monkeypatch.setattr(c.app.state.budget, "states", down)
        assert c.get("/admin/budgets", headers=bearer("tok-alice")).status_code == 503
