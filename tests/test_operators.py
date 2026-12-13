"""Per-operator admin tokens (admin_tokens): each operator has a name, the audit trail
records it, and each can rotate their own token."""

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.config import Settings
from app.events import AUDIT_KEY
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

OPERATORS = {"alice": "tok-alice", "bob": {"token": "tok-bob-2", "previous": "tok-bob-1"}}


def client(**settings: object) -> TestClient:
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def who(r: redis.Redis) -> list[tuple[str, str]]:
    return [(f["operator"], f["token"]) for _, f in r.xrange(AUDIT_KEY)]


def test_each_operator_is_named_in_the_audit(redis_db: redis.Redis) -> None:
    with client(admin_token="legacy", admin_tokens=OPERATORS) as c:
        for token in ("tok-alice", "tok-bob-2", "tok-bob-1", "legacy"):
            assert c.post("/admin/runs/r1/reset", headers=bearer(token)).status_code == 200
        assert c.post("/admin/runs/r1/reset", headers=bearer("nope")).status_code == 401
        registry = c.app.state.metrics.registry
        previous = registry.get_sample_value("am_auth_previous_token_total", {"scope": "admin"})
    assert who(redis_db) == [
        ("alice", "current"),
        ("bob", "current"),
        ("bob", "previous"),
        ("admin", "current"),
    ]
    assert previous == 1


def test_operators_alone_enable_the_admin_endpoints(redis_db: redis.Redis) -> None:
    with client(admin_tokens={"alice": "tok-alice"}) as c:
        assert c.get("/runs/nope", headers=bearer("tok-alice")).status_code == 404  # unknown
        assert c.get("/runs/nope").status_code == 401
        assert c.get("/runs/r1/view").status_code == 200  # the page (it asks for a token)
        assert c.post("/admin/agents/bot/reset", headers=bearer("tok-alice")).status_code == 200
    assert who(redis_db) == [("alice", "current")]


def test_operator_tokens_open_metrics_too() -> None:
    with client(metrics_token="m", admin_tokens=OPERATORS) as c:
        assert c.get("/metrics", headers=bearer("tok-alice")).status_code == 200
        assert c.get("/metrics", headers=bearer("tok-bob-1")).status_code == 200
        assert c.get("/metrics", headers=bearer("x")).status_code == 401


def test_the_shorthand_and_the_long_form() -> None:
    s = Settings(admin_tokens=OPERATORS)
    assert s.admin_tokens["alice"].token.get_secret_value() == "tok-alice"
    assert s.admin_tokens["alice"].previous is None
    assert s.admin_tokens["bob"].previous.get_secret_value() == "tok-bob-1"
    assert "tok-" not in repr(s)


def test_an_operator_without_a_token_is_dropped() -> None:
    s = Settings(admin_tokens={"alice": "", "bob": {"token": " "}, "carol": "c", "dan": None})
    assert list(s.admin_tokens) == ["carol"]
    assert not Settings(admin_tokens={"alice": ""}).admin_enabled


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        ({"admin_tokens": {"alice": "same", "bob": "same"}}, "two admin tokens are the same"),
        ({"admin_tokens": {"bob": {"token": "a", "previous": "a"}}}, "the same"),
        ({"admin_token": "same", "admin_tokens": {"alice": "same"}}, "the same"),
        ({"admin_token": "t", "admin_tokens": {"admin": "u"}}, "name of admin_token"),
        ({"admin_tokens": {"al ice": "t"}}, "operator name"),
        ({"admin_tokens": {"-alice": "t"}}, "operator name"),
        ({"admin_tokens": {"alice": {"token": "t", "extra": 1}}}, "extra"),
    ],
)
def test_bad_operator_config_is_rejected(settings: dict, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        Settings(**settings)


def test_admin_can_be_an_operator_name_without_admin_token() -> None:
    s = Settings(admin_tokens={"admin": "t"})
    assert [c.operator for c in s.admin_credentials()] == ["admin"]


def test_operators_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__ALICE", "env-alice")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__BOB__TOKEN", "env-bob-2")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__BOB__PREVIOUS", "env-bob-1")
    s = Settings()
    creds = {(c.operator, c.kind, c.secret.get_secret_value()) for c in s.admin_credentials()}
    assert creds == {
        ("alice", "current", "env-alice"),
        ("bob", "current", "env-bob-2"),
        ("bob", "previous", "env-bob-1"),
    }
