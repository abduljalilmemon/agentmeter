"""Admin token expiry (admin_tokens ``expires`` / ``previous_expires``): an expired token
is refused with 401 and counted, each expiry is exported as a gauge, and the startup log
warns about tokens that have expired or expire within a week."""

import logging
from datetime import UTC, date, datetime, timedelta, timezone

import httpx
import pytest
import redis
from fastapi.testclient import TestClient
from pydantic import SecretStr

from app.config import Credential, Settings
from app.events import AUDIT_KEY
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

NOW = datetime.now(UTC)
PAST = (NOW - timedelta(hours=1)).isoformat()
SOON = (NOW + timedelta(days=2)).isoformat()
LATER = (NOW + timedelta(days=90)).isoformat()


def client(**settings: object) -> TestClient:
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def sample(c: TestClient, name: str, labels: dict[str, str]) -> float | None:
    return c.app.state.metrics.registry.get_sample_value(name, labels)


def test_an_expired_token_is_refused(redis_db: redis.Redis) -> None:
    operators = {
        "alice": {"token": "a-new", "expires": PAST, "previous": "a-old"},
        "bob": {"token": "b", "expires": LATER},
    }
    with client(admin_tokens=operators) as c:
        refused = c.post("/admin/runs/r1/reset", headers=bearer("a-new"))
        assert c.post("/admin/runs/r1/reset", headers=bearer("a-old")).status_code == 200
        assert c.post("/admin/runs/r1/reset", headers=bearer("b")).status_code == 200
        wrong = c.post("/admin/runs/r1/reset", headers=bearer("nope"))
        expired = sample(c, "am_auth_expired_token_total", {"scope": "admin"})
    assert refused.status_code == wrong.status_code == 401
    assert refused.json()["detail"] == "Token expired"
    assert wrong.json()["detail"] == "Invalid or missing admin token"
    assert refused.headers["www-authenticate"] == "Bearer"
    assert expired == 1
    assert [(f["operator"], f["token"]) for _, f in redis_db.xrange(AUDIT_KEY)] == [
        ("alice", "previous"),
        ("bob", "current"),
    ]


def test_the_previous_token_expires_on_its_own() -> None:
    entry = {"token": "new", "previous": "old", "previous_expires": PAST}
    with client(admin_tokens={"alice": entry}) as c:
        assert c.get("/runs/nope", headers=bearer("old")).status_code == 401
        assert c.get("/runs/nope", headers=bearer("new")).status_code == 404  # unknown run


def test_an_expired_read_only_token_is_not_audited(redis_db: redis.Redis) -> None:
    entry = {"token": "r", "scope": "read", "expires": PAST}
    with client(admin_tokens={"rita": entry}) as c:
        assert c.post("/admin/runs/r1/reset", headers=bearer("r")).status_code == 401
    assert redis_db.xlen(AUDIT_KEY) == 0


def test_an_expired_operator_token_cannot_read_metrics() -> None:
    with client(metrics_token="m", admin_tokens={"alice": {"token": "a", "expires": PAST}}) as c:
        r = c.get("/metrics", headers=bearer("a"))
        assert c.get("/metrics", headers=bearer("m")).status_code == 200
        expired = sample(c, "am_auth_expired_token_total", {"scope": "metrics"})
    assert r.status_code == 401
    assert r.json()["detail"] == "Token expired"
    assert expired == 1


def test_each_expiry_is_exported() -> None:
    entry = {"token": "a", "expires": LATER, "previous": "o", "previous_expires": SOON}
    with client(admin_token="legacy", admin_tokens={"alice": entry, "bob": "b"}) as c:
        gauge = "am_auth_token_expiry_timestamp_seconds"
        current = sample(c, gauge, {"operator": "alice", "token": "current"})
        previous = sample(c, gauge, {"operator": "alice", "token": "previous"})
        bob = sample(c, gauge, {"operator": "bob", "token": "current"})
    assert current == datetime.fromisoformat(LATER).timestamp()
    assert previous == datetime.fromisoformat(SOON).timestamp()
    assert bob is None  # no expiry, no series


def test_startup_warns_about_expiring_tokens(caplog: pytest.LogCaptureFixture) -> None:
    operators = {
        "alice": {"token": "a", "expires": PAST},
        "bob": {"token": "b", "expires": SOON},
        "carol": {"token": "c", "expires": LATER},
    }
    with caplog.at_level(logging.WARNING, logger="agentmeter"), client(admin_tokens=operators):
        pass
    lines = [r.getMessage() for r in caplog.records if "admin token operator" in r.getMessage()]
    assert len(lines) == 2
    assert "operator=alice token=current expired" in lines[0]
    assert "operator=bob token=current expires" in lines[1]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2027-01-31", datetime(2027, 1, 31, tzinfo=UTC)),
        (date(2027, 1, 31), datetime(2027, 1, 31, tzinfo=UTC)),  # as YAML gives a date
        ("2027-01-31T12:00:00", datetime(2027, 1, 31, 12, tzinfo=UTC)),
        (
            "2027-01-31T12:00:00+02:00",
            datetime(2027, 1, 31, 12, tzinfo=timezone(timedelta(hours=2))),
        ),
        ("", None),
    ],
)
def test_expiry_values(value: object, expected: datetime | None) -> None:
    s = Settings(admin_tokens={"alice": {"token": "a", "expires": value}})
    assert s.admin_tokens["alice"].expires == expected


def test_expiry_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__ALICE__TOKEN", "env-a")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKENS__ALICE__EXPIRES", "2027-01-31")
    [cred] = Settings().admin_credentials()
    assert cred.expires == datetime(2027, 1, 31, tzinfo=UTC)


def test_a_token_expires_at_its_time() -> None:
    at = datetime(2027, 1, 31, tzinfo=UTC)
    cred = Credential("alice", "current", SecretStr("a"), expires=at)
    assert not cred.expired(at - timedelta(microseconds=1))
    assert cred.expired(at)
    assert not Credential("alice", "current", SecretStr("a")).expired(at)


@pytest.mark.parametrize(
    ("entry", "error"),
    [
        ({"token": "a", "previous_expires": "2027-01-31"}, "without previous"),
        ({"token": "a", "expires": "next week"}, "expires"),
    ],
)
def test_bad_expiry_is_rejected(entry: dict, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        Settings(admin_tokens={"alice": entry})


def test_the_single_admin_token_expires(redis_db: redis.Redis) -> None:
    settings = {
        "admin_token": "new",
        "admin_token_expires": PAST,
        "admin_token_previous": "old",
        "admin_token_previous_expires": LATER,
    }
    with client(**settings) as c:
        refused = c.post("/admin/runs/r1/reset", headers=bearer("new"))
        assert c.post("/admin/runs/r1/reset", headers=bearer("old")).status_code == 200
        whoami = c.get("/admin/whoami", headers=bearer("old")).json()
    assert refused.status_code == 401 and refused.json()["detail"] == "Token expired"
    assert [(f["operator"], f["token"]) for _, f in redis_db.xrange(AUDIT_KEY)] == [
        ("admin", "previous")
    ]
    assert datetime.fromisoformat(whoami["expires"]) == datetime.fromisoformat(LATER)


def test_the_metrics_token_expires() -> None:
    settings = {
        "metrics_token": "m-new",
        "metrics_token_previous": "m-old",
        "metrics_token_previous_expires": PAST,
        "metrics_token_expires": LATER,
    }
    with client(**settings) as c:
        old = c.get("/metrics", headers=bearer("m-old"))
        assert c.get("/metrics", headers=bearer("m-new")).status_code == 200
        expired = sample(c, "am_auth_expired_token_total", {"scope": "metrics"})
    assert old.status_code == 401 and old.json()["detail"] == "Token expired"
    assert expired == 1


def test_single_token_expiries_are_exported_and_warned(caplog: pytest.LogCaptureFixture) -> None:
    settings = {
        "admin_token": "a",
        "admin_token_expires": SOON,
        "metrics_token": "m",
        "metrics_token_expires": LATER,
        "metrics_token_previous": "o",
        "metrics_token_previous_expires": PAST,
    }
    gauge = "am_auth_token_expiry_timestamp_seconds"
    with caplog.at_level(logging.WARNING, logger="agentmeter"), client(**settings) as c:
        admin = sample(c, gauge, {"operator": "admin", "token": "current"})
        metrics = sample(c, gauge, {"operator": "metrics", "token": "current"})
        previous = sample(c, gauge, {"operator": "metrics", "token": "previous"})
    assert admin == datetime.fromisoformat(SOON).timestamp()
    assert metrics == datetime.fromisoformat(LATER).timestamp()
    assert previous == datetime.fromisoformat(PAST).timestamp()
    lines = [r.getMessage() for r in caplog.records if " token operator=" in r.getMessage()]
    assert len(lines) == 2
    assert "admin token operator=admin token=current expires" in lines[0]
    assert "metrics token operator=metrics token=previous expired" in lines[1]


def test_single_token_expiry_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKEN", "env-a")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKEN_EXPIRES", "2027-01-31")
    monkeypatch.setenv("AGENTMETER_METRICS_TOKEN", "env-m")
    monkeypatch.setenv("AGENTMETER_METRICS_TOKEN_EXPIRES", "2027-01-31T12:00:00")
    s = Settings()
    [admin], [metrics] = s.admin_credentials(), s.metrics_credentials()
    assert admin.expires == datetime(2027, 1, 31, tzinfo=UTC)
    assert metrics.expires == datetime(2027, 1, 31, 12, tzinfo=UTC)
    assert (metrics.operator, metrics.scope) == ("metrics", "metrics")


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        (
            {"admin_token_expires": "2027-01-31"},
            r"admin_token_expires is set without admin_token \[",
        ),
        (
            {"admin_token": "a", "admin_token_previous_expires": "2027-01-31"},
            "admin_token_previous_expires is set without admin_token_previous",
        ),
        ({"metrics_token_expires": "2027-01-31"}, "metrics_token_expires is set without"),
        (
            {"metrics_token": "m", "metrics_token_previous_expires": "2027-01-31"},
            "metrics_token_previous_expires is set without metrics_token_previous",
        ),
        ({"admin_token": "a", "admin_token_expires": "soon"}, "admin_token_expires"),
        (
            {"metrics_token": "m", "admin_tokens": {"metrics": "x"}},
            "'metrics' is the name of metrics_token",
        ),
    ],
)
def test_bad_single_token_expiry_is_rejected(settings: dict, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        Settings(**settings)


def test_an_empty_single_token_expiry_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    # ${VAR} of an unset variable gives "": no expiry, not a config error.
    monkeypatch.setenv("AGENTMETER_METRICS_TOKEN_EXPIRES", "")
    s = Settings(admin_token="a", admin_token_expires=" ", metrics_token="m")
    assert s.admin_token_expires is None and s.metrics_token_expires is None
