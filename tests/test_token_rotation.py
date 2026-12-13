"""Token rotation: admin_token_previous and metrics_token_previous are accepted next to
the current tokens, and their use is counted."""

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")


def client(**settings: object) -> TestClient:
    app = create_app(
        make_settings(**settings), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    return TestClient(app)


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def previous_uses(c: TestClient, scope: str) -> float:
    registry = c.app.state.metrics.registry
    return registry.get_sample_value("am_auth_previous_token_total", {"scope": scope}) or 0.0


@pytest.mark.parametrize(
    ("token", "status", "counted"),
    [("new", 404, 0), ("old", 404, 1), ("wrong", 401, 0), ("", 401, 0)],
)
def test_both_admin_tokens_are_accepted_during_rotation(
    token: str, status: int, counted: int
) -> None:
    # 404: authorized, and the run doesn't exist.
    with client(admin_token="new", admin_token_previous="old") as c:
        resp = c.get("/runs/nope", headers=bearer(token) if token else {})
        assert resp.status_code == status
        assert previous_uses(c, "admin") == counted


def test_every_admin_endpoint_takes_the_previous_token() -> None:
    with client(admin_token="new", admin_token_previous="old") as c:
        assert c.post("/admin/runs/r1/reset", headers=bearer("old")).status_code == 200
        assert c.post("/admin/agents/bot/reset", headers=bearer("old")).status_code == 200
        assert c.get("/agents/bot/breaker", headers=bearer("old")).status_code == 200
        assert previous_uses(c, "admin") == 3


def test_once_removed_the_old_token_is_refused() -> None:
    with client(admin_token="new") as c:
        assert c.get("/runs/nope", headers=bearer("old")).status_code == 401
        assert c.get("/runs/nope", headers=bearer("new")).status_code == 404


@pytest.mark.parametrize(
    ("token", "status", "counted"),
    [("m2", 200, 0), ("m1", 200, 1), ("a2", 200, 0), ("a1", 200, 1), ("x", 401, 0)],
)
def test_metrics_tokens_rotate_too(token: str, status: int, counted: int) -> None:
    settings = {
        "metrics_token": "m2",
        "metrics_token_previous": "m1",
        "admin_token": "a2",
        "admin_token_previous": "a1",
    }
    with client(**settings) as c:
        assert c.get("/metrics", headers=bearer(token)).status_code == status
        assert previous_uses(c, "metrics") == counted


def test_the_previous_token_never_works_alone() -> None:
    for name in ("admin_token", "metrics_token"):
        with pytest.raises(ValueError, match=f"{name}_previous is set without {name}"):
            Settings(**{f"{name}_previous": "old"})
    # Empty means unset, as for the current tokens.
    assert Settings(admin_token="t", admin_token_previous=" ").admin_token_previous is None


def test_the_previous_token_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKEN", "new")
    monkeypatch.setenv("AGENTMETER_ADMIN_TOKEN_PREVIOUS", "s3cret-old")
    settings = Settings()
    assert settings.admin_token_previous.get_secret_value() == "s3cret-old"
    assert "s3cret" not in repr(settings)
