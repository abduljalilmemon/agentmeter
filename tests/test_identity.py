import logging

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.datastructures import Headers

from app.identity import IdentityError, parse_identity
from app.main import create_app
from mock_upstream.main import app as mock_app
from tests.conftest import make_settings


def test_all_headers() -> None:
    ident = parse_identity(
        Headers(
            {
                "x-am-run-id": "run-1",
                "X-AM-Agent": "support-bot",
                "X-AM-Team": "platform",
                "X-AM-Run-Budget": "0.25",
            }
        )
    )
    assert ident.run_id == "run-1"
    assert not ident.run_id_generated
    assert ident.agent == "support-bot"
    assert ident.team == "platform"
    assert ident.run_budget == 250_000


def test_defaults() -> None:
    ident = parse_identity(Headers({}))
    assert ident.run_id_generated
    assert len(ident.run_id) == 32 and int(ident.run_id, 16) >= 0
    assert ident.agent is ident.team is ident.run_budget is None


@pytest.mark.parametrize("budget", ["abc", "-1", "0.0000001", "nan", ""])
def test_bad_budget(budget: str) -> None:
    with pytest.raises(IdentityError):
        parse_identity(Headers({"X-AM-Run-Budget": budget}))


@pytest.mark.parametrize("run_id", ["", "has space", "x" * 129, "a/b"])
def test_bad_run_id(run_id: str) -> None:
    with pytest.raises(IdentityError):
        parse_identity(Headers({"X-AM-Run-Id": run_id}))


@pytest.mark.parametrize(
    ("header", "value"),
    [
        ("X-AM-Agent", "bad agent"),
        ("X-AM-Team", "a/b"),
        ("X-AM-Run-Budget", "abc"),
        ("X-AM-Loop-Exempt", "sometimes"),
    ],
)
def test_a_bad_header_keeps_the_valid_run_id(header: str, value: str) -> None:
    with pytest.raises(IdentityError) as caught:
        parse_identity(Headers({"X-AM-Run-Id": "run-7", header: value}))
    assert caught.value.header == header and caught.value.run_id == "run-7"
    with pytest.raises(IdentityError) as unnamed:
        parse_identity(Headers({header: value}))
    assert unnamed.value.run_id is None  # none was sent: no generated id to report


def test_a_bad_run_id_is_not_kept() -> None:
    with pytest.raises(IdentityError) as caught:
        parse_identity(Headers({"X-AM-Run-Id": "has space", "X-AM-Agent": "bot"}))
    assert caught.value.header == "X-AM-Run-Id" and caught.value.run_id is None


def test_the_400_carries_the_run_id(caplog: pytest.LogCaptureFixture) -> None:
    app = create_app(make_settings(), upstream_transport=httpx.ASGITransport(app=mock_app))
    body = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}
    with caplog.at_level(logging.INFO, logger="agentmeter"), TestClient(app) as c:
        named = c.post(
            "/v1/chat/completions",
            json=body,
            headers={"X-AM-Run-Id": "run-7", "X-AM-Run-Budget": "lots"},
        )
        bad_id = c.post("/v1/chat/completions", json=body, headers={"X-AM-Run-Id": "a b"})
    assert named.status_code == bad_id.status_code == 400
    assert named.json()["error"]["code"] == "invalid_header"
    assert named.headers["x-am-run-id"] == "run-7"
    assert "x-am-run-id" not in bad_id.headers
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("refused bad")]
    assert lines[0].startswith("refused bad header=X-AM-Run-Budget run_id=run-7: ")
    assert lines[1].startswith("refused bad header=X-AM-Run-Id run_id=-: ")
