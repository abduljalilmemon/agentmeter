"""Prompt tokens served from the provider's cache are charged the model's cached_input
price (usage.prompt_tokens_details.cached_tokens)."""

import json

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

from app.budget import run_key
from app.chat import CallContext
from app.config import ModelPrice
from app.main import create_app
from app.pricing import PriceTable
from mock_upstream.main import app as mock_app
from tests.conftest import TEST_PRICING, make_settings

GPT_4O = ModelPrice(input="2.50", output="10.00", cached_input="1.25")
TABLE = PriceTable({"gpt-4o": GPT_4O, "gpt-4o-mini": ModelPrice(input="0.15", output="0.60")})


def test_cached_tokens_are_priced_as_cache_reads() -> None:
    # 200 fresh at $2.50 + 800 cached at $1.25 + 100 out at $10, per 1M: 500 + 1000 + 1000
    assert TABLE.cost_micro("gpt-4o", 1_000, 100, cached_tokens=800) == 2_500
    assert TABLE.cost_micro("gpt-4o", 1_000, 100) == 3_500  # nothing cached
    # One ceiling over the exact total: 1 fresh (2.5) + 1 cached (1.25) = 3.75 -> 4
    assert TABLE.cost_micro("gpt-4o", 2, 0, cached_tokens=1) == 4


def test_without_a_cached_price_cache_reads_cost_the_full_input_price() -> None:
    assert TABLE.cost_micro("gpt-4o-mini", 1_000, 0, cached_tokens=900) == 150
    assert TABLE.cost_micro("gpt-4o-mini", 1_000, 0) == 150


@pytest.mark.parametrize(("inp", "cached"), [(10, 11), (10, -1)])
def test_impossible_counts_are_refused(inp: int, cached: int) -> None:
    with pytest.raises(ValueError):
        TABLE.cost_micro("gpt-4o", inp, 0, cached_tokens=cached)


def test_the_price_is_read_from_yaml_in_usd() -> None:
    price = ModelPrice.model_validate({"input": 2.5, "output": 10, "cached_input": "1.25"})
    assert price.cached_input_per_mtok == 1_250_000
    assert ModelPrice(input="1", output="1").cached_input_per_mtok is None


@pytest.mark.parametrize(
    ("usage", "cached"),
    [
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 64}}, 64),
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 0}}, 0),
        ({"prompt_tokens": 100}, 0),
        ({"prompt_tokens": 100, "prompt_tokens_details": None}, 0),
        # Nonsense is ignored, so the call is charged in full rather than too little:
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 101}}, 0),
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": -1}}, 0),
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": True}}, 0),
        ({"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": "64"}}, 0),
        (None, 0),
    ],
)
def test_cached_tokens_from_usage(usage, cached: int) -> None:
    assert CallContext.cached_tokens(usage) == cached


# --- through the proxy ------------------------------------------------------------------

PRICING = {**TEST_PRICING, "gpt-4o-mini": {**TEST_PRICING["gpt-4o-mini"], "cached_input": "0.075"}}
REQUEST = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}


@pytest.mark.parametrize("stream", [False, True])
def test_the_proxy_charges_cache_reads_less(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch, stream: bool
) -> None:
    monkeypatch.setenv("MOCK_PROMPT_TOKENS", "1000")
    monkeypatch.setenv("MOCK_COMPLETION_TOKENS", "100")
    monkeypatch.setenv("MOCK_CACHED_TOKENS", "800")
    app = create_app(
        make_settings(pricing=PRICING, admin_token="t"),
        upstream_transport=httpx.ASGITransport(app=mock_app),
    )
    with TestClient(app) as c:
        resp = c.post(
            "/v1/chat/completions",
            json={**REQUEST, "stream": stream},
            headers={"X-AM-Run-Id": "cache"},
        )
        assert resp.status_code == 200
        _ = resp.text  # read the whole stream, so it settles
        report = c.get("/runs/cache", headers={"Authorization": "Bearer t"}).json()
    # 200 fresh at $0.15 + 800 cached at $0.075 + 100 out at $0.60, per 1M: 30 + 60 + 60
    assert redis_db.hget(run_key("cache"), "spent") == "150"
    assert report["tokens"] == {"prompt": 1000, "completion": 100, "total": 1100, "cached": 800}
    (event,) = [f for _, f in redis_db.xrange("am:events") if f["type"] == "call_settled"]
    assert (event["cached_tokens"], event["cost_micro"]) == ("800", "150")


def test_a_call_without_cache_reads_records_none(redis_db: redis.Redis) -> None:
    app = create_app(
        make_settings(pricing=PRICING), upstream_transport=httpx.ASGITransport(app=mock_app)
    )
    with TestClient(app) as c:
        c.post("/v1/chat/completions", json=REQUEST, headers={"X-AM-Run-Id": "plain"})
    (event,) = [f for _, f in redis_db.xrange("am:events") if f["type"] == "call_settled"]
    assert "cached_tokens" not in event and event["cost_micro"] == "14"
    assert json.loads(json.dumps(event))  # all plain strings
