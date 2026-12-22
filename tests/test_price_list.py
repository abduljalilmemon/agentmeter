"""The shipped price list (agentmeter.yaml): the checked prices, and every model on it usable."""

import re
from decimal import Decimal

import pytest

from app.config import Settings, load_settings
from app.pricing import PriceTable, model_matches
from tests.conftest import EXAMPLE_CONFIG

SETTINGS = load_settings(EXAMPLE_CONFIG)
TABLE = PriceTable(SETTINGS.pricing)
M = 1_000_000

# USD per 1M tokens (input, cached input or None, output), copied from the providers' price
# pages on 2026-12-22. A changed price in agentmeter.yaml must change here too.
PAGE = {
    "gpt-6.3-astra": ("8.00", "0.40", "40.00"),
    "gpt-6.2-astra": ("8.00", "0.40", "40.00"),
    "gpt-6.2-sol": ("2.00", "0.10", "10.00"),
    "gpt-6.1-sol": ("2.00", "0.10", "10.00"),
    "gpt-6.1-terra": ("1.00", "0.05", "5.00"),
    "gpt-6-astra": ("10.00", "1.00", "50.00"),
    "gpt-6-sol": ("2.00", "0.20", "10.00"),
    "gpt-6-luna": ("0.10", "0.01", "0.50"),
    "gpt-5.6-sol": ("5.00", "0.50", "30.00"),
    "gpt-5.6-terra": ("2.00", "0.20", "12.00"),
    "gpt-5.6-luna": ("0.20", "0.02", "1.20"),
    "gpt-5.5": ("5.00", "0.50", "30.00"),
    "gpt-5.5-pro": ("30.00", None, "180.00"),
    "gpt-5.4": ("2.50", "0.25", "15.00"),
    "gpt-5.4-pro": ("30.00", None, "180.00"),
    "gpt-5.4-mini": ("0.75", "0.075", "4.50"),
    "gpt-5.4-nano": ("0.20", "0.02", "1.25"),
    "gpt-5.2": ("1.75", "0.175", "14.00"),
    "gpt-5.2-pro": ("21.00", None, "168.00"),
    "gpt-5.1": ("1.25", "0.125", "10.00"),
    "gpt-4.1": ("2.00", "0.50", "8.00"),
    "gpt-4.1-mini": ("0.40", "0.10", "1.60"),
    "gpt-4o": ("2.50", "1.25", "10.00"),
    "gpt-4o-mini": ("0.15", "0.075", "0.60"),
    # 3.8 and 3.6 Flash: the page's prices from 2027-01-01.
    "gemini-3.8-flash": ("1.50", "0.15", "7.50"),
    "gemini-3.6-flash": ("1.50", "0.15", "7.50"),
    "gemini-3.5-flash-lite": ("0.30", "0.03", "2.50"),
    "gemini-3.1-pro-preview": ("2.00", "0.20", "12.00"),
    "gemini-3.1-flash-lite": ("0.25", "0.025", "1.50"),
    "gemini-3-flash-preview": ("0.50", "0.05", "3.00"),
    "gemini-2.5-flash-lite": ("0.10", "0.01", "0.40"),
}


def _micro(usd: str) -> int:
    return int(Decimal(usd) * M)


def test_the_list_is_exactly_the_checked_models() -> None:
    assert set(SETTINGS.pricing) == set(PAGE)


@pytest.mark.parametrize("model", sorted(PAGE))
def test_each_price_matches_the_page(model: str) -> None:
    usd_in, usd_cached, usd_out = PAGE[model]
    price = SETTINGS.pricing[model]
    assert price.input_per_mtok == _micro(usd_in)
    assert price.output_per_mtok == _micro(usd_out)
    assert price.cached_input_per_mtok == (None if usd_cached is None else _micro(usd_cached))


@pytest.mark.parametrize("model", sorted(PAGE))
def test_each_model_and_its_dated_names_get_their_own_price(model: str) -> None:
    # A dated or suffixed name must land on this entry, not a shorter one (gpt-5.4-mini
    # isn't priced as gpt-5.4).
    assert TABLE.lookup(model) is SETTINGS.pricing[model]
    assert TABLE.lookup(f"{model}-2026-12-01") is SETTINGS.pricing[model]


def test_a_million_tokens_cost_what_the_page_says() -> None:
    # 1M in + 1M out on gpt-5.4 = 2.50 + 15.00 USD; 1M cached of the input: 0.25 instead.
    assert TABLE.cost_micro("gpt-5.4", M, M) == 17_500_000
    assert TABLE.cost_micro("gpt-5.4", M, M, cached_tokens=M) == 15_250_000
    # No cached price (the pro models): cached tokens cost the full input price.
    assert TABLE.cost_micro("gpt-5.5-pro", M, 0, cached_tokens=M) == 30_000_000


def _is_reasoning(model: str) -> bool:
    return re.match(r"^(o\d|gpt-[56])", model) is not None


@pytest.mark.parametrize("model", sorted(m for m in PAGE if _is_reasoning(m)))
def test_every_reasoning_model_on_the_list_gets_max_completion_tokens(model: str) -> None:
    # They reject max_tokens. "gpt-5" doesn't cover "gpt-5.4" (prefixes end at "-"), so a
    # new dotted version priced here but missing from the list would fail every call that
    # sets no limit.
    for names in (SETTINGS.max_completion_tokens_models, Settings().max_completion_tokens_models):
        assert any(model_matches(model, name) for name in names), model


@pytest.mark.parametrize("model", sorted(m for m in PAGE if not _is_reasoning(m)))
def test_other_models_keep_max_tokens(model: str) -> None:
    names = SETTINGS.max_completion_tokens_models
    assert not any(model_matches(model, name) for name in names), model


def test_the_shipped_list_and_the_default_agree() -> None:
    assert SETTINGS.max_completion_tokens_models == Settings().max_completion_tokens_models


def test_the_file_says_when_the_prices_were_checked() -> None:
    text = EXAMPLE_CONFIG.read_text(encoding="utf-8")
    assert "Checked on 2026-12-22" in text
    assert "placeholders" not in text
