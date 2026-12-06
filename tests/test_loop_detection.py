"""Better loop detection: cycles of tool calls (A, B, A, B...) on the response side, and
volatile values (UUIDs, date-times, timestamps, hex ids) masked in both fingerprints."""

import json
from collections.abc import AsyncIterator

import pytest
import redis
import redis.asyncio as aredis

from app.breaker import (
    BreakerClient,
    breaker_key,
    history_key,
    legacy_tool_calls_key,
    tool_calls_key,
)
from app.events import STREAM_KEY
from app.loops import mask_volatile, request_fingerprint, tool_call_fingerprint
from tests.conftest import TEST_REDIS_URL, make_settings
from tests.test_breaker import Counting, assert_breaker_429, chat, proxy_client, two

# --- masking ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("a", "b"),
    [
        (
            "request 3f2b8c1e-9a4d-4c2b-8f1e-2a3b4c5d6e7f failed",
            "request 0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e failed",
        ),  # noqa: E501
        ("at 2026-12-06T10:15:00Z", "at 2026-12-06T10:15:07.123+01:00"),
        ("at 2026-12-06 10:15", "at 2026-12-07 23:59:59"),
        ("ts=1796545200", "ts=1796545260"),
        ("ms=1796545200123", "ms=1796545260999"),
        ("trace 4bf92f3577b34da6a3ce929d0e0e4736", "trace 00f067aa0ba902b7a3ce929d0e0e4736"),
    ],
)
def test_volatile_values_are_masked(a: str, b: str) -> None:
    assert a != b and mask_volatile(a) == mask_volatile(b)


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("page 1 of 10", "page 2 of 10"),  # pagination is progress, not a loop
        ("weather on 2026-12-06", "weather on 2026-12-07"),  # another day: progress
        ("order 12345", "order 12346"),
        ("phone 5551234567", "phone 5551234568"),  # 10 digits, but not a timestamp
        ("word abcdefabcdefabcdef", "word abcdefabcdefabcdee"),  # hex letters, no digit
        ("id 9f86d081", "id 9f86d082"),  # short hex
    ],
)
def test_ordinary_values_are_kept(a: str, b: str) -> None:
    assert mask_volatile(a) != mask_volatile(b)


def test_masking_walks_json_values() -> None:
    value = {"at": 1796545200, "count": 42, "flag": True, "items": [1796545200123, "x"]}
    assert mask_volatile(value) == {
        "at": "<epoch>",
        "count": 42,
        "flag": True,
        "items": ["<epoch>", "x"],
    }


def tool_turn(result: str) -> list[dict]:
    call = {"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
    return [
        {"role": "assistant", "content": None, "tool_calls": [call]},
        {"role": "tool", "tool_call_id": "c1", "content": result},
    ]


def test_request_fingerprint_masks_a_fresh_request_id() -> None:
    a = tool_turn('{"error": "timeout", "request_id": "3f2b8c1e-9a4d-4c2b-8f1e-2a3b4c5d6e7f"}')
    b = tool_turn('{"error": "timeout", "request_id": "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"}')
    assert request_fingerprint(a) == request_fingerprint(b)
    assert request_fingerprint(a, mask=False) != request_fingerprint(b, mask=False)


def test_tool_call_fingerprint_masks_a_timestamp_argument() -> None:
    a = tool_call_fingerprint("poll", '{"job": "j1", "since": "2026-12-06T10:00:00Z"}')
    b = tool_call_fingerprint("poll", '{"job": "j1", "since": "2026-12-06T10:00:05Z"}')
    assert a == b
    assert tool_call_fingerprint("poll", '{"job": "j2"}') != tool_call_fingerprint(
        "poll", '{"job": "j1"}'
    )


# --- cycles on the response side (toolcall.lua) ----------------------------------------


@pytest.fixture
async def breaker(redis_db: redis.Redis) -> AsyncIterator[BreakerClient]:
    client = aredis.from_url(TEST_REDIS_URL)
    settings = make_settings(
        loop={
            "consecutive_tool_calls": 3,
            "max_cycle": 3,
            "agents": {"strict": {"max_cycle": 1}},
        }
    )
    yield BreakerClient(client, settings)
    await client.aclose()


async def feed(breaker: BreakerClient, calls: str, run: str = "r1", agent: str | None = None):
    """Record one response tool call per letter ('-' = a response without one)."""
    results = []
    for letter in calls:
        fp = None if letter == "-" else letter
        results.append(await breaker.record_tool_call(run, agent, fp))
    return results


@pytest.mark.parametrize(
    ("calls", "opens_at", "cycle"),
    [
        ("AAA", 3, 1),  # identical calls in a row: as before
        ("ABABAB", 6, 2),
        ("ABCABCABC", 9, 3),
        ("AABAABAAB", 9, 3),  # a cycle with a repeat inside it
        ("XYZABABAB", 9, 2),  # the cycle only has to repeat at the end
    ],
)
async def test_a_repeated_cycle_opens_the_breaker(
    breaker: BreakerClient, redis_db, calls: str, opens_at: int, cycle: int
) -> None:
    results = await feed(breaker, calls)
    opened = [i + 1 for i, r in enumerate(results) if r.opened]
    assert opened == [opens_at]
    assert (results[-1].count, results[-1].cycle) == (3, cycle)
    (event,) = [f for _, f in redis_db.xrange(STREAM_KEY) if f["type"] == "breaker_open"]
    assert (event["count"], event["cycle"]) == ("3", str(cycle))
    (entry,) = [json.loads(e) for e in redis_db.lrange(history_key("r1"), 0, -1)]
    assert entry["cycle"] == cycle


@pytest.mark.parametrize(
    "calls",
    [
        "ABABAC",  # broken at the end
        "ABAB-AB",  # a text answer breaks every cycle
        "ABCDABCDABCD",  # a cycle of 4 is longer than max_cycle
        "ABCABDABC",
        "AAB",
    ],
)
async def test_no_loop_without_a_full_repetition(breaker: BreakerClient, calls: str) -> None:
    assert not any(r.opened for r in await feed(breaker, calls))
    assert not await breaker._redis.exists(breaker_key("r1"))


async def test_max_cycle_1_only_looks_for_identical_calls(breaker: BreakerClient) -> None:
    assert not any(r.opened for r in await feed(breaker, "ABABABAB", agent="strict"))
    assert (await feed(breaker, "BB", agent="strict"))[-1].opened  # B B B in a row


async def test_the_history_is_bounded(breaker: BreakerClient, redis_db) -> None:
    await feed(breaker, "ABCDEFGHIJKLMNOP")
    assert redis_db.llen(tool_calls_key("r1")) == 3 * 3  # consecutive_tool_calls x max_cycle


async def test_reset_clears_the_history_and_the_old_streak(breaker: BreakerClient, redis_db):
    await feed(breaker, "AB")
    redis_db.hset(legacy_tool_calls_key("r1"), mapping={"fp": "x", "count": 2})
    await breaker.reset("r1")
    assert not redis_db.exists(tool_calls_key("r1"))
    assert not redis_db.exists(legacy_tool_calls_key("r1"))


async def test_an_old_streak_hash_doesnt_break_the_new_history(breaker, redis_db) -> None:
    """A replica on the old code may still write am:tc:{run} as a hash: a different key."""
    redis_db.hset(legacy_tool_calls_key("r1"), mapping={"fp": "A", "count": 2})
    assert (await feed(breaker, "A"))[-1].count == 1


# --- through the proxy ------------------------------------------------------------------


def test_alternating_tool_calls_stop_the_run(
    redis_db: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    upstream = Counting()
    paris = {"name": "get_weather", "arguments": {"city": "Paris"}}
    lyon = {"name": "get_weather", "arguments": {"city": "Lyon"}}
    with proxy_client(upstream) as c:
        for i in range(6):  # different requests each time: only the response side sees it
            monkeypatch.setenv("MOCK_TOOL_CALL", json.dumps(paris if i % 2 == 0 else lyon))
            assert chat(c, two(i), run="alt").status_code == 200
        error = assert_breaker_429(chat(c, two(99), run="alt"), "loop", run="alt")
        assert error["code"] == "loop_detected"
    assert upstream.count == 6
    assert redis_db.hget(breaker_key("alt"), "source") == "response_tool_calls"


@pytest.mark.parametrize(("mask", "stopped"), [(True, True), (False, False)])
def test_a_loop_with_a_fresh_request_id_each_turn(
    redis_db: redis.Redis, mask: bool, stopped: bool
) -> None:
    """The same failing tool result, but with a new request id every turn."""
    upstream = Counting()
    ids = [
        "3f2b8c1e-9a4d-4c2b-8f1e-2a3b4c5d6e7f",
        "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e",
        "7c6b5a49-3827-4615-a4b3-c2d1e0f9a8b7",
    ]
    with proxy_client(upstream, loop={"repeat_threshold": 3, "mask_volatile": mask}) as c:
        statuses = [
            chat(c, tool_turn(f'{{"error": "timeout", "request_id": "{i}"}}'), run="v").status_code
            for i in ids
        ]
    assert statuses == ([200, 200, 429] if stopped else [200, 200, 200])
