"""Loop fingerprints (PLAN §3.2).

Request side: a sha256 over the normalized last two messages. For an agent stuck in a
loop that is typically the assistant's tool call plus the tool's (failing) result, which
repeat with fresh ids every turn.

Normalization makes logically identical requests hash the same:
- ids are dropped: ``tool_call_id``, a tool call's ``id`` and streaming ``index``
- tool-call ``arguments`` (a JSON string) are parsed and re-dumped canonically
- a tool result that is JSON is re-dumped canonically, too
- text has its whitespace collapsed (runs of whitespace become one space, ends stripped)
- the whole structure is dumped with sorted keys and compact separators

Response side: a sha256 of the first tool call's name and canonical arguments.

Volatile values are masked in both (``mask=True``, the ``loop.mask_volatile`` setting), so a
loop whose messages carry a fresh value each turn still repeats:
- UUIDs, e.g. a request id in a tool's error message
- date-times (an ISO 8601 date with a time, e.g. ``2026-12-06T10:15:00Z``)
- Unix timestamps: 10-digit seconds or 13-digit milliseconds between 2001 and 2100
- hex strings of 16 or more characters with a digit in them (trace ids, hashes)
Small numbers are kept on purpose: masking them would make pagination (page=1, 2, 3...)
or a changing quantity look like a loop. A loop on a small counter is left to the step
cap. Plain dates (2026-12-06) are kept too: asking about another day is progress.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

_DROPPED_KEYS = frozenset({"id", "tool_call_id", "index"})

_UUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_DATETIME = r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?"
_HEX_ID = r"(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{16,}"
_EPOCH = r"(?:[1-3]\d{9}|[1-3]\d{12}|4[01]\d{8}|4[01]\d{11})"  # 2001..2100, s or ms
_VOLATILE = re.compile(
    rf"(?<![0-9A-Za-z])(?:(?P<uuid>{_UUID})|(?P<datetime>{_DATETIME})"
    rf"|(?P<epoch>{_EPOCH})|(?P<hex>{_HEX_ID}))(?![0-9A-Za-z])"
)
_EPOCH_S = (1_000_000_000, 4_102_444_800)  # 2001-09-09 .. 2100-01-01


def _mask_text(value: str) -> str:
    return _VOLATILE.sub(lambda m: f"<{m.lastgroup}>", value)


def _is_epoch(value: int) -> bool:
    low, high = _EPOCH_S
    return low <= value < high or low * 1000 <= value < high * 1000


def mask_volatile(value: Any) -> Any:
    """``value`` with UUIDs, date-times, Unix timestamps and long hex ids replaced."""
    if isinstance(value, str):
        return _mask_text(value)
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return "<epoch>" if _is_epoch(value) else value
    if isinstance(value, dict):
        return {k: mask_volatile(v) for k, v in value.items()}
    if isinstance(value, list):
        return [mask_volatile(v) for v in value]
    return value


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _text(value: str) -> str:
    return " ".join(value.split())


def canonical_arguments(arguments: Any) -> Any:
    """Tool-call arguments as a canonical value: parsed JSON if possible, else text."""
    if isinstance(arguments, str):
        try:
            return json.loads(arguments)
        except ValueError:
            return _text(arguments)
    return arguments


def _tool_call(call: Any) -> Any:
    if not isinstance(call, dict):
        return call
    out = {k: v for k, v in call.items() if k not in _DROPPED_KEYS}
    function = out.get("function")
    if isinstance(function, dict):
        out["function"] = {
            **function,
            "arguments": canonical_arguments(function.get("arguments")),
        }
    return out


def _content(content: Any, *, tool_result: bool) -> Any:
    if isinstance(content, str):
        if tool_result:
            try:
                return {"json": json.loads(content)}
            except ValueError:
                pass
        return _text(content)
    if isinstance(content, list):
        parts = []
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                part = {**part, "text": _content(part["text"], tool_result=tool_result)}
            parts.append(part)
        return parts
    return content


def normalize_message(message: Any) -> Any:
    if not isinstance(message, dict):
        return message
    out = {k: v for k, v in message.items() if k not in _DROPPED_KEYS}
    if "content" in out:
        out["content"] = _content(out["content"], tool_result=out.get("role") == "tool")
    if isinstance(out.get("tool_calls"), list):
        out["tool_calls"] = [_tool_call(c) for c in out["tool_calls"]]
    return out


def request_fingerprint(messages: Any, mask: bool = True) -> str | None:
    """Fingerprint of the last two messages, or None if there are fewer than two."""
    if not isinstance(messages, list) or len(messages) < 2:
        return None
    last_two: Any = [normalize_message(m) for m in messages[-2:]]
    if mask:
        last_two = mask_volatile(last_two)
    return hashlib.sha256(_canonical(last_two).encode()).hexdigest()


def tool_call_fingerprint(name: Any, arguments: Any, mask: bool = True) -> str | None:
    """Fingerprint of one tool call (name + canonical arguments)."""
    if not isinstance(name, str) or not name:
        return None
    value: Any = {"name": name, "arguments": canonical_arguments(arguments)}
    if mask:
        value = mask_volatile(value)
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def first_tool_call(response: Any) -> tuple[str, Any] | None:
    """(name, arguments) of the first tool call in a non-streaming chat completion."""
    if not isinstance(response, dict):
        return None
    choices = response.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return None
    message = choices[0].get("message")
    calls = message.get("tool_calls") if isinstance(message, dict) else None
    if not isinstance(calls, list) or not calls or not isinstance(calls[0], dict):
        return None
    function = calls[0].get("function")
    if not isinstance(function, dict) or not isinstance(function.get("name"), str):
        return None
    return function["name"], function.get("arguments")
