"""Lua sources from app/lua/, and ``compose`` for scripts built from several files."""

from __future__ import annotations

from pathlib import Path

LUA_DIR = Path(__file__).parent / "lua"


def source(name: str) -> str:
    return (LUA_DIR / f"{name}.lua").read_text("utf-8")


def compose(main: str, *parts: str) -> str:
    """``main``'s source, preceded by each part wrapped as a local Lua function.

    A part can call any part listed before it (agenttrip before gate, for example).
    """
    wrapped = [f"local function {part}(KEYS, ARGV)\n{source(part)}\nend\n" for part in parts]
    return "".join(wrapped) + source(main)
