"""Run identity from X-AM-* request headers."""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass

from app.config import usd_to_micro

RUN_ID_HEADER = "X-AM-Run-Id"
AGENT_HEADER = "X-AM-Agent"
TEAM_HEADER = "X-AM-Team"
RUN_BUDGET_HEADER = "X-AM-Run-Budget"
LOOP_EXEMPT_HEADER = "X-AM-Loop-Exempt"  # PLAN §9: skips loop fingerprints, not the step cap
_BOOLS = {"true": True, "1": True, "false": False, "0": False}

# Identity values become Redis key parts later, so keep them to a safe charset.
_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class IdentityError(ValueError):
    def __init__(self, header: str, message: str) -> None:
        super().__init__(message)
        self.header = header
        # The client's run id, when it was valid and another header was not: the 400
        # still carries it, so the client and the logs can tell which run was refused.
        self.run_id: str | None = None


@dataclass(frozen=True, slots=True)
class Identity:
    run_id: str
    agent: str | None
    team: str | None
    run_budget: int | None  # micro-USD; None means "use the configured default"
    run_id_generated: bool
    loop_exempt: bool = False


def is_valid_id(value: str) -> bool:
    """Run ids, agents and teams become Redis key parts: same charset everywhere."""
    return bool(_ID_RE.fullmatch(value))


def _id_header(headers: Mapping[str, str], name: str) -> str | None:
    value = headers.get(name)
    if value is None:
        return None
    value = value.strip()
    if not _ID_RE.fullmatch(value):
        raise IdentityError(name, f"{name} must match {_ID_RE.pattern}")
    return value


def parse_identity(headers: Mapping[str, str]) -> Identity:
    """Parse identity headers. ``headers`` must be case-insensitive (e.g. Starlette's)."""
    run_id = _id_header(headers, RUN_ID_HEADER)
    try:
        return _parse_rest(headers, run_id)
    except IdentityError as exc:
        exc.run_id = run_id
        raise


def _parse_rest(headers: Mapping[str, str], run_id: str | None) -> Identity:
    budget: int | None = None
    raw_budget = headers.get(RUN_BUDGET_HEADER)
    if raw_budget is not None:
        try:
            budget = usd_to_micro(raw_budget)
        except ValueError as exc:
            raise IdentityError(RUN_BUDGET_HEADER, f"{RUN_BUDGET_HEADER}: {exc}") from exc

    return Identity(
        run_id=run_id if run_id is not None else uuid.uuid4().hex,
        agent=_id_header(headers, AGENT_HEADER),
        team=_id_header(headers, TEAM_HEADER),
        run_budget=budget,
        run_id_generated=run_id is None,
        loop_exempt=_bool_header(headers, LOOP_EXEMPT_HEADER),
    )


def _bool_header(headers: Mapping[str, str], name: str) -> bool:
    value = headers.get(name)
    if value is None:
        return False
    try:
        return _BOOLS[value.strip().lower()]
    except KeyError:
        raise IdentityError(name, f"{name} must be true or false") from None
