"""Configuration loading.

Sources, highest priority first:
  1. Environment variables, prefixed ``AGENTMETER_`` with ``__`` for nesting,
     e.g. ``AGENTMETER_BUDGETS__DEFAULT_RUN_USD=1.25`` or ``AGENTMETER_UPSTREAM=...``.
  2. The YAML file (``AGENTMETER_CONFIG`` or ``./agentmeter.yaml``), after ``${VAR}``
     / ``${VAR:-default}`` interpolation.
  3. Field defaults.

Money is written in USD in YAML/env and stored as integer micro-USD (``MicroUSD``).
Conversion goes through ``Decimal`` so no float ever touches a money value, and a value
that is not a whole number of micro-USD is rejected rather than rounded.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

MICRO_PER_USD = 1_000_000
DEFAULT_CONFIG_PATH = "agentmeter.yaml"


def usd_to_micro(value: Any) -> int:
    """Convert a USD amount (str/int/float from YAML or env) to integer micro-USD."""
    if isinstance(value, bool):
        raise ValueError("money must be a number, not a bool")
    try:
        # str() of a float is its shortest round-trip repr, so 0.15 -> "0.15" exactly.
        amount = Decimal(str(value).strip())
    except InvalidOperation as exc:
        raise ValueError(f"not a valid USD amount: {value!r}") from exc
    if not amount.is_finite() or amount < 0:
        raise ValueError(f"USD amount must be finite and >= 0: {value!r}")
    micro = amount * MICRO_PER_USD
    if micro != micro.to_integral_value():
        raise ValueError(f"USD amount has sub-micro-USD precision: {value!r}")
    return int(micro)


MicroUSD = Annotated[int, BeforeValidator(usd_to_micro)]
"""Integer micro-USD. Input is USD (e.g. ``0.5``), stored value is ``500_000``."""


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True, frozen=True)


def exact_decimal(value: Any) -> Decimal:
    """A ratio from YAML or env as an exact Decimal (1.62 -> Decimal("1.62"), never a float)."""
    if isinstance(value, bool):
        raise ValueError("must be a number, not a bool")
    try:
        number = Decimal(str(value).strip())
    except InvalidOperation as exc:
        raise ValueError(f"not a valid number: {value!r}") from exc
    if not number.is_finite():
        raise ValueError(f"must be finite: {value!r}")
    return number


class TileImageCost(_Model):
    """OpenAI's tile rule (gpt-4o, gpt-4o-mini, gpt-4.1, gpt-5, gpt-5.1, o1, o3): an image
    costs ``base`` tokens plus ``tile`` per 512 px tile after resizing; detail low: base."""

    base: int = Field(ge=0)
    tile: int = Field(ge=0)


class PatchImageCost(_Model):
    """OpenAI's patch rule (gpt-4.1-mini, o4-mini, gpt-5-mini, gpt-5.2+, ...): 32 px patches,
    at most ``max_patches``, times ``multiplier``. Set ``max_patches`` to the largest patch
    budget the model uses at any detail level, so no detail level is under-counted."""

    multiplier: Annotated[Decimal, BeforeValidator(exact_decimal)] = Field(gt=0)
    max_patches: int = Field(ge=1)


class ModelPrice(_Model):
    """Price of one model, in micro-USD per 1M tokens (YAML: USD per 1M tokens)."""

    input_per_mtok: MicroUSD = Field(alias="input")
    output_per_mtok: MicroUSD = Field(alias="output")
    # Price of prompt tokens the provider served from its prompt cache (usage
    # prompt_tokens_details.cached_tokens). None: they're charged the full input price.
    cached_input_per_mtok: MicroUSD | None = Field(default=None, alias="cached_input")
    # How the model counts image input tokens. None: the flat ``image_part_tokens``.
    image: TileImageCost | PatchImageCost | None = None


class AgentBudget(_Model):
    daily: MicroUSD = Field(alias="daily_usd")


class TeamBudget(_Model):
    monthly: MicroUSD = Field(alias="monthly_usd")


class Budgets(_Model):
    default_run: MicroUSD = Field(default=500_000, alias="default_run_usd")
    # The most a run may get, whatever X-AM-Run-Budget asks for: a larger header is
    # lowered to this. None: no cap.
    max_run: MicroUSD | None = Field(default=None, gt=0, alias="max_run_usd")
    # One budget per UTC day that every call counts against, whatever its headers (a new
    # run id per call, no X-AM-Agent): the operator's own ceiling. None: off.
    global_daily: MicroUSD | None = Field(default=None, gt=0, alias="global_daily_usd")
    agents: dict[str, AgentBudget] = Field(default_factory=dict)
    teams: dict[str, TeamBudget] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _default_within_cap(self) -> Budgets:
        if self.max_run is not None and self.default_run > self.max_run:
            raise ValueError("budgets.default_run_usd must not exceed budgets.max_run_usd")
        return self


MAX_CYCLE_LIMIT = 10  # the history kept is consecutive_tool_calls x max_cycle entries


class LoopOverride(_Model):
    """Per-agent loop settings (PLAN §9: legitimate polling agents need looser limits)."""

    repeat_threshold: int | None = Field(default=None, ge=2)
    step_cap: int | None = Field(default=None, ge=1)
    consecutive_tool_calls: int | None = Field(default=None, ge=2)
    max_cycle: int | None = Field(default=None, ge=1, le=MAX_CYCLE_LIMIT)
    cooldown_seconds: int | None = Field(default=None, ge=0)
    agent_breaker_runs: int | None = Field(default=None, ge=0)


@dataclass(frozen=True, slots=True)
class LoopLimits:
    repeat_threshold: int
    step_cap: int
    consecutive_tool_calls: int
    max_cycle: int = 3
    cooldown_seconds: int = 0
    agent_breaker_runs: int = 0


class AgentBreakerConfig(_Model):
    """Stop a whole agent when many of its runs are stopped at once (a bad deploy, a
    broken tool every run depends on). Counted per agent (X-AM-Agent); runs without an
    agent are never counted."""

    # This many distinct runs of one agent stopped (loop or step cap) within
    # window_seconds open the agent's breaker. 0: off.
    runs: int = Field(default=0, ge=0)
    window_seconds: int = Field(default=600, gt=0)
    # It closes by itself after this long (or with POST /admin/agents/{agent}/reset).
    open_seconds: int = Field(default=900, gt=0)


class LoopConfig(_Model):
    # The same request fingerprint this many times in one run opens the breaker (loop).
    repeat_threshold: int = Field(default=3, ge=2)
    # Calls allowed per run; call step_cap + 1 opens the breaker (step_cap).
    step_cap: int = Field(default=50, ge=1)
    # The same tool call in this many responses in a row opens the breaker (loop); so does
    # a cycle of up to max_cycle tool calls (A, B, A, B, ...) repeated this many times.
    consecutive_tool_calls: int = Field(default=3, ge=2)
    max_cycle: int = Field(default=3, ge=1, le=MAX_CYCLE_LIMIT)
    # Mask UUIDs, date-times, Unix timestamps and long hex ids in loop fingerprints, so a
    # loop that carries a fresh value each turn still repeats (app/loops.py).
    mask_volatile: bool = True
    # A breaker opened for a loop lets one probe call through this long after it opened
    # (half-open). The probe closes it, unless it repeats the loop, which reopens it for
    # another cool-down. 0: a loop breaker stays open until an admin reset. A step-cap
    # breaker always waits for a reset.
    cooldown_seconds: int = Field(default=0, ge=0)
    agent_breaker: AgentBreakerConfig = Field(default_factory=AgentBreakerConfig)
    agents: dict[str, LoopOverride] = Field(default_factory=dict)

    def limits_for(self, agent: str | None) -> LoopLimits:
        override = self.agents.get(agent) if agent else None

        def pick(name: str) -> int:
            value = getattr(override, name, None) if override else None
            return value if value is not None else getattr(self, name)

        return LoopLimits(
            pick("repeat_threshold"),
            pick("step_cap"),
            pick("consecutive_tool_calls"),
            pick("max_cycle"),
            pick("cooldown_seconds"),
            override.agent_breaker_runs
            if override and override.agent_breaker_runs is not None
            else self.agent_breaker.runs,
        )


BPS_PER_UNIT = 10_000


def ratio_to_bps(value: Any) -> int:
    """Convert a budget ratio (YAML: 0.75) to integer basis points (7500), exactly."""
    if isinstance(value, bool):
        raise ValueError("threshold must be a number, not a bool")
    try:
        ratio = Decimal(str(value).strip())
    except InvalidOperation as exc:
        raise ValueError(f"not a valid ratio: {value!r}") from exc
    if not ratio.is_finite() or not 0 < ratio < 1:
        raise ValueError(f"alert threshold must be between 0 and 1 (exclusive): {value!r}")
    bps = ratio * BPS_PER_UNIT
    if bps != bps.to_integral_value():
        raise ValueError(f"alert threshold finer than 1 basis point: {value!r}")
    return int(bps)


Bps = Annotated[int, BeforeValidator(ratio_to_bps)]
"""Integer basis points of a budget. Input is a ratio (``0.75``), stored as ``7500``."""


class AlertsConfig(_Model):
    # YAML key "thresholds" holds ratios; stored as integer basis points so the M4
    # threshold math (spent * 10_000 >= limit * bps) never touches a float.
    thresholds_bps: list[Bps] = Field(
        default_factory=lambda: [5_000, 7_500, 9_000], alias="thresholds"
    )
    # Early warning: thresholds on spent + reserved (money spent plus money held by calls
    # in progress), checked when a call reserves. Each fires threshold_committed once per
    # level. Empty: off.
    committed_bps: list[Bps] = Field(default_factory=list, alias="committed_thresholds")
    webhook_url: str | None = None
    # Signs each post (HMAC-SHA256 headers, see worker/webhook.py) so the receiver can
    # tell it came from AgentMeter. Unset or empty: posts are unsigned.
    webhook_secret: SecretStr | None = None
    # A failed webhook post stays pending and is retried once idle this long (XAUTOCLAIM).
    retry_idle_seconds: float = Field(default=30.0, gt=0)
    webhook_timeout_seconds: float = Field(default=10.0, gt=0)
    # Deliveries (XPENDING times_delivered) after which an alert is dead-lettered to
    # am:alerts:dead and acked instead of being retried again.
    max_attempts: int = Field(default=10, ge=1)

    @field_validator("thresholds_bps", "committed_bps")
    @classmethod
    def _check_thresholds(cls, v: list[int]) -> list[int]:
        if v != sorted(set(v)):
            raise ValueError("alert thresholds must be strictly increasing")
        return v

    @field_validator("webhook_url", "webhook_secret", mode="before")
    @classmethod
    def _empty_is_none(cls, v: Any) -> Any:
        return None if v == "" else v


class EventsConfig(_Model):
    # am:events is trimmed with XADD MAXLEN ~ (approximate: Redis trims whole nodes).
    stream_maxlen: int = Field(default=100_000, ge=1)
    # am:audit (admin_action events) is trimmed separately, so traffic never pushes the
    # audit trail out. 0: never trimmed.
    audit_maxlen: int = Field(default=100_000, ge=0)


_OPERATOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
LEGACY_OPERATOR = "admin"  # the operator name of the single admin_token
METRICS_OPERATOR = "metrics"  # the operator name of metrics_token


def _parse_expiry(v: Any) -> Any:
    """A token expiry as configured: a date means 00:00 UTC that day, empty means none."""
    if isinstance(v, str):
        v = v.strip() or None
        if v is not None and len(v) == 10:  # 2027-01-31
            v = date.fromisoformat(v)
    if isinstance(v, date) and not isinstance(v, datetime):
        return datetime.combine(v, time(), UTC)
    return v


def _as_utc(v: datetime | None) -> datetime | None:
    """A time without a zone is UTC."""
    return v.replace(tzinfo=UTC) if v is not None and v.tzinfo is None else v


class OperatorToken(_Model):
    """One operator's admin token, and while it's being rotated, the one it replaces.
    In YAML a plain string is the token. ``scope: read`` makes the operator read-only:
    run reports, agent breakers, the audit trail and /metrics, but no resets.
    ``expires`` / ``previous_expires``: from then on that token is refused. A date means
    00:00 UTC that day; a time without a zone is UTC."""

    token: SecretStr
    previous: SecretStr | None = None
    scope: Literal["admin", "read"] = "admin"
    expires: datetime | None = None
    previous_expires: datetime | None = None

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, v: Any) -> Any:
        return {"token": v} if isinstance(v, str | SecretStr) else v

    @field_validator("previous", mode="before")
    @classmethod
    def _empty_is_none(cls, v: Any) -> Any:
        return None if isinstance(v, str) and not v.strip() else v

    @field_validator("expires", "previous_expires", mode="before")
    @classmethod
    def _expiry(cls, v: Any) -> Any:
        return _parse_expiry(v)

    @field_validator("expires", "previous_expires")
    @classmethod
    def _utc(cls, v: datetime | None) -> datetime | None:
        return _as_utc(v)

    @model_validator(mode="after")
    def _previous_expiry(self) -> OperatorToken:
        if self.previous_expires is not None and self.previous is None:
            raise ValueError("previous_expires is set without previous")
        return self


@dataclass(frozen=True, slots=True)
class Credential:
    operator: str  # who: an admin_tokens name, "admin" (admin_token) or "metrics"
    kind: str  # "current" or "previous" (being rotated out)
    secret: SecretStr
    scope: str = "admin"  # "admin" (read and act), "read" (read only), "metrics"
    expires: datetime | None = None  # refused from then on

    def expired(self, now: datetime) -> bool:
        return self.expires is not None and now >= self.expires


EXPIRY_WARNING = timedelta(days=7)  # at startup, warn about tokens expiring this soon


def warn_expiring(
    creds: list[Credential], log: logging.Logger, now: datetime | None = None
) -> list[Credential]:
    """Log a WARNING for each token that has expired or expires within EXPIRY_WARNING;
    returns them. Run at startup by the proxy and the worker."""
    now = now or datetime.now(UTC)
    soon = [c for c in creds if c.expires is not None and c.expires - now < EXPIRY_WARNING]
    for cred in soon:
        log.warning(
            "%s token operator=%s token=%s %s %s",
            "metrics" if cred.scope == "metrics" else "admin",
            cred.operator,
            cred.kind,
            "expired" if cred.expired(now) else "expires",
            cred.expires.isoformat() if cred.expires else "",
        )
    return soon


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="AGENTMETER_",
        env_nested_delimiter="__",
        populate_by_name=True,
        extra="ignore",
        frozen=True,
    )

    upstream: str = "https://api.openai.com/v1"
    redis_url: str = "redis://localhost:6379/0"
    # Connect and per-command timeout for the proxy's Redis client, and /healthz's ping.
    # A call whose budget can't be checked in time is refused with 503 (fail closed).
    # The worker uses it too, adding its 5 s blocking read to the per-command timeout.
    redis_timeout_seconds: float = Field(default=1.0, gt=0, le=60)
    upstream_timeout_seconds: float = Field(default=600.0, gt=0)
    default_max_tokens: int = Field(default=1024, ge=1)
    # Models that reject max_tokens and need max_completion_tokens (OpenAI's reasoning
    # models). The injected limit uses that name for them. Matched like pricing: the exact
    # name, or the name followed by "-" (so "o3" covers "o3-mini" and "o3-2025-04-16").
    # A prefix only covers names that continue with "-", so "gpt-5" doesn't cover "gpt-5.4":
    # each dotted version is listed.
    max_completion_tokens_models: tuple[str, ...] = (
        "o1", "o3", "o4-mini", "gpt-5", "gpt-5.1", "gpt-5.2", "gpt-5.4", "gpt-5.5", "gpt-5.6",
        "gpt-6", "gpt-6.1", "gpt-6.2", "gpt-6.3",
    )  # fmt: skip
    # Fixed token count per image part in the input estimate (placeholder, see estimate.py).
    image_part_tokens: int = Field(default=1105, ge=0)
    pricing: dict[str, ModelPrice] = Field(default_factory=dict)
    budgets: Budgets = Field(default_factory=Budgets)
    loop: LoopConfig = Field(default_factory=LoopConfig)
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)
    events: EventsConfig = Field(default_factory=EventsConfig)
    # The alert worker serves its own /metrics on this port (prometheus_client's server).
    worker_metrics_port: int = Field(default=9101, ge=1, le=65535)
    # Level of the proxy's and the worker's logs. DEBUG adds one "settled" line per call.
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    # Bearer token for /admin/*. Unset (or empty) disables the admin endpoints (404).
    admin_token: SecretStr | None = None
    # Bearer token for GET /metrics (the admin token works too). Unset: /metrics is open,
    # as Prometheus scrapes it without credentials by default.
    metrics_token: SecretStr | None = None
    # Rotation: the token being replaced, still accepted next to the current one until
    # every client has the new one (am_auth_previous_token_total shows when). Each needs
    # its current token set.
    admin_token_previous: SecretStr | None = None
    metrics_token_previous: SecretStr | None = None
    # From then on that token is refused: a date (00:00 UTC) or a time (UTC without a zone).
    admin_token_expires: datetime | None = None
    admin_token_previous_expires: datetime | None = None
    metrics_token_expires: datetime | None = None
    metrics_token_previous_expires: datetime | None = None
    # Named admin tokens, one per operator, so the audit trail says who acted:
    # {alice: "<token>"} or {alice: {token: "<new>", previous: "<old>"}}. An entry with
    # an empty token is ignored. admin_token still works, as the operator "admin".
    # {bob: {token: "<token>", scope: read}}: bob can read but not reset.
    # expires / previous_expires: a date (00:00 UTC) or time after which it's refused.
    admin_tokens: dict[str, OperatorToken] = Field(default_factory=dict)
    # A run's budget key lives this long after its last reserve.
    run_ttl_seconds: int = Field(default=7 * 86_400, gt=0)
    # An unsettled reservation is released by the sweeper this long after its last
    # reserve or heartbeat. Must outlast a non-streaming call (streams send heartbeats).
    reservation_ttl_seconds: int = Field(default=3_600, gt=0)
    # A live stream pushes its reservation's expiry forward this often.
    reservation_heartbeat_seconds: float = Field(default=60.0, gt=0)
    # A file on local disk that keeps failed settles across a restart (app/settle_journal.py).
    # Unset: they're retried from memory only. One file per replica, never shared.
    settle_journal: str | None = None
    # A reservation that expires without a settle (the process died mid-call, or Redis was
    # unreachable for longer than reservation_ttl_seconds) is charged its estimate: the
    # upstream may have billed it. A settle that arrives later corrects it to the actual
    # cost. False: it's only released, and costs nothing unless a settle comes.
    sweep_charges_estimate: bool = True
    # How often each replica sweeps expired reservations.
    sweep_interval_seconds: float = Field(default=30.0, gt=0)

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_log_level(cls, v: Any) -> Any:
        return v.strip().upper() if isinstance(v, str) else v

    @field_validator("max_completion_tokens_models")
    @classmethod
    def _model_names(cls, v: tuple[str, ...]) -> tuple[str, ...]:
        names = tuple(name.strip() for name in v)
        if any(not name for name in names):
            raise ValueError("max_completion_tokens_models: empty model name")
        return names

    @field_validator("settle_journal", mode="before")
    @classmethod
    def _empty_path_is_none(cls, v: Any) -> Any:
        return None if isinstance(v, str) and not v.strip() else v

    @field_validator(
        "admin_token",
        "metrics_token",
        "admin_token_previous",
        "metrics_token_previous",
        mode="before",
    )
    @classmethod
    def _empty_token_is_none(cls, v: Any) -> Any:
        return None if v is None or (isinstance(v, str) and not v.strip()) else v

    @field_validator(
        "admin_token_expires",
        "admin_token_previous_expires",
        "metrics_token_expires",
        "metrics_token_previous_expires",
        mode="before",
    )
    @classmethod
    def _expiry(cls, v: Any) -> Any:
        return _parse_expiry(v)

    @field_validator(
        "admin_token_expires",
        "admin_token_previous_expires",
        "metrics_token_expires",
        "metrics_token_previous_expires",
    )
    @classmethod
    def _utc(cls, v: datetime | None) -> datetime | None:
        return _as_utc(v)

    @field_validator("admin_tokens", mode="before")
    @classmethod
    def _drop_empty_operators(cls, v: Any) -> Any:
        if not isinstance(v, dict):
            return v

        def empty(entry: Any) -> bool:
            token = entry.get("token") if isinstance(entry, dict) else entry
            return token is None or (isinstance(token, str) and not token.strip())

        return {name: entry for name, entry in v.items() if not empty(entry)}

    @field_validator("admin_tokens")
    @classmethod
    def _operator_names(cls, v: dict[str, OperatorToken]) -> dict[str, OperatorToken]:
        for name in v:
            if not _OPERATOR_RE.fullmatch(name):
                raise ValueError(
                    f"admin_tokens: operator name {name!r} must match {_OPERATOR_RE.pattern}"
                )
        return v

    @property
    def admin_enabled(self) -> bool:
        return self.admin_token is not None or bool(self.admin_tokens)

    def admin_credentials(self) -> list[Credential]:
        """Every admin token, with its operator and whether it's being rotated out."""
        creds = [
            Credential(LEGACY_OPERATOR, kind, secret, expires=expires)
            for kind, secret, expires in (
                ("current", self.admin_token, self.admin_token_expires),
                ("previous", self.admin_token_previous, self.admin_token_previous_expires),
            )
            if secret is not None
        ]
        for name, entry in self.admin_tokens.items():
            creds.append(Credential(name, "current", entry.token, entry.scope, entry.expires))
            if entry.previous is not None:
                creds.append(
                    Credential(
                        name, "previous", entry.previous, entry.scope, entry.previous_expires
                    )
                )
        return creds

    def metrics_credentials(self) -> list[Credential]:
        """metrics_token and the one it replaces, if set: /metrics only."""
        return [
            Credential(METRICS_OPERATOR, kind, secret, "metrics", expires)
            for kind, secret, expires in (
                ("current", self.metrics_token, self.metrics_token_expires),
                ("previous", self.metrics_token_previous, self.metrics_token_previous_expires),
            )
            if secret is not None
        ]

    @model_validator(mode="after")
    def _distinct_admin_tokens(self) -> Settings:
        named = (("admin_token", LEGACY_OPERATOR), ("metrics_token", METRICS_OPERATOR))
        for name, operator in named:
            if getattr(self, name) is not None and operator in self.admin_tokens:
                raise ValueError(
                    f"admin_tokens: {operator!r} is the name of {name}; choose another"
                )
        values = [c.secret.get_secret_value() for c in self.admin_credentials()]
        if len(set(values)) != len(values):
            raise ValueError("two admin tokens are the same: each must be distinct")
        return self

    @model_validator(mode="after")
    def _reservation_outlives_calls(self) -> Settings:
        for name in ("admin_token", "metrics_token"):
            needs = (("_previous", ""), ("_expires", ""), ("_previous_expires", "_previous"))
            for field, other in needs:
                if getattr(self, name + field) is not None and getattr(self, name + other) is None:
                    raise ValueError(f"{name}{field} is set without {name}{other}")
        if self.reservation_ttl_seconds <= self.upstream_timeout_seconds:
            raise ValueError("reservation_ttl_seconds must exceed upstream_timeout_seconds")
        if self.reservation_heartbeat_seconds >= self.reservation_ttl_seconds:
            raise ValueError(
                "reservation_heartbeat_seconds must be less than reservation_ttl_seconds"
            )
        return self

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # Env beats init kwargs, because load_settings() passes the YAML file as init kwargs.
        return (env_settings, init_settings)


_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def _interpolate(node: Any, env: dict[str, str]) -> Any:
    """Replace ${VAR} and ${VAR:-default} in every string of a parsed YAML tree."""
    if isinstance(node, str):
        return _ENV_REF.sub(lambda m: env.get(m.group(1), m.group(2) or ""), node)
    if isinstance(node, dict):
        return {k: _interpolate(v, env) for k, v in node.items()}
    if isinstance(node, list):
        return [_interpolate(v, env) for v in node]
    return node


def read_yaml_config(path: str | Path, env: dict[str, str] | None = None) -> dict[str, Any]:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top level must be a mapping")
    return _interpolate(data, dict(os.environ) if env is None else env)


def load_settings(path: str | Path | None = None) -> Settings:
    """Load settings from the YAML file, with AGENTMETER_* env vars taking precedence."""
    path = Path(path or os.environ.get("AGENTMETER_CONFIG", DEFAULT_CONFIG_PATH))
    return Settings(**read_yaml_config(path))
