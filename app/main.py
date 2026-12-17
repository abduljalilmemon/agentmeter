from __future__ import annotations

import asyncio
import contextlib
import hmac
import logging
import re
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import httpx
import redis.asyncio as redis
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import proxy
from app.breaker import BreakerClient
from app.budget import BudgetClient, LevelState, agent_key, team_key
from app.call_scripts import CallScripts
from app.chat import StreamHook, handle_chat, log_stream_result
from app.clock import RedisClock
from app.config import Credential, Settings, load_settings
from app.estimate import encoding_for
from app.events import (
    ADMIN_DENIED,
    AUDIT_ACTIONS,
    AUDIT_KEY,
    DEAD_LETTER_KEY,
    add_audit,
    read_audit,
    read_dead_letters,
)
from app.identity import RUN_ID_HEADER, IdentityError, is_valid_id, parse_identity
from app.metrics import ProxyMetrics
from app.pricing import PriceTable
from app.report import recent_runs, run_report
from app.report_page import CONSOLE_FILE
from app.report_page import page as report_page
from app.settle_journal import SettleJournal
from app.settle_retry import SettleRetries
from app.sweeper import run_sweeper

log = logging.getLogger("agentmeter")


def _configure_logging(level: str) -> None:
    if not log.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
        log.addHandler(handler)
    log.setLevel(level)


def create_app(
    settings: Settings | None = None,
    upstream_transport: httpx.AsyncBaseTransport | None = None,
    on_stream_finish: StreamHook = log_stream_result,
) -> FastAPI:
    """``upstream_transport`` lets tests route upstream calls in-process.

    ``on_stream_finish`` observes each finished stream after it has been settled.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        cfg = settings or load_settings()
        _configure_logging(cfg.log_level)
        app.state.settings = cfg
        _token_expiries(cfg, app.state.metrics)
        app.state.prices = PriceTable(cfg.pricing)
        # Build the tokenizers now, not on the first call (it takes ~0.5 s and would show
        # up as that call's proxy overhead).
        await asyncio.to_thread(_warm_tokenizers, list(cfg.pricing))
        app.state.redis = redis.from_url(
            cfg.redis_url,
            socket_connect_timeout=cfg.redis_timeout_seconds,
            socket_timeout=cfg.redis_timeout_seconds,
        )
        app.state.clock = RedisClock(app.state.redis, app.state.metrics.clock_offset.set)
        await app.state.clock.sync()  # before the first call names a day
        app.state.budget = BudgetClient(app.state.redis, cfg, app.state.clock.now)
        app.state.breaker = BreakerClient(app.state.redis, cfg)
        app.state.scripts = CallScripts(
            app.state.redis, app.state.budget, app.state.breaker, cfg.run_ttl_seconds
        )
        app.state.http = proxy.create_client(cfg.upstream_timeout_seconds, upstream_transport)
        sweeper = asyncio.create_task(
            run_sweeper(app.state.budget, cfg.sweep_interval_seconds, app.state.metrics)
        )
        clock = asyncio.create_task(app.state.clock.run())
        # Failed settles are retried for half the settled tombstone's life (settle_retry.py).
        app.state.settle_retries = SettleRetries(
            app.state.scripts,
            app.state.metrics,
            cfg.reservation_ttl_seconds / 2,
            journal=SettleJournal(cfg.settle_journal) if cfg.settle_journal else None,
        )
        app.state.settle_retries.restore()  # what the last process left pending
        retrier = asyncio.create_task(app.state.settle_retries.run())
        try:
            yield
        finally:
            for task in (sweeper, retrier, clock):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await app.state.settle_retries.close()  # before the Redis client closes
            await app.state.http.aclose()
            await app.state.redis.aclose()

    app = FastAPI(title="AgentMeter", lifespan=lifespan)
    metrics = ProxyMetrics()  # per app, so test apps never share counters
    app.state.metrics = metrics

    @app.get("/metrics")
    async def prometheus_metrics(request: Request) -> Response:
        """Open unless ``metrics_token`` is set; then its bearer token (or the admin
        token) is required, as the metrics name agents and teams and show their spend."""
        cfg: Settings = request.app.state.settings
        if cfg.metrics_token is not None:
            creds = [*cfg.metrics_credentials(), *cfg.admin_credentials()]
            if not _authorized(request, creds, "metrics"):
                return _unauthorized(request, "Invalid or missing metrics token")
        return Response(generate_latest(metrics.registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> JSONResponse:
        """The run's report (calls, tokens, cost, budget, breaker). Admin token required."""
        if (denied := await _admin_denied(request, run_id)) is not None:
            return denied
        try:
            report = await run_report(request.app.state.redis, run_id)
        except (redis.RedisError, OSError):
            log.exception("run report failed run_id=%s", run_id)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        if report is None:
            return JSONResponse({"detail": "Unknown run"}, status_code=404)
        return JSONResponse(report)

    @app.get("/runs/{run_id}/view")
    async def view_run(run_id: str, request: Request) -> Response:
        """The run report as a page for a browser. The page holds no data: its script asks
        for the admin token and fetches GET /runs/{id} with it. 404 without an admin token
        configured (like the other admin routes), 400 for an invalid id."""
        cfg: Settings = request.app.state.settings
        if not cfg.admin_enabled:
            return JSONResponse({"detail": "Not Found"}, status_code=404)
        if not is_valid_id(run_id):
            return JSONResponse({"detail": "Invalid run id"}, status_code=400)
        html, headers = report_page()
        return HTMLResponse(html, headers=headers)

    @app.get("/admin/console")
    async def admin_console(request: Request) -> Response:
        """The admin console page: agent breakers, the audit trail and a run lookup. Like
        the run report page it holds no data and asks for a token. 404 without one."""
        if not request.app.state.settings.admin_enabled:
            return JSONResponse({"detail": "Not Found"}, status_code=404)
        html, headers = report_page(CONSOLE_FILE)
        return HTMLResponse(html, headers=headers)

    @app.get("/admin/whoami")
    async def whoami(request: Request) -> JSONResponse:
        """Who the bearer token belongs to: operator, which of their tokens, scope and
        expiry (ISO 8601 or null). The console uses it to hide what a token can't do."""
        if (denied := await _admin_denied(request, None)) is not None:
            return denied
        operator, kind = request.state.am_operator, request.state.am_token
        cfg: Settings = request.app.state.settings
        cred = next(c for c in cfg.admin_credentials() if (c.operator, c.kind) == (operator, kind))
        return JSONResponse(
            {
                "operator": operator,
                "token": kind,
                "scope": cred.scope,
                "expires": cred.expires.isoformat() if cred.expires else None,
            }
        )

    @app.get("/admin/agents")
    async def list_agents(request: Request) -> JSONResponse:
        """The configured agents (budgets.agents and loop.agents) with their breaker and
        how many stopped runs open it (``runs_to_open``, 0: the agent breaker is off),
        sorted by name. Agents only named in headers aren't listed: look them up with
        GET /agents/{agent}/breaker."""
        if (denied := await _admin_denied(request, None)) is not None:
            return denied
        cfg: Settings = request.app.state.settings
        names = sorted(n for n in {*cfg.budgets.agents, *cfg.loop.agents} if is_valid_id(n))
        try:
            breakers = await asyncio.gather(
                *(request.app.state.breaker.agent_breaker(n) for n in names)
            )
        except (redis.RedisError, OSError):
            log.exception("agent list failed")
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        agents = [
            {
                "agent": n,
                "state": "open" if b else "closed",
                "breaker": b,
                "runs_to_open": cfg.loop.limits_for(n).agent_breaker_runs,
            }
            for n, b in zip(names, breakers, strict=True)
        ]
        return JSONResponse({"agents": agents})

    @app.get("/admin/runs")
    async def list_runs(
        request: Request, count: int = 50, agent: str | None = None, before: str | None = None
    ) -> JSONResponse:
        """The runs with the most recent calls, newest first: ``count`` (1 to 200), all
        runs or one ``agent``'s. Each with its agent, team, calls, money and breaker.
        ``next`` is the ``before`` of the next page (null: no older runs)."""
        if (denied := await _admin_denied(request, agent, "agent")) is not None:
            return denied
        if not 1 <= count <= RUNS_PAGE_MAX:
            return JSONResponse({"detail": f"count must be 1 to {RUNS_PAGE_MAX}"}, status_code=400)
        if before is not None and not _RUNS_CURSOR.fullmatch(before):
            return JSONResponse(
                {"detail": "before must be a page's next, like 1765000000000:ticket-4711"},
                status_code=400,
            )
        try:
            runs, older = await recent_runs(request.app.state.redis, count, agent, before)
        except (redis.RedisError, OSError):
            log.exception("run list failed")
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        return JSONResponse({"runs": runs, "next": older})

    @app.get("/admin/budgets")
    async def list_budgets(request: Request) -> JSONResponse:
        """Spend of every configured agent today and every configured team this month
        (UTC periods, as the budgets count them), against the configured limit. Sorted by
        name; a name without a call in the period shows 0."""
        if (denied := await _admin_denied(request, None)) is not None:
            return denied
        cfg: Settings = request.app.state.settings
        now = request.app.state.budget.now()  # the Redis clock, as the keys are named
        agents = sorted(n for n in cfg.budgets.agents if is_valid_id(n))
        teams = sorted(n for n in cfg.budgets.teams if is_valid_id(n))
        keys = [agent_key(n, now) for n in agents] + [team_key(n, now) for n in teams]
        try:
            states = await request.app.state.budget.states(keys)
        except (redis.RedisError, OSError):
            log.exception("budget list failed")
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)

        def row(kind: str, name: str, limit: int, state: LevelState) -> dict[str, str | int]:
            # The configured limit: the key's own is absent until the period's first call.
            return {
                kind: name,
                "limit_micro": limit,
                "spent_micro": state.spent,
                "reserved_micro": state.reserved,
            }

        agent_states, team_states = states[: len(agents)], states[len(agents) :]
        return JSONResponse(
            {
                "day": f"{now:%Y-%m-%d}",
                "month": f"{now:%Y-%m}",
                "agents": [
                    row("agent", n, cfg.budgets.agents[n].daily, s)
                    for n, s in zip(agents, agent_states, strict=True)
                ],
                "teams": [
                    row("team", n, cfg.budgets.teams[n].monthly, s)
                    for n, s in zip(teams, team_states, strict=True)
                ],
            }
        )

    @app.get("/healthz")
    async def healthz(request: Request) -> JSONResponse:
        # Budgets can't be enforced without Redis, so the proxy is not healthy without it.
        state = request.app.state
        if await _redis_ok(state.redis, state.settings.redis_timeout_seconds):
            return JSONResponse({"status": "ok", "redis": True})
        return JSONResponse({"status": "degraded", "redis": False}, status_code=503)

    @app.post("/admin/runs/{run_id}/reset")
    async def reset_run(run_id: str, request: Request) -> JSONResponse:
        """Close a run's breaker and forget its step count and fingerprints (PLAN §3.3).

        Budget keys (spent, reserved, limit) are never touched.
        """
        if (denied := await _admin_denied(request, run_id, act="run_reset")) is not None:
            return denied
        try:
            result = await request.app.state.breaker.reset(run_id, _audit(request))
        except (redis.RedisError, OSError):
            log.exception("reset failed run_id=%s", run_id)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        log.warning(
            "admin reset run_id=%s breaker_was=%s steps_was=%d by=%s token=%s client=%s",
            run_id,
            result.breaker,
            result.steps,
            *_who(request),
        )
        return JSONResponse(
            {
                "run_id": run_id,
                "reset": True,
                "breaker_was": result.breaker,
                "steps_was": result.steps,
            }
        )

    @app.get("/agents/{agent}/breaker")
    async def get_agent_breaker(agent: str, request: Request) -> JSONResponse:
        """The agent's breaker: open (with why and when it closes) or closed."""
        if (denied := await _admin_denied(request, agent, "agent")) is not None:
            return denied
        try:
            breaker = await request.app.state.breaker.agent_breaker(agent)
        except (redis.RedisError, OSError):
            log.exception("agent breaker read failed agent=%s", agent)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        return JSONResponse(
            {"agent": agent, "state": "open" if breaker else "closed", "breaker": breaker}
        )

    @app.post("/admin/agents/{agent}/reset")
    async def reset_agent(agent: str, request: Request) -> JSONResponse:
        """Close the agent's breaker and forget its stopped runs. Runs whose own breaker
        is open stay stopped (reset them with /admin/runs/{id}/reset)."""
        if (denied := await _admin_denied(request, agent, "agent", "agent_reset")) is not None:
            return denied
        try:
            result = await request.app.state.breaker.reset_agent(agent, _audit(request))
        except (redis.RedisError, OSError):
            log.exception("agent reset failed agent=%s", agent)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        log.warning(
            "admin reset agent=%s breaker_was=%s runs_was=%d by=%s token=%s client=%s",
            agent,
            result.breaker,
            result.runs,
            *_who(request),
        )
        return JSONResponse(
            {"agent": agent, "reset": True, "breaker_was": result.breaker, "runs_was": result.runs}
        )

    @app.get("/admin/audit")
    async def get_audit(
        request: Request,
        count: int = 100,
        before: str | None = None,
        operator: str | None = None,
        action: str | None = None,
    ) -> JSONResponse:
        """The audit trail (am:audit), newest first: ``count`` entries (1 to 1000), older
        than the entry id ``before`` when paging, only one ``operator``'s and/or one
        ``action`` if given. ``next`` is the ``before`` of the next page (null: no older
        entries). Reading it is not itself audited."""
        if (denied := await _admin_denied(request, None)) is not None:
            return denied
        if not 1 <= count <= AUDIT_PAGE_MAX:
            return JSONResponse({"detail": f"count must be 1 to {AUDIT_PAGE_MAX}"}, status_code=400)
        if before is not None and not _STREAM_ID.fullmatch(before):
            return JSONResponse(
                {"detail": "before must be a stream id like 1765000000000-0"}, status_code=400
            )
        if operator is not None and not is_valid_id(operator):
            return JSONResponse({"detail": "operator is not a valid name"}, status_code=400)
        if action is not None and action not in AUDIT_ACTIONS:
            actions = ", ".join(sorted(AUDIT_ACTIONS))
            return JSONResponse({"detail": f"action must be one of {actions}"}, status_code=400)
        client = request.app.state.redis
        try:
            entries, older = await read_audit(client, count, before, operator, action)
            total = await client.xlen(AUDIT_KEY)
        except (redis.RedisError, OSError):
            log.exception("audit read failed")
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        return JSONResponse({"entries": entries, "total": int(total), "next": older})

    @app.get("/admin/alerts/dead")
    async def get_dead_letters(
        request: Request, count: int = 50, before: str | None = None
    ) -> JSONResponse:
        """Dead-lettered alerts (am:alerts:dead), newest first: ``count`` (1 to 1000),
        older than the entry id ``before`` when paging. Each with its ``text``, ``attempts``
        and the original ``event_id``. ``next`` is the ``before`` of the next page (null:
        no older ones). Replaying stays a worker command (python -m worker.alerts
        replay-dead): it posts to the webhook, which the proxy doesn't."""
        if (denied := await _admin_denied(request, None)) is not None:
            return denied
        if not 1 <= count <= AUDIT_PAGE_MAX:
            return JSONResponse({"detail": f"count must be 1 to {AUDIT_PAGE_MAX}"}, status_code=400)
        if before is not None and not _STREAM_ID.fullmatch(before):
            return JSONResponse(
                {"detail": "before must be a stream id like 1765000000000-0"}, status_code=400
            )
        client = request.app.state.redis
        try:
            entries, older = await read_dead_letters(client, count, before)
            total = await client.xlen(DEAD_LETTER_KEY)
        except (redis.RedisError, OSError):
            log.exception("dead letter read failed")
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        return JSONResponse({"entries": entries, "total": int(total), "next": older})

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request) -> Response:
        # Receive the whole request body before starting the overhead clock: the time the
        # client takes to upload it is not proxy work. (Starlette caches it for handle_chat.)
        await request.body()
        started = time.perf_counter()
        request.state.am_upstream_seconds = 0.0  # set by handle_chat around the upstream
        request.state.am_forwarded = False  # set by handle_chat when it calls the upstream
        request.state.am_reason = request.state.am_level = ""
        try:
            identity = parse_identity(request.headers)
        except IdentityError as exc:
            response: Response = proxy.openai_error(
                400, str(exc), "invalid_request_error", "invalid_header"
            )
            if exc.run_id is not None:  # the run id was fine; another header wasn't
                response.headers[RUN_ID_HEADER] = exc.run_id
            log.info("refused bad header=%s run_id=%s: %s", exc.header, exc.run_id or "-", exc)
        else:
            response = await handle_chat(request, identity, on_stream_finish)
            response.headers[RUN_ID_HEADER] = identity.run_id
        state = request.state
        overhead = time.perf_counter() - started - state.am_upstream_seconds
        outcome = "forwarded" if state.am_forwarded else "refused"
        metrics.overhead.labels(outcome).observe(max(overhead, 0.0))
        metrics.requests.labels(str(response.status_code), state.am_reason, state.am_level).inc()
        return response

    return app


AUDIT_PAGE_MAX = 1000
RUNS_PAGE_MAX = 200
EXPIRY_WARNING = timedelta(days=7)  # at startup, warn about tokens expiring this soon
_STREAM_ID = re.compile(r"^\d{1,20}-\d{1,20}$")
_RUNS_CURSOR = re.compile(r"^\d{1,16}:[A-Za-z0-9._:-]{1,128}$")  # report.runs_cursor


def _text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _warm_tokenizers(models: list[str]) -> None:
    for model in models:
        encoding_for(model).encode("warm up")


def _token_expiries(cfg: Settings, metrics: ProxyMetrics) -> None:
    """Export each admin and metrics token's expiry, and warn about tokens that have
    expired or expire within a week."""
    now = datetime.now(UTC)
    for cred in [*cfg.admin_credentials(), *cfg.metrics_credentials()]:
        if cred.expires is None:
            continue
        metrics.token_expiry.labels(cred.operator, cred.kind).set(cred.expires.timestamp())
        if cred.expires - now < EXPIRY_WARNING:
            log.warning(
                "%s token operator=%s token=%s %s %s",
                "metrics" if cred.scope == "metrics" else "admin",
                cred.operator,
                cred.kind,
                "expired" if cred.expired(now) else "expires",
                cred.expires.isoformat(),
            )


async def _admin_denied(
    request: Request, name: str | None, what: str = "run", act: str | None = None
) -> JSONResponse | None:
    """Admin endpoint rules: 404 without a configured token, 401 for a wrong or missing
    bearer token, 400 for an invalid run id (or agent), and for an action (``act``, as
    named in the audit trail) 403 if the operator is read-only. None: it may proceed.

    A refused action is written to the audit trail as ``admin_denied``: the operator is
    known, and a read-only token trying to act is worth seeing."""
    cfg: Settings = request.app.state.settings
    if not cfg.admin_enabled:
        return JSONResponse({"detail": "Not Found"}, status_code=404)
    if not _authorized(request, cfg.admin_credentials(), "admin"):
        return _unauthorized(request, "Invalid or missing admin token")
    if name is not None and not is_valid_id(name):
        return JSONResponse({"detail": f"Invalid {what} id"}, status_code=400)
    if act is None or request.state.am_scope == "admin":
        return None
    operator, token, client = _who(request)
    log.warning(
        "admin action refused action=%s %s=%s by=%s token=%s client=%s: read-only",
        act,
        what,
        name,
        operator,
        token,
        client,
    )
    event = {"type": ADMIN_DENIED, "action": act, what: name or "", **_audit(request)}
    try:
        await add_audit(request.app.state.redis, cfg.events.audit_maxlen, event)
    except (redis.RedisError, OSError):
        log.exception("audit write failed for a refused action=%s", act)
    return JSONResponse(
        {"detail": f"Operator {operator!r} is read-only: {act} needs an admin token"},
        status_code=403,
    )


def _unauthorized(request: Request, detail: str) -> JSONResponse:
    if getattr(request.state, "am_expired", False):
        detail = "Token expired"
    return JSONResponse({"detail": detail}, status_code=401, headers={"WWW-Authenticate": "Bearer"})


def _authorized(request: Request, creds: list[Credential], scope: str) -> bool:
    """Whether the bearer token is one of ``creds``. Its operator and kind are kept on
    the request for the audit trail. A token being rotated out (``previous``) is counted,
    so it's visible when clients have moved to the new one and the old can be removed.
    An expired token is refused (and counted); the 401 then says it expired."""
    now = datetime.now(UTC)
    for cred in creds:
        if _bearer_matches(request, cred.secret.get_secret_value()):
            if cred.expired(now):
                log.warning("expired token refused operator=%s token=%s", cred.operator, cred.kind)
                request.state.am_expired = True
                request.app.state.metrics.expired_token.labels(scope).inc()
                return False
            request.state.am_operator = cred.operator
            request.state.am_token = cred.kind
            request.state.am_scope = cred.scope
            if cred.kind == "previous":
                request.app.state.metrics.previous_token.labels(scope).inc()
            return True
    return False


def _who(request: Request) -> tuple[str, str, str]:
    audit = _audit(request)
    return audit["operator"], audit["token"], audit["client"]


def _audit(request: Request) -> dict[str, str]:
    """Who asked for an admin action, for its ``admin_action`` event: the API, the
    operator whose token it was, which of their tokens (``current`` or ``previous``,
    during a rotation) and the client address."""
    return {
        "via": "http",
        "operator": getattr(request.state, "am_operator", ""),
        "token": getattr(request.state, "am_token", ""),
        "client": request.client.host if request.client else "",
    }


def _bearer_matches(request: Request, token: str) -> bool:
    scheme, _, given = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not given:
        return False
    return hmac.compare_digest(given.strip().encode(), token.encode())


async def _redis_ok(client: redis.Redis, seconds: float) -> bool:
    try:
        async with asyncio.timeout(seconds):
            return bool(await client.ping())
    except (redis.RedisError, OSError, TimeoutError):
        return False


app = create_app()
