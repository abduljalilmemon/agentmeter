from __future__ import annotations

import asyncio
import contextlib
import hmac
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import redis.asyncio as redis
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import SecretStr

from app import proxy
from app.breaker import BreakerClient
from app.budget import BudgetClient
from app.call_scripts import CallScripts
from app.chat import StreamHook, handle_chat, log_stream_result
from app.config import Settings, load_settings
from app.estimate import encoding_for
from app.identity import RUN_ID_HEADER, IdentityError, is_valid_id, parse_identity
from app.metrics import ProxyMetrics
from app.pricing import PriceTable
from app.report import run_report
from app.report_page import page as report_page
from app.settle_journal import SettleJournal
from app.settle_retry import SettleRetries
from app.sweeper import run_sweeper

REDIS_TIMEOUT_S = 1.0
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
        app.state.prices = PriceTable(cfg.pricing)
        # Build the tokenizers now, not on the first call (it takes ~0.5 s and would show
        # up as that call's proxy overhead).
        await asyncio.to_thread(_warm_tokenizers, list(cfg.pricing))
        app.state.redis = redis.from_url(
            cfg.redis_url,
            socket_connect_timeout=REDIS_TIMEOUT_S,
            socket_timeout=REDIS_TIMEOUT_S,
        )
        app.state.budget = BudgetClient(app.state.redis, cfg)
        app.state.breaker = BreakerClient(app.state.redis, cfg)
        app.state.scripts = CallScripts(app.state.redis, app.state.budget, app.state.breaker)
        app.state.http = proxy.create_client(cfg.upstream_timeout_seconds, upstream_transport)
        sweeper = asyncio.create_task(
            run_sweeper(app.state.budget, cfg.sweep_interval_seconds, app.state.metrics)
        )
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
            for task in (sweeper, retrier):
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
            current = [cfg.metrics_token, cfg.admin_token]
            previous = [cfg.metrics_token_previous, cfg.admin_token_previous]
            if not _authorized(request, current, previous, "metrics"):
                return _unauthorized("Invalid or missing metrics token")
        return Response(generate_latest(metrics.registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> JSONResponse:
        """The run's report (calls, tokens, cost, budget, breaker). Admin token required."""
        if (denied := _admin_denied(request, run_id)) is not None:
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
        if cfg.admin_token is None:
            return JSONResponse({"detail": "Not Found"}, status_code=404)
        if not is_valid_id(run_id):
            return JSONResponse({"detail": "Invalid run id"}, status_code=400)
        html, headers = report_page()
        return HTMLResponse(html, headers=headers)

    @app.get("/healthz")
    async def healthz(request: Request) -> JSONResponse:
        # Budgets can't be enforced without Redis, so the proxy is not healthy without it.
        if await _redis_ok(request.app.state.redis):
            return JSONResponse({"status": "ok", "redis": True})
        return JSONResponse({"status": "degraded", "redis": False}, status_code=503)

    @app.post("/admin/runs/{run_id}/reset")
    async def reset_run(run_id: str, request: Request) -> JSONResponse:
        """Close a run's breaker and forget its step count and fingerprints (PLAN §3.3).

        Budget keys (spent, reserved, limit) are never touched.
        """
        if (denied := _admin_denied(request, run_id)) is not None:
            return denied
        try:
            result = await request.app.state.breaker.reset(run_id, _audit(request))
        except (redis.RedisError, OSError):
            log.exception("reset failed run_id=%s", run_id)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        log.warning(
            "admin reset run_id=%s breaker_was=%s steps_was=%d token=%s client=%s",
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
        if (denied := _admin_denied(request, agent, "agent")) is not None:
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
        if (denied := _admin_denied(request, agent, "agent")) is not None:
            return denied
        try:
            result = await request.app.state.breaker.reset_agent(agent, _audit(request))
        except (redis.RedisError, OSError):
            log.exception("agent reset failed agent=%s", agent)
            return JSONResponse({"detail": "Budget store unavailable"}, status_code=503)
        log.warning(
            "admin reset agent=%s breaker_was=%s runs_was=%d token=%s client=%s",
            agent,
            result.breaker,
            result.runs,
            *_who(request),
        )
        return JSONResponse(
            {"agent": agent, "reset": True, "breaker_was": result.breaker, "runs_was": result.runs}
        )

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


def _warm_tokenizers(models: list[str]) -> None:
    for model in models:
        encoding_for(model).encode("warm up")


def _admin_denied(request: Request, name: str, what: str = "run") -> JSONResponse | None:
    """Admin endpoint rules: 404 without a configured token, 401 for a wrong or missing
    bearer token, 400 for an invalid run id (or agent). None means it may proceed."""
    cfg: Settings = request.app.state.settings
    if cfg.admin_token is None:
        return JSONResponse({"detail": "Not Found"}, status_code=404)
    if not _authorized(request, [cfg.admin_token], [cfg.admin_token_previous], "admin"):
        return _unauthorized("Invalid or missing admin token")
    if not is_valid_id(name):
        return JSONResponse({"detail": f"Invalid {what} id"}, status_code=400)
    return None


def _unauthorized(detail: str) -> JSONResponse:
    return JSONResponse({"detail": detail}, status_code=401, headers={"WWW-Authenticate": "Bearer"})


def _authorized(
    request: Request,
    current: list[SecretStr | None],
    previous: list[SecretStr | None],
    scope: str,
) -> bool:
    """Whether the bearer token is one of ``current`` or (while it's being rotated out)
    ``previous``. A previous token's use is counted, so an operator can see when clients
    have moved to the new one and the old one can be removed."""
    if any(t and _bearer_matches(request, t.get_secret_value()) for t in current):
        request.state.am_token = "current"
        return True
    if any(t and _bearer_matches(request, t.get_secret_value()) for t in previous):
        request.app.state.metrics.previous_token.labels(scope).inc()
        request.state.am_token = "previous"
        return True
    return False


def _who(request: Request) -> tuple[str, str]:
    audit = _audit(request)
    return audit["token"], audit["client"]


def _audit(request: Request) -> dict[str, str]:
    """Who asked for an admin action, for its ``admin_action`` event: the API, which
    token (``current`` or ``previous``, during a rotation) and the client address."""
    return {
        "via": "http",
        "token": getattr(request.state, "am_token", ""),
        "client": request.client.host if request.client else "",
    }


def _bearer_matches(request: Request, token: str) -> bool:
    scheme, _, given = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not given:
        return False
    return hmac.compare_digest(given.strip().encode(), token.encode())


async def _redis_ok(client: redis.Redis) -> bool:
    try:
        return bool(await asyncio.wait_for(client.ping(), timeout=REDIS_TIMEOUT_S))
    except (redis.RedisError, OSError, TimeoutError):
        return False


app = create_app()
