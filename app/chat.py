"""POST /v1/chat/completions: estimate → reserve → forward → settle (PLAN §3)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from typing import Any

import anyio
import httpx
import redis.asyncio as redis
from fastapi import Request
from fastapi.responses import JSONResponse, Response

from app import proxy
from app.breaker import GateResult, ProbeResult
from app.budget import BudgetClient, Rejection, Reservation, SettleResult, spend_added
from app.call_scripts import CallScripts, Finished
from app.config import MICRO_PER_USD, Settings
from app.estimate import Estimate, EstimateError, count_text_tokens, estimate
from app.identity import Identity
from app.loops import first_tool_call, request_fingerprint, tool_call_fingerprint
from app.metrics import ProxyMetrics
from app.pricing import PriceTable, UnknownModel, model_matches
from app.settle_retry import SettleRetries

log = logging.getLogger("agentmeter")


@dataclass(frozen=True, slots=True)
class CallContext:
    """One proxied call: who made it and what it can cost at most."""

    identity: Identity
    model: str
    estimate: Estimate
    prices: PriceTable

    @property
    def estimate_micro(self) -> int:
        return self.estimate.micro

    def cost(self, input_tokens: int, output_tokens: int, cached_tokens: int = 0) -> int:
        return self.prices.cost_micro(self.model, input_tokens, output_tokens, cached_tokens)

    @property
    def worst_case_tokens(self) -> tuple[int, int]:
        return self.estimate.input_tokens, self.estimate.max_output_tokens

    @staticmethod
    def usage_tokens(usage: dict[str, Any] | None) -> tuple[int, int] | None:
        """(prompt, completion) from an upstream ``usage`` object, if it is usable."""
        if not usage:
            return None
        prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
        if not isinstance(prompt, int) or not isinstance(completion, int):
            return None
        if isinstance(prompt, bool) or isinstance(completion, bool) or prompt < 0 or completion < 0:
            return None
        return prompt, completion

    @staticmethod
    def cached_tokens(usage: dict[str, Any] | None) -> int:
        """Prompt tokens served from the provider's cache (OpenAI:
        ``usage.prompt_tokens_details.cached_tokens``), or 0. A value that isn't a count
        within prompt_tokens is ignored, so the call is never under-charged."""
        details = usage.get("prompt_tokens_details") if usage else None
        cached = details.get("cached_tokens") if isinstance(details, dict) else None
        prompt = usage.get("prompt_tokens") if usage else None
        if (
            not isinstance(cached, int)
            or isinstance(cached, bool)
            or not isinstance(prompt, int)
            or not 0 <= cached <= prompt
        ):
            return 0
        return cached

    def actual_micro(self, usage: dict[str, Any] | None) -> int | None:
        tokens = self.usage_tokens(usage)
        return None if tokens is None else self.cost(*tokens, self.cached_tokens(usage))

    def stream_tokens(self, result: proxy.StreamResult) -> tuple[int, int]:
        """The (prompt, completion) tokens that stream_cost billed."""
        tokens = self.usage_tokens(result.usage)
        if tokens is not None:
            return tokens
        if result.client_disconnected:
            return self.worst_case_tokens
        return self.estimate.input_tokens, result.streamed_output_tokens

    def stream_cost(self, result: proxy.StreamResult) -> tuple[int, str]:
        """What a finished stream cost, and how we know."""
        actual = self.actual_micro(result.usage)
        if actual is not None:
            return actual, "usage"
        if result.client_disconnected:
            # The upstream may have kept generating after we stopped reading, and we can't
            # see those tokens: bill the worst case.
            return self.estimate_micro, "estimate:client_disconnected"
        # Upstream cut or ended without usage: bill the estimated prompt plus a tiktoken
        # count of what was generated and relayed.
        return self.cost(self.estimate.input_tokens, result.streamed_output_tokens), "tiktoken"


StreamHook = Callable[[CallContext, proxy.StreamResult], Awaitable[None]]


async def log_stream_result(ctx: CallContext, result: proxy.StreamResult) -> None:
    """Default stream observer (settlement has already happened when this runs).

    DEBUG, like the per-call "settled" line: one line per stream at INFO costs CPU under
    load, and call_settled in am:events records the outcome."""
    log.debug(
        "stream result run_id=%s done=%s error=%s client_disconnected=%s bytes=%d "
        "streamed_tokens=%d",
        ctx.identity.run_id,
        result.done,
        result.error,
        result.client_disconnected,
        result.bytes_relayed,
        result.streamed_output_tokens,
    )


def _usd(micro: int) -> float:
    return micro / MICRO_PER_USD  # display only


def budget_exhausted(identity: Identity, rejection: Rejection) -> JSONResponse:
    level = rejection.level.name
    response = JSONResponse(
        status_code=429,
        content={
            "error": {
                "message": (
                    f"{level} budget exhausted: spent {_usd(rejection.spent)} + reserved "
                    f"{_usd(rejection.reserved)} + this call's worst case "
                    f"{_usd(rejection.estimate)} USD exceeds the limit "
                    f"{_usd(rejection.limit)} USD"
                ),
                "type": "agentmeter_breaker_open",
                "reason": "budget",
                "level": level,
                "run_id": identity.run_id,
                "spent_usd": _usd(rejection.spent),
                "reserved_usd": _usd(rejection.reserved),
                "limit_usd": _usd(rejection.limit),
                "estimate_usd": _usd(rejection.estimate),
                "param": None,
                "code": "budget_exhausted",
            }
        },
    )
    # Retrying can't help until the budget changes; tell the OpenAI SDKs not to.
    response.headers["x-should-retry"] = "false"
    return response


_BREAKER_CODES = {
    "loop": "loop_detected",
    "step_cap": "step_cap_reached",
    "agent": "agent_breaker_open",
}
_BREAKER_MESSAGES = {
    "loop": "the run repeated itself (same request or same tool call over and over)",
    "step_cap": "the run reached its step cap",
    "agent": "too many of this agent's runs were stopped recently, so all of them are paused",
}


def breaker_open(identity: Identity, gate: GateResult) -> JSONResponse:
    """The PLAN §3.3 429 for an OPEN breaker. Money is formatted as in budget_exhausted."""
    reason = gate.reason or "loop"
    retry_s = None if gate.retry_after_ms is None else -(-gate.retry_after_ms // 1000)
    if reason == "agent":
        subject = f"agent {identity.agent}"
        reset = f"POST /admin/agents/{identity.agent}/reset"
        then = f"It closes by itself in {retry_s} s, or an admin can reset it with "
    else:
        subject = f"run {identity.run_id}"
        reset = f"POST /admin/runs/{identity.run_id}/reset"
        then = (
            f"It lets one call through again in {retry_s} s, or an admin can reset it with "
            if retry_s is not None
            else "An admin can reset it with "
        )
    response = JSONResponse(
        status_code=429,
        content={
            "error": {
                "message": (
                    f"Circuit breaker open for {subject}: "
                    f"{_BREAKER_MESSAGES.get(reason, reason)}. Spent so far in this run "
                    f"{_usd(gate.spent)} USD. {then}{reset}"
                ),
                "type": "agentmeter_breaker_open",
                "reason": reason,
                "level": "agent" if reason == "agent" else "run",
                "run_id": identity.run_id,
                "spent_usd": _usd(gate.spent),
                "steps": gate.steps,
                "retry_after_seconds": retry_s,
                "param": None,
                "code": _BREAKER_CODES.get(reason, "breaker_open"),
            }
        },
    )
    # The SDKs' own retries come within seconds, far too soon: the caller decides.
    response.headers["x-should-retry"] = "false"
    if retry_s is not None:
        response.headers["retry-after"] = str(retry_s)
    return response


@dataclass(frozen=True, slots=True)
class ToolCallCheck:
    """Ask the settle to run the response-side loop check (PLAN §3.2) too.

    ``fingerprint`` is the response's first tool call, or None if it had none (which
    breaks the streak). No check at all (None instead of this) for loop-exempt calls,
    failed calls and cut streams: only a complete response says what the model decided.
    """

    fingerprint: str | None


def tool_call_check(
    identity: Identity, call: tuple[str, Any] | None, mask: bool = True
) -> ToolCallCheck | None:
    if identity.loop_exempt:
        return None
    return ToolCallCheck(tool_call_fingerprint(*call, mask=mask) if call else None)


class _Settlement:
    """Settles one reservation exactly once, even across cancellation."""

    def __init__(
        self,
        scripts: CallScripts,
        reservation: Reservation,
        ctx: CallContext,
        metrics: ProxyMetrics | None = None,
        retries: SettleRetries | None = None,
    ) -> None:
        self._scripts = scripts
        self._retries = retries
        self._reservation = reservation
        self._ctx = ctx
        self._metrics = metrics
        self.done = False

    async def __call__(
        self,
        actual: int,
        how: str,
        tokens: tuple[int, int],
        tool_call: ToolCallCheck | None = None,
        completed: bool = False,
        cached: int = 0,
        **extra: Any,
    ) -> None:
        """``tokens`` = the (prompt, completion) tokens ``actual`` was priced from, of
        which ``cached`` prompt tokens were priced as cache reads.

        With ``tool_call``, the response-side loop check runs in the same script as the
        settle (finish.lua): one Redis round trip for both. ``completed``: the upstream
        returned a whole response (only that lets a half-open breaker's probe close it).
        """
        if self.done:
            return
        self.done = True
        details = {
            "model": self._ctx.model,
            "prompt_tokens": tokens[0],
            "completion_tokens": tokens[1],
            "estimate_micro": self._ctx.estimate_micro,
            "how": how,
        }
        if cached:
            details["cached_tokens"] = cached
        with anyio.CancelScope(shield=True):
            outcome: SettleResult | None = None
            finished: Finished | None = None
            try:
                finished = await self._scripts.finish(
                    self._reservation,
                    actual,
                    details,
                    check_tool_call=tool_call is not None,
                    tool_call=tool_call.fingerprint if tool_call else None,
                    completed=completed,
                )
                outcome = finished.settle
            except (redis.RedisError, OSError) as exc:
                if self._retries is not None:
                    # Retried in the background (settle only: the tool-call check isn't
                    # safe to repeat, so this call's tool call goes unchecked).
                    self._retries.add(self._reservation, actual, details, exc)
                else:
                    if self._metrics is not None:
                        self._metrics.settle_failures.inc()
                    log.error(
                        "settle failed: cost NOT recorded run_id=%s reservation_id=%s "
                        "actual_micro=%d how=%s",
                        self._ctx.identity.run_id,
                        self._reservation.id,
                        actual,
                        how,
                        exc_info=True,
                    )
        identity = self._ctx.identity
        if self._metrics is not None and outcome is not None:
            self._metrics.record_spend(
                identity.agent, identity.team, spend_added(outcome, actual, self._reservation)
            )
        if finished is not None and finished.breaker_opened:
            if self._metrics is not None:
                self._metrics.record_trip("loop")
            log.warning(
                "breaker opened run_id=%s reason=loop source=response_tool_calls count=%d cycle=%d",
                identity.run_id,
                finished.tool_calls,
                finished.tool_call_cycle,
            )
        if finished is not None and finished.agent_opened:
            self._agent_opened()
        if finished is not None and finished.probe is not None:
            self._probe_ended(finished.probe, finished.tool_calls)
        # DEBUG, not INFO: one line per call cost measurable CPU under load, and the
        # call_settled event in am:events already records the same facts durably.
        # A failed settle is logged at ERROR above.
        if not log.isEnabledFor(logging.DEBUG):
            return
        details = " ".join(f"{k}={v}" for k, v in extra.items())
        log.debug(
            "settled run_id=%s model=%s estimate_micro=%d actual_micro=%d how=%s reservation=%s %s",
            self._ctx.identity.run_id,
            self._ctx.model,
            self._ctx.estimate_micro,
            actual,
            how,
            outcome.value if outcome else "error",
            details,
        )

    def _agent_opened(self) -> None:
        identity = self._ctx.identity
        if self._metrics is not None:
            self._metrics.record_trip("agent")
        log.warning(
            "agent breaker opened agent=%s (this run's breaker made it: run_id=%s)",
            identity.agent,
            identity.run_id,
        )

    def _probe_ended(self, probe: ProbeResult, tool_calls: int | None) -> None:
        run_id = self._ctx.identity.run_id
        if self._metrics is not None:
            self._metrics.record_probe(probe.name.lower())
        match probe:
            case ProbeResult.REOPENED:
                if self._metrics is not None:
                    self._metrics.record_trip("loop")
                log.warning(
                    "breaker reopened run_id=%s reason=loop source=response_tool_calls "
                    "probe=1 count=%s",
                    run_id,
                    tool_calls,
                )
            case ProbeResult.CLOSED:
                log.warning("breaker closed run_id=%s how=probe", run_id)
            case ProbeResult.RELEASED:
                log.info("breaker probe failed run_id=%s (still open)", run_id)


async def _heartbeat(
    budget: BudgetClient, reservation: Reservation, interval: float, run_id: str
) -> bool:
    """Keep a streaming call's reservation from being swept while the stream is open.

    Returns True once the reservation is gone, which ends the stream.
    """
    while True:
        await asyncio.sleep(interval)
        try:
            alive = await budget.extend(reservation)
        except (redis.RedisError, OSError) as exc:
            log.warning("reservation heartbeat failed run_id=%s: %r", run_id, exc)
            continue
        if not alive:
            # Swept (e.g. Redis was unreachable for longer than the TTL), so its headroom
            # may already be used by other calls: end the stream. Settle adds the cost.
            log.warning("reservation gone mid-stream run_id=%s", run_id)
            return True


def _json_body(response: Response) -> dict[str, Any] | None:
    try:
        body = json.loads(response.body)
    except (ValueError, AttributeError):
        return None
    return body if isinstance(body, dict) else None


def _usage_from(body: dict[str, Any] | None) -> dict[str, Any] | None:
    usage = body.get("usage") if body else None
    return usage if isinstance(usage, dict) else None


async def _settle_forwarded(
    settle: _Settlement,
    ctx: CallContext,
    forwarded: proxy.Forwarded,
    check_tool_calls: bool = False,
    mask: bool = True,
) -> None:
    status = forwarded.response.status_code
    match forwarded.outcome:
        case proxy.Outcome.OK:
            body = _json_body(forwarded.response)
            usage = _usage_from(body)
            tokens = ctx.usage_tokens(usage)
            check = None
            if check_tool_calls:
                check = tool_call_check(ctx.identity, first_tool_call(body), mask)
            if tokens is None:
                log.warning("2xx without usable usage; settling the estimate")
                await settle(
                    ctx.estimate_micro,
                    "estimate:no_usage",
                    ctx.worst_case_tokens,
                    check,
                    completed=True,
                    status=status,
                )
            else:
                cached = ctx.cached_tokens(usage)
                await settle(
                    ctx.cost(*tokens, cached),
                    "usage",
                    tokens,
                    check,
                    completed=True,
                    cached=cached,
                    status=status,
                )
        case proxy.Outcome.UPSTREAM_ERROR | proxy.Outcome.UNREACHABLE:
            await settle(0, forwarded.outcome.value, (0, 0), status=status)
        case proxy.Outcome.TIMEOUT:
            # The upstream had the request and may have billed it: assume the worst case.
            await settle(
                ctx.estimate_micro, "estimate:timeout", ctx.worst_case_tokens, status=status
            )


async def handle_chat(request: Request, identity: Identity, observer: StreamHook) -> Response:
    raw = await request.body()
    try:
        body = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return proxy.openai_error(400, "Request body is not valid JSON", "invalid_request_error")
    if not isinstance(body, dict):
        return proxy.openai_error(
            400, "Request body must be a JSON object", "invalid_request_error"
        )

    cfg: Settings = request.app.state.settings
    prices: PriceTable = request.app.state.prices
    budget: BudgetClient = request.app.state.budget
    model = body.get("model")
    if not isinstance(model, str) or not model:
        return proxy.openai_error(400, "model is required", "invalid_request_error")
    streaming = bool(body.get("stream"))

    # Cap the upstream at exactly what we estimate when the client sets no limit. Reasoning
    # models reject max_tokens, so they get the newer max_completion_tokens instead.
    if body.get("max_tokens") is None and body.get("max_completion_tokens") is None:
        limit_key = (
            "max_completion_tokens"
            if any(model_matches(model, name) for name in cfg.max_completion_tokens_models)
            else "max_tokens"
        )
        body = {**body, limit_key: cfg.default_max_tokens}
        raw = b""  # body changed: must be re-serialized
    if streaming:
        try:
            body = proxy.with_include_usage(body)
        except ValueError as exc:
            return proxy.openai_error(400, str(exc), "invalid_request_error")

    try:
        est = estimate(prices, model, body, cfg.default_max_tokens, cfg.image_part_tokens)
    except UnknownModel as exc:
        # Fail closed: a call we can't price is a call we can't budget.
        return proxy.openai_error(400, str(exc), "agentmeter_unknown_model", "unknown_model")
    except EstimateError as exc:
        return proxy.openai_error(400, str(exc), "invalid_request_error")
    ctx = CallContext(identity=identity, model=model, estimate=est, prices=prices)

    # Breaker, step cap, request-loop check and budget reserve: one atomic script
    # (admit.lua). A call the breaker refuses reserves nothing.
    scripts: CallScripts = request.app.state.scripts
    mask = cfg.loop.mask_volatile
    fingerprint = (
        None if identity.loop_exempt else request_fingerprint(body.get("messages"), mask=mask)
    )
    try:
        admitted = await scripts.admit(identity, fingerprint, est.micro)
    except (redis.RedisError, OSError):
        log.exception("admission failed run_id=%s", identity.run_id)
        # Fail closed: without Redis no breaker or budget can be enforced.
        return proxy.openai_error(
            503, "Budget store unavailable", "agentmeter_budget_unavailable", "budget_unavailable"
        )
    metrics: ProxyMetrics = request.app.state.metrics
    if isinstance(admitted, GateResult):
        gate = admitted
        request.state.am_reason = gate.reason
        if gate.opened_now and gate.reason:
            metrics.record_trip(gate.reason)
        if gate.agent_opened:
            metrics.record_trip("agent")
            log.warning(
                "agent breaker opened agent=%s (this run's breaker made it: run_id=%s)",
                identity.agent,
                identity.run_id,
            )
        log.log(
            logging.WARNING if gate.opened_now else logging.INFO,
            "breaker %s run_id=%s reason=%s steps=%d repeats=%d retry_after_ms=%s",
            "opened" if gate.opened_now else "open",
            identity.run_id,
            gate.reason,
            gate.steps,
            gate.repeats,
            gate.retry_after_ms,
        )
        return breaker_open(identity, gate)
    if isinstance(admitted, Rejection):
        request.state.am_reason, request.state.am_level = "budget", admitted.level.name
        log.info(
            "budget exhausted run_id=%s level=%s spent=%d reserved=%d limit=%d estimate=%d",
            identity.run_id,
            admitted.level.name,
            admitted.spent,
            admitted.reserved,
            admitted.limit,
            admitted.estimate,
        )
        return budget_exhausted(identity, admitted)
    reserved = admitted
    if reserved.probe:
        log.warning("breaker half-open run_id=%s: this call is the probe", identity.run_id)

    settle = _Settlement(scripts, reserved, ctx, metrics, request.app.state.settle_retries)
    url = f"{cfg.upstream.rstrip('/')}/chat/completions"
    client: httpx.AsyncClient = request.app.state.http
    try:
        if not streaming:
            started = time.perf_counter()
            request.state.am_forwarded = True
            forwarded = await proxy.forward(
                client,
                url,
                raw or json.dumps(body, separators=(",", ":")).encode(),
                request.headers.items(),
                params=request.query_params,
            )
            request.state.am_upstream_seconds = time.perf_counter() - started
            await _settle_forwarded(settle, ctx, forwarded, check_tool_calls=True, mask=mask)
            return forwarded.response

        async def on_finish(result: proxy.StreamResult) -> None:
            actual, how = ctx.stream_cost(result)
            tokens = ctx.stream_tokens(result)
            # Only a complete response says what the model decided: no loop check on a cut.
            check = (
                None if result.cut else tool_call_check(identity, result.first_tool_call(), mask)
            )
            await settle(
                actual,
                how,
                tokens,
                check,
                completed=not result.cut,
                cached=ctx.cached_tokens(result.usage) if how == "usage" else 0,
                done=result.done,
                error=result.error,
            )
            await observer(ctx, result)

        started = time.perf_counter()
        request.state.am_forwarded = True
        forwarded = await proxy.forward_stream(
            client,
            url,
            body,
            request.headers.items(),
            request.query_params,
            on_finish,
            partial(count_text_tokens, model),
            keepalive=partial(
                _heartbeat, budget, reserved, cfg.reservation_heartbeat_seconds, identity.run_id
            ),
        )
        # Time to the upstream's response headers (the stream relay is not counted).
        request.state.am_upstream_seconds = time.perf_counter() - started
        if forwarded.outcome is not proxy.Outcome.STREAMING:
            await _settle_forwarded(settle, ctx, forwarded)
        return forwarded.response
    except BaseException:
        # Cancelled or crashed mid-call: we can't know the cost, so assume the worst case.
        await settle(ctx.estimate_micro, "estimate:aborted", ctx.worst_case_tokens)
        raise
