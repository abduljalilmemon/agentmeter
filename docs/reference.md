# AgentMeter reference

The full details behind the [README](../README.md): every header, error, event, metric, setting and Redis key. Start with the README if you're new.

## Headers

| Request header | Meaning |
|---|---|
| `X-AM-Run-Id` | Groups calls into one run. If missing, the proxy generates one (uuid4 hex). |
| `X-AM-Agent` | The agent name. It enforces the agent's daily budget when one is configured. |
| `X-AM-Team` | The team name. It enforces the team's monthly budget when one is configured. |
| `X-AM-Run-Budget` | The run limit in USD, e.g. `0.25`. Defaults to `budgets.default_run_usd`. The first call of a run fixes the limit, and later values are ignored. A value above `budgets.max_run_usd` is lowered to it. |
| `X-AM-Loop-Exempt` | `true` or `false` (default). `true` skips loop detection for this call, both the request fingerprint and the response tool-call streak, for legitimate polling. The step cap still applies. |

Ids and names must match `[A-Za-z0-9._:-]{1,128}`. All `X-AM-*` headers are removed before forwarding. Every response carries `X-AM-Run-Id`. The 400 for an invalid `X-AM-*` header carries it only when the client sent a valid one (another header was the bad one); no id is generated for a refused request.

## How a run is stopped

Before any money is reserved, one atomic Lua script ([app/lua/gate.lua](../app/lua/gate.lua)) checks the run's circuit breaker:

1. **Breaker OPEN:** the call is refused right away.
2. **Step cap:** every call that gets past the breaker counts as a step. Call `step_cap + 1` opens the breaker with `reason=step_cap`.
3. **Repeated request:** the last two messages are fingerprinted (sha256 of canonical JSON, with tool-call ids dropped and tool arguments re-serialized, so an agent re-sending the same tool call and the same failing result matches every turn). The `repeat_threshold`-th identical fingerprint in a run opens the breaker with `reason=loop`. Identical anywhere in the run, not only in a row, so a request cycle (A, B, A, B...) is caught too. Requests with fewer than two messages have no fingerprint.

   Values that change every turn are masked first (`loop.mask_volatile`, on by default), so a loop that carries a fresh one still repeats: UUIDs, date-times (a date with a time), Unix timestamps (10-digit seconds or 13-digit milliseconds, 2001 to 2100) and hex strings of 16+ characters with a digit. Small numbers and plain dates are kept: `page=2` after `page=1`, or another day, is progress, not a loop.

The call that opens the breaker is refused too, and a refused call reserves nothing and never reaches the upstream.

After a successful response, the response side is checked as well. The run keeps its last responses' first tool calls (name plus canonical, masked arguments). When the latest ones are the same call repeated `consecutive_tool_calls` times in a row, or a cycle of up to `loop.max_cycle` calls (A, B, A, B... or A, B, C, A, B, C...) repeated that many times, the breaker opens with `reason=loop` for the next call; the `breaker_open` event carries `count` and `cycle`. A response without a tool call breaks every cycle, and a cut stream doesn't count.

An OPEN breaker stays open until an admin resets it (see [Admin](#admin)) or the run's keys expire with its budget, unless `loop.cooldown_seconds` is set.

**Half-open.** With `loop.cooldown_seconds` above 0, a breaker opened for a loop lets one call through `cooldown_seconds` after it opened. That call is the probe:

- **While it's out**, every other call of the run is still refused.
- **It goes through every check**, so if it sends the looping request again, the breaker reopens right away and that call is refused.
- **Once its response is in**, the breaker closes, unless the response's tool call repeats the loop (the same cycle once more), which reopens it.
- **A reopened breaker** waits a fresh `cooldown_seconds`. There's no limit on how many times it reopens; the step cap still applies.
- **A probe that fails or is cut** (upstream error, timeout, client gone) shows nothing either way. The breaker stays open and the next call is the probe. So does a probe the budget refuses.
- **A probe that never reports back** (the replica crashed) blocks probing for at most `upstream_timeout_seconds`; then the next call is the probe.
- **A step-cap breaker** never goes half-open: a reset is the only way on.

The 429 for a loop breaker then carries `retry_after_seconds` and a `Retry-After` header (`x-should-retry: false` stays, so the SDKs don't retry on their own), and the run report shows `"state": "half_open"` while a probe is out. Each probe that ends is counted in `am_breaker_probes_total`.

**Agent breaker.** With `loop.agent_breaker.runs` above 0, a whole agent is stopped when that many of its runs (distinct run ids, with the same `X-AM-Agent`) have had their breaker opened within `loop.agent_breaker.window_seconds`. That's the sign of a problem every run shares, such as a bad deploy or a tool that's down. Then:

- **Every call of the agent is refused** for `loop.agent_breaker.open_seconds`, new runs included, with `reason: "agent"` and `level: "agent"` (see [Errors](#errors)). Refused calls aren't steps and reserve nothing.
- **It closes by itself** after `open_seconds`, or earlier with `POST /admin/agents/{agent}/reset`. Runs whose own breaker is open stay stopped.
- **What counts:** any run breaker opening, for a loop or the step cap. A run counts once in the window however often its breaker reopens, so one stubborn run can't stop its agent. Runs without `X-AM-Agent` are never counted, and other agents carry on.
- **The opening** is a `breaker_open` event with `level: agent`, posted as an alert, and counted in `am_breaker_trips_total{reason="agent"}`.

The threshold can be set per agent (`loop.agents.<name>.agent_breaker_runs`, where `0` turns it off for that agent).

## How a call is budgeted

1. **Estimate the worst case:**
   - Input: prompt tokens, counted with tiktoken. Images use the model's `image` formula (below) when its price has one, else the flat `image_part_tokens`.
   - Output: `max_completion_tokens`, else `max_tokens`, else `default_max_tokens`, multiplied by `n`.
   - If the client sets no limit, the proxy injects `max_tokens = default_max_tokens`, so the upstream can't exceed the estimate. Models listed in `max_completion_tokens_models` (OpenAI's reasoning models, which reject `max_tokens`) get `max_completion_tokens` instead.
2. **Reserve:** one Lua script checks `spent + reserved + estimate <= limit` at every level (run, agent, team, global) and reserves only if all of them pass.

**Limits the caller can't raise.** Every limit above but the global one comes from the caller's headers: a run's budget is what `X-AM-Run-Budget` says, and a call without `X-AM-Agent` or `X-AM-Team` has no agent or team budget. That is enough to catch a buggy agent that keeps its run id, but not one that asks for a huge budget or starts a new run for every call. Two settings close that, both off by default:

- `budgets.max_run_usd`: the most a run can get. A larger `X-AM-Run-Budget` is lowered to it, and the 429 then shows the capped `limit_usd`. `default_run_usd` must not be above it.
- `budgets.global_daily_usd`: one budget per UTC day (`am:b:global:{YYYYMMDD}`) that every call counts against, whatever its headers. It's the operator's ceiling for everything going through AgentMeter, so the refusal has `level: global`. It fires threshold alerts like the other levels, and the admin console shows it under Budgets.
3. **Forward** to the upstream. Streaming is supported, with `stream_options.include_usage` injected.
4. **Settle:** release the reservation and add the actual cost from `usage`:
   - **Upstream error or connection failure:** settles 0.
   - **Read timeout:** settles the full estimate, because the provider may have billed it.
   - **Cut stream:** settles the estimated input plus a tiktoken count of the streamed output.
   - **Client disconnects mid-stream before usage arrives:** settles the full estimate, because the upstream may have kept generating tokens the proxy never saw.
   - **The settle itself fails** (Redis unreachable): it is retried in the background, with backoff, for up to half of `reservation_ttl_seconds` (see [Known limitations](#known-limitations)).
5. **Reclaim:** a sweeper on every replica reclaims reservations whose calls never settled (a crash, a killed replica, or Redis unreachable for longer than `reservation_ttl_seconds`). The upstream may well have billed such a call, so by default (`sweep_charges_estimate`) its estimate is charged: `spent` goes up by the estimate at every level, its alert thresholds are checked, the run report counts the call, and a `call_settled` event with `how: estimate:swept` records it. If the call's real settle still arrives later (a retried settle, or a stream that outlived its reservation), it corrects `spent` from the estimate to the actual cost, so the call is counted once. A live stream sends a heartbeat that keeps its reservation from being swept, however long it runs.

Money is stored as integer micro-USD everywhere, and costs round up, never down.

## Errors

Errors use OpenAI's error shape, so SDKs raise their usual exception types.

**429 Budget exhausted.** No request was sent upstream. The response sets `x-should-retry: false`, so the OpenAI SDKs don't retry it.

```json
{"error": {
  "type": "agentmeter_breaker_open", "reason": "budget", "level": "run",
  "run_id": "ticket-4711", "spent_usd": 0.000098, "reserved_usd": 0.0,
  "limit_usd": 0.0007, "estimate_usd": 0.000616,
  "message": "run budget exhausted: ...", "param": null, "code": "budget_exhausted"}}
```

`level` is `run`, `agent`, `team` or `global`. The `*_usd` values are floats for display only.

**429 Breaker open** (loop or step cap). No request was sent upstream, and `x-should-retry: false` is set:

```json
{"error": {
  "type": "agentmeter_breaker_open", "reason": "loop", "run_id": "ticket-4711",
  "spent_usd": 0.000042, "steps": 4, "retry_after_seconds": null,
  "message": "Circuit breaker open for run ticket-4711: ...", "param": null, "code": "loop_detected"}}
```

`reason` is `loop` (code `loop_detected`), `step_cap` (code `step_cap_reached`) or `agent` (code `agent_breaker_open`: the [agent breaker](#how-a-run-is-stopped) is open, and `retry_after_seconds` is when it closes). `level` is `run`, or `agent` for the agent breaker. `spent_usd` is formatted as in the budget 429. `retry_after_seconds` is when the breaker lets a probe call through (see [half-open](#how-a-run-is-stopped)), also sent as a `Retry-After` header. It's `null`, with no header, when only an admin reset helps: a step-cap breaker, or `loop.cooldown_seconds: 0`.

**400 Bad request:**

```json
{"error": {"type": "agentmeter_unknown_model", "code": "unknown_model", "message": "No price configured for model 'x'", "param": null}}
{"error": {"type": "invalid_request_error", "code": "invalid_header", "message": "X-AM-Run-Budget: ...", "param": null}}
```

An unknown model fails closed: a call that can't be priced can't be budgeted. An `invalid_header` 400 is logged at INFO with the header and the run id (`refused bad header=X-AM-Run-Budget run_id=ticket-4711: ...`, or `run_id=-` when there's none or it's the bad header). Invalid JSON, a missing `model` or a malformed `max_tokens` also return `invalid_request_error`.

**502 / 504 Upstream failure:**

```json
{"error": {"type": "upstream_error", "code": "upstream_error", "message": "Upstream unreachable: ConnectError", "param": null}}
{"error": {"type": "upstream_error", "code": "upstream_connect_timeout", "message": "Upstream connect timed out", "param": null}}
{"error": {"type": "upstream_error", "code": "upstream_timeout", "message": "Upstream timed out", "param": null}}
```

The first two are 502 (the upstream was never reached). The last is 504 (no response before `upstream_timeout_seconds`). When the upstream itself answers 4xx or 5xx, its status and body are passed through unchanged.

**503 Budget store unavailable:** Redis is down, or didn't answer within `redis_timeout_seconds` (1 s), so no budget can be enforced and the call is refused (`type: agentmeter_budget_unavailable`). `/healthz` returns 503 at the same time.

**Cut streams:** if the upstream drops a stream, or ends it without `data: [DONE]`, the proxy finishes the stream with this event, and the OpenAI SDK raises `APIError`:

```
data: {"error": {"type": "agentmeter_upstream_cut", "code": "upstream_cut", "message": "...", "param": null}}
```

`code` is `upstream_cut`, `upstream_timeout` or `upstream_incomplete`. A stream whose budget reservation was lost ends the same way with `type: agentmeter_reservation_lost` (see the limitations).

## Events and alerts

Every state change worth knowing about is written to one Redis Stream, `am:events`, from inside the Lua script that makes the change. So an event exists exactly when the change happened, and a duplicate settle writes nothing.

| `type` | Written by | Fields |
|---|---|---|
| `call_settled` | `settle.lua`, once per call | `run`, `agent`, `team`, `model`, `prompt_tokens`, `completion_tokens`, `cached_tokens` (only when the provider reported cache reads), `cost_micro`, `estimate_micro`, `how` (`usage`, `tiktoken`, `estimate:*`, ...), `reservation`, `reservation_state` (`released`, `gone`, or `swept`). `cost_micro` is what the event added to `spent`, so the events of a run add up to its `spent`: a sweep's event has the estimate (`how: estimate:swept`), and a settle after it has the correction (actual − estimate, negative when the call cost less) with `actual_micro` and `swept_micro`. |
| `threshold_crossed` | `settle.lua`, `sweep.lua` | `level` (`run`, `agent`, `team`, `global`), `key`, `threshold_bp`, `spent`, `limit`, and the `run`, `agent`, `team` of the call that crossed it |
| `threshold_committed` | `reserve.lua` | The early warning (`alerts.committed_thresholds`): like `threshold_crossed`, with `committed` (spent plus money held by calls in progress) instead of `spent`. |
| `breaker_open` | `gate.lua`, `toolcall.lua`, `probe.lua` | `run`, `agent`, `team`, `reason`, `source`, `spent`, and `steps` (request repeats or step cap: the run's step count) or `count` and `cycle` (response side: repetitions of a tool-call cycle). `probe: 1` when a half-open probe reopened it. |
| `breaker_closed` | `probe.lua` | `run`, `agent`, `team`, `how` (`probe`), `spent`: a half-open probe closed the breaker. Not posted as an alert. |
| `admin_action` | `reset.lua`, `agentreset.lua`, `replay-dead` | Written to its own stream, `am:audit`, not `am:events` (see [Admin](#admin)): `action` (`run_reset`, `agent_reset`, `alerts_replayed`), the target (`run` or `agent`), the state before (`breaker_was` and `steps_was` or `runs_was`; for a replay the `replayed` and `failed` dead-letter ids and `remaining`), and who: `via` (`http` or `cli`), `operator` (whose token it was, or the `--operator` of a replay), `token` (`current` or `previous`) and `client` (the caller's address, or the host the command ran on). Not posted as an alert. |
| `admin_denied` | the proxy | In `am:audit`: a read-only operator (`scope: read`) asked for a reset and got 403. `action` (`run_reset`, `agent_reset`), the target (`run` or `agent`) and the same who-fields as `admin_action`. Nothing was changed. Not posted as an alert. |

All values are strings: money in integer micro-USD, thresholds in integer basis points. The stream is capped with `XADD MAXLEN ~ events.stream_maxlen`.

`call_settled` is the per-call record. The proxy's own `settled run_id=...` log line carries the same facts and is logged at DEBUG, as is the per-stream `stream result run_id=...` line, so neither appears at the default `log_level` of INFO (writing one line per call cost measurable CPU under load). Set `log_level: DEBUG` (or `AGENTMETER_LOG_LEVEL=DEBUG`) to see them. A settle that fails is logged at WARNING and retried in the background; one that is given up on is logged at ERROR.

**Thresholds fire once.** After a settle adds its cost, the script checks every level the call touched against every threshold: `spent * 10000 >= limit * threshold_bp`, measured on `spent`, not `spent + reserved`. The check uses integers only and stays exact for any limit below 2^53 µUSD. A crossing is written only if `SET NX` on its flag (`am:alert:run:{id}:5000`, `am:alert:agent:{name}:{day}:7500`, ...) succeeds, so each (level, threshold) fires exactly once, however many replicas settle at the same moment. A flag expires with its budget key: the run TTL, or the end of the agent's day or team's month plus grace. A single call that jumps from 40% to 95% fires 50, 75 and 90 together.

**Early warning.** `alerts.committed_thresholds` (off by default) are checked when a call is admitted, on `spent + reserved` after its reservation: the money already spent plus what the calls in progress may spend. So a burst of large calls warns before they finish, not after. Each fires once per level, like the spent thresholds, with its own flags (`am:alert:committed:run:{id}:5000`, ...); a reservation that is refused warns nothing. Money released when calls cost less than their estimate doesn't re-arm a warning.

**The alert worker** ([worker/alerts.py](../worker/alerts.py), the `worker` service in compose, or `python -m worker.alerts`) reads the stream in the consumer group `am:alerts`:

- `threshold_crossed`, `threshold_committed` and `breaker_open` are posted as Slack-compatible JSON, `{"text": "..."}`, to `alerts.webhook_url`. Other events are acknowledged without a post.
- An entry is acknowledged (`XACK`) only after the webhook answers 2xx. A failed post stays pending and is retried once it has been idle for `alerts.retry_idle_seconds`, by this worker or any other (`XAUTOCLAIM`). Delivery is at least once.
- Without a `webhook_url`, alerts are logged at WARNING and acknowledged.
- An alert delivered more than `alerts.max_attempts` times (default 10) is logged at ERROR, copied to the `am:alerts:dead` stream (with `event_id` and `attempts`) and acknowledged, so a poison alert stops being retried.
- Once the cause is fixed (a wrong webhook URL, a revoked Slack hook), replay them: `python -m worker.alerts list-dead` prints the oldest (`--limit`, default 100), and `python -m worker.alerts replay-dead` posts them to the webhook again, oldest first, or only those given with `--id <am:alerts:dead id>` (repeatable). The text ends with `(replayed)` and keeps the original `(event <id>)`. Each one is deleted from `am:alerts:dead` only after a 2xx; a failed one stays for the next replay, and the command exits 1. With compose: `docker compose run --rm worker python -m worker.alerts replay-dead`. Run one replay at a time, as two at once can post an alert twice. The admin console lists them too (read-only, `GET /admin/alerts/dead`, see [Admin](#admin)); replaying stays a worker command, because only the worker posts to the webhook.
- Each post ends with `(event <stream id>)`, so a repeated delivery can be recognized as the same alert.
- **Signed posts.** With `alerts.webhook_secret` set (`ALERT_WEBHOOK_SECRET` in compose), every post, replays included, carries `X-AgentMeter-Timestamp` (Unix seconds) and `X-AgentMeter-Signature: v1=<hex>`, the HMAC-SHA256 of `<timestamp>.<raw body>` with the secret. A receiver recomputes it over the raw body before parsing the JSON, compares in constant time and rejects timestamps more than 5 minutes from its own clock, so a captured post can't be sent again later. `verify()` in [worker/webhook.py](../worker/webhook.py) does exactly that and has no dependencies beyond the standard library. Each retry is signed again with a new timestamp. A Slack incoming webhook doesn't check them; they're for a receiver of your own.
- The group is created on first start from the beginning of the stream, so alerts written before the worker ever ran are still delivered.
- Redis being unreachable, at startup or later, is logged (`worker loop error`) and retried every second; the worker doesn't exit. If the group disappears (the stream deleted, a `FLUSHDB`), it's recreated just after the newest entry this worker had seen, so alerts written since are delivered and older ones aren't posted again. Alerts that were pending in the lost group are lost (logged at WARNING).
- In compose, every service but the fake upstream has `restart: unless-stopped`, so a process that does exit comes back.
- **Healthchecks.** `docker compose ps` shows the proxy and the worker as `healthy` or `unhealthy`. Both run `python -m app.healthcheck` ([app/healthcheck.py](../app/healthcheck.py)) every 15 s. For the proxy, it checks that `/healthz` answers 200, so Redis can be reached. For the worker, it checks that its loop has finished a pass against Redis in the last 60 s (`am_worker_last_loop_timestamp_seconds`, read from its own `/metrics`, with `metrics_token` when set). The process answering isn't enough, because a worker that can't reach Redis still serves `/metrics`. Three failures in a row mark a service `unhealthy`. Docker doesn't restart an unhealthy container (the restart policy covers only exits); the status is there for you and for whatever watches the containers. Run by hand: `docker compose exec worker python -m app.healthcheck worker` prints the reason.

Example post:

```
:warning: AgentMeter: run budget `run:ticket-4711` crossed 75%: spent $0.000056 of $0.00007 (last call: run `ticket-4711`) (event 1795649434478-0)
```

## Observability

### Metrics

Every proxy replica serves `GET /metrics`. It's open by default, as Prometheus scrapes without credentials; set `metrics_token` to require `Authorization: Bearer <metrics_token>` (the admin token works too), and give Prometheus the token with `authorization: {credentials_file: ...}` in its scrape config. The alert worker serves its own on port `worker_metrics_port` (9101), under the same rule: give the worker the same `metrics_token` (and the admin tokens, which it accepts too) and the same token goes in both scrape jobs. It refuses expired tokens alike, but counts nothing in the `am_auth_*` metrics, which are the proxy's. `docker compose up` also starts Prometheus on [localhost:9090](http://localhost:9090), scraping the proxy and the worker ([deploy/prometheus.yml](../deploy/prometheus.yml)). Compose passes `AGENTMETER_METRICS_TOKEN` to both. To turn the token on there:

1. Put the token in `deploy/secrets/metrics_token` (git ignores everything in that folder): `printf %s "$AGENTMETER_METRICS_TOKEN" > deploy/secrets/metrics_token`.
2. Uncomment the `authorization` lines of both jobs in `deploy/prometheus.yml`.
3. `AGENTMETER_METRICS_TOKEN=... docker compose up -d`. Without step 2, both targets show as down with a 401. Without the file, they're down with `unable to read file /etc/prometheus/secrets/metrics_token: ... no such file or directory`.

Compose mounts the whole `deploy/secrets` folder rather than the token file: Docker creates a missing bind-mounted file as an empty directory (Docker Desktop does so even with `create_host_path: false`), and Prometheus would then fail on a directory with no clear reason.

![The three plan metrics in Prometheus after the scripted loop agent ran](prometheus.png)

| Metric | Type | Labels | Definition |
|---|---|---|---|
| `am_spend_usd_total` | counter | `agent`, `team` | USD settled (the actual cost of each call), added when the call settles. |
| `am_breaker_trips_total` | counter | `reason` (`loop`, `step_cap`) | Breaker openings, counted once when a breaker opens, not for each call it then refuses. A probe that reopens it counts again. |
| `am_breaker_probes_total` | counter | `result` (`closed`, `reopened`, `released`, `stale`) | Half-open probe calls that ended. `released`: the probe failed or was cut. `stale`: the breaker had moved on (reset, or a newer probe after this one's lease ran out). |
| `am_proxy_overhead_seconds` | histogram | `outcome` (`forwarded`, `refused`) | Time spent in the proxy with the upstream excluded (see below). |
| `am_requests_total` | counter | `status`, `reason`, `level` | `/v1/chat/completions` responses. For a 429, `reason` is `budget`, `loop` or `step_cap`, and `level` is `run`, `agent`, `team` or `global` for budget refusals. |
| `am_settle_failures_total` | counter | none | Settles given up on after their retries (Redis unreachable for too long, a full retry queue, or a shutdown): that call's cost was not recorded. |
| `am_settles_pending` | gauge | none | Failed settles waiting for a retry. |
| `am_auth_previous_token_total` | counter | `scope` (`admin`, `metrics`) | Requests authorized with a token being rotated out (`admin_token_previous`, `metrics_token_previous`). When it stops growing, every client has the new token. |
| `am_redis_clock_offset_seconds` | gauge | none | The Redis server's clock minus this replica's, last measured. Budget days and months follow the Redis clock; a large value means this host's clock is off. |
| `am_auth_expired_token_total` | counter | `scope` (`admin`, `metrics`) | Requests refused because their token had expired (`expires`, `previous_expires`, or a `*_token_expires` setting). |
| `am_auth_token_expiry_timestamp_seconds` | gauge | `operator`, `token` (`current`, `previous`) | When each operator token with an expiry stops working (unix seconds). Alert on `am_auth_token_expiry_timestamp_seconds - time() < 7 * 86400`. |
| `am_alerts_delivered_total` | counter | none | Worker: alerts the webhook accepted (2xx). |
| `am_alerts_dead_total` | counter | none | Worker: alerts dead-lettered after `alerts.max_attempts`. |
| `am_worker_last_loop_timestamp_seconds` | gauge | none | Worker: when its loop last finished a pass against Redis (unix seconds); at least every 5 s while Redis answers, and frozen while the loop fails. `0` until the first pass. |
| `am_alerts_pending` | gauge | none | Worker: alerts the group has read but not acknowledged, i.e. posts that keep failing (until retried or dead-lettered). The same for every worker of the group: use `max()`. |
| `am_alerts_lag` | gauge | none | Worker: `am:events` entries the group hasn't read yet. `NaN` when Redis can't tell (entries deleted or trimmed before being read). Use `max()`. |

**Worker health.** [deploy/alert_rules.yml](../deploy/alert_rules.yml), loaded by the compose Prometheus, has example rules: `AgentMeterWorkerDown` (the worker can't be scraped for 2 minutes), `AgentMeterWorkerStalled` (`time() - am_worker_last_loop_timestamp_seconds > 60` for a minute: Redis unreachable, or the loop stuck), `AgentMeterAlertsFailing` (alerts pending for 10 minutes: the webhook keeps refusing them) and `AgentMeterAlertsBehind` (more than 1000 unread events for 5 minutes). Tune the thresholds to your traffic. Prometheus only evaluates them (see Alerts in its UI); sending them anywhere needs an Alertmanager, which compose doesn't run.

**`am_proxy_overhead_seconds`** is the wall time from when the proxy has received the whole request body until it has a response to return, minus the time spent waiting for the upstream:

- **Request upload:** the time the client takes to send its body is not counted, so a slow client or network doesn't look like proxy overhead.

- **Plain call:** the upstream time is the whole upstream request, from sending it to its last body byte.
- **Stream:** the upstream time is the time to the upstream's response headers. Relaying the stream afterwards is not counted.
- **`outcome`:** `forwarded` when the proxy sent the call upstream, whatever the upstream then answered (including a connection failure). `refused` when it answered without contacting the upstream (400, 429, 503); those calls count entirely as overhead. The benchmark reads `outcome="forwarded"`.
- **The settle after a stream ends** is not included, because the client already has every byte by then.

Useful queries: `histogram_quantile(0.95, sum by (le) (rate(am_proxy_overhead_seconds_bucket[5m])))` for p95 overhead, `sum by (agent) (rate(am_spend_usd_total[1h])) * 3600` for spend per hour by agent.

Labels are bounded on purpose: `agent` and `team` (empty when the header is absent), never `run_id`, which would create a new series for every run. Per-run numbers come from the report below. The counters are floats at the export edge only: budgets stay integer micro-USD, and `am_spend_usd_total` is the micro-USD total divided by 10^6.

### Run report

```bash
curl localhost:8080/runs/ticket-4711 -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
```

```json
{"run_id": "ticket-4711", "agent": "support-bot", "team": "platform",
 "calls": 3, "steps": 3, "tokens": {"prompt": 30, "completion": 60, "total": 90, "cached": 0},
 "cost_usd": 4.2e-05, "cost_micro": 42, "estimate_usd": 0.001904, "estimate_micro": 1904,
 "limit_usd": 0.5, "limit_micro": 500000, "spent_usd": 4.2e-05, "spent_micro": 42,
 "reserved_usd": 0.0, "reserved_micro": 0,
 "breaker": {"state": "open", "reason": "loop", "source": "response_tool_calls", "steps": null, "opened_ms": 1795657058732, "probe_ms": null},
 "breaker_events": [{"event": "open", "reason": "loop", "source": "response_tool_calls", "count": 3, "at_ms": 1795657058732}]}
```

This is real output from the compose smoke test: the scripted broken-tool agent, stopped on call 4.

- **Totals:** kept in Redis by the Lua scripts, not by scanning the event stream. Each settle adds to `am:run:{id}:stats` (`calls`, `prompt_tokens`, `completion_tokens`, `cached_tokens`, `cost_micro`, `estimate_micro`).
- **Breaker events:** each breaker opening appends an event to `am:run:{id}:breaker`, which keeps the last 20. An admin reset appends a `reset` event.
- **Expiry:** both keys expire with the run's budget key.
- **Fields:**
  - `calls` counts settled calls, including those that settled at 0 after an upstream error. `steps` counts every call that got past the breaker.
  - The `*_usd` values are floats for display, formatted as in the 429 bodies. The `*_micro` values are exact.
  - `breaker.steps` is only set when the request side or the step cap opened the breaker. It stays `null` when the response side opened it; that event carries `count` (identical tool calls in a row) instead of `steps`.
- **Access:** the same rules as the reset endpoint. 404 when no `admin_token` is configured, 401 for a missing or wrong bearer token, 400 for an invalid id, and 404 for a run Redis knows nothing about.

#### Run report page

Open `http://localhost:8080/runs/<run id>/view` in a browser for the same report as a page: spend against the limit (with the amount reserved by calls in flight), calls, steps, tokens, the breaker state and its history, and a button to reset an open breaker.

![Run report page for a run stopped by the loop breaker](run-report.png)

- **Sign-in:** a browser can't send a bearer header from the address bar, so the page itself holds no run data. It asks for the `admin_token`, keeps it in that tab's `sessionStorage`, and calls `GET /runs/{id}` (and the reset endpoint) with it as a bearer header. The token never appears in a URL. "Forget token" removes it.
- **Access:** 404 when no `admin_token` is configured, like the other admin routes, and 400 for an invalid id.
- **Refresh:** a Refresh button and an auto-refresh switch (every 10 s, paused while the tab is hidden; every card is reloaded, and audit entries loaded with "Load older" stay, up to 1,000).
- **Locked down:** one static file ([app/static/run_report.html](../app/static/run_report.html)) with no external resources. A Content-Security-Policy allows only its own inline script and style (by hash), and `connect-src 'self'`. Responses are `no-store` and can't be framed. Money is formatted from the `*_micro` integers, never from floats.
- A 403 on Reset (a read-only token) is shown as such. The header links to the admin console.

#### Admin console

Open `http://localhost:8080/admin/console` for the admin side as a page:

![Admin console with one stopped agent and the audit trail](admin-console.png)

- **Budgets:** each agent in `budgets.agents` with its spend today against its daily limit, and each team in `budgets.teams` with its spend this month against its monthly limit, as bars (amber from 90%, red at the limit; money held by calls in flight striped). Days and months are UTC, as the budgets count them.
- **Recent runs:** runs by their latest call, 50 at a time with "Load more", all or one agent's (the filter lists the agents above): each links to its report and shows its agent, spend against its limit, calls, breaker (with why it opened, or "agent stopped" while its agent's breaker is open) and when it last made a call. Runs refused on every call are listed too.
- **Agents:** every agent in the config (`budgets.agents` and `loop.agents`) with its breaker: `open` (how many runs stopped it, when it opened, when it closes by itself, and a Reset button), `closed` (with how many stopped runs open it), or `off` (the agent breaker is off for that agent). An agent that's only named in `X-AM-Agent` headers can be looked up by name; looked-up agents stay listed in that tab.
- **Dead-lettered alerts:** shown only while `am:alerts:dead` has any, newest first, 50 at a time with "Load more": when each was dead-lettered, its kind, its text and how many deliveries failed, with the `replay-dead` command to run once the webhook works.
- **Audit trail:** `GET /admin/audit`, newest first, 50 at a time with "Load older", filtered by operator and action if you like: when, which operator (and whether with their old token), what was done or refused, to which run (linked to its report) or agent, and what it looked like before.
- **Open a run:** goes to `/runs/<run id>/view`.
- **Who you are:** the header shows the operator the token belongs to. A read-only token (`scope: read`) gets no Reset buttons, and a token that expires within 7 days shows a warning. An expired token is sent back to sign-in with "has expired".
- Signs in, refreshes (every 10 s) and is locked down like the run report page; both pages share the token in the tab, so following a link from one to the other doesn't ask again. 404 when no admin token is configured. One static file: [app/static/admin_console.html](../app/static/admin_console.html).

## Admin

```bash
curl -X POST localhost:8080/admin/runs/ticket-4711/reset -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
# {"run_id": "ticket-4711", "reset": true, "breaker_was": {"reason": "loop", ...}, "steps_was": 4}
```

The reset closes the run's breaker and clears its step count, request fingerprints and tool-call streak. It never touches money: `spent`, `reserved` and the limit stay as they are, so a run whose budget is exhausted is still refused with `reason=budget`.

The endpoint is enabled only when `admin_token` is set (for example with `AGENTMETER_ADMIN_TOKEN`). Without one it returns 404. A missing or wrong bearer token gives 401.

**Audit trail.** Every admin action (a run reset, an agent reset, a dead-letter replay) writes an `admin_action` event to its own stream, `am:audit`, in the same atomic step as the change: what was done, to which run or agent, what it looked like before, who asked (the `operator` whose token it was), which of their tokens (`current`, or `previous` during a rotation) and the client address. Reads, and requests refused for a wrong token, write nothing; a reset refused to a read-only operator writes an `admin_denied` event. Traffic never pushes it out: it has its own cap, `events.audit_maxlen` (100,000 entries; `0` keeps everything). Read it newest first:

```bash
curl "localhost:8080/admin/audit?count=50" -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
# {"entries": [{"id": "1765700000000-0", "type": "admin_action", "action": "run_reset", "run": "ticket-4711",
#   "breaker_was": "loop", "steps_was": "4", "via": "http", "operator": "alice", "token": "current", "client": "10.0.0.7"}, ...],
#  "total": 132, "next": "1765699000000-0"}
```

`count` is 1 to 1000 (default 100). For the next page, pass `next` as `before`; `next` is `null` when there's nothing older. `operator=alice` and `action=run_reset` (or `agent_reset`, `alerts_replayed`) keep only matching entries, refused attempts included; `total` is still the size of the whole trail. A stream can't be filtered inside Redis, so a filtered read looks through at most 10,000 entries per request: it can return fewer than `count` with a `next` to carry on from.

**Dead-lettered alerts.** `GET /admin/alerts/dead` lists `am:alerts:dead` newest first, for any admin token (read-only included). Each entry has its stored fields (the alert, `event_id` and `attempts`) and `text`, what `replay-dead` would post without `(replayed)`. `count` is 1 to 1000 (default 50); paging works as for the audit trail (`next` as `before`). Reading doesn't replay or change anything and isn't audited.

```bash
curl "localhost:8080/admin/alerts/dead?count=20" -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
# {"entries": [{"id": "1765700000000-0", "type": "breaker_open", "run": "ticket-4711", ..., "event_id": "1765690000000-3",
#   "attempts": "10", "text": ":no_entry: AgentMeter: circuit breaker OPEN for run `ticket-4711`: ... (event 1765690000000-3)"}],
#  "total": 1, "next": null}
```

**Operators.** Give each person or system its own token with `admin_tokens`, so the trail says who acted:

```yaml
admin_tokens:
  alice: ${ALICE_TOKEN}
  deploy-bot: {token: ${DEPLOY_TOKEN}, previous: ${DEPLOY_TOKEN_OLD}}
```

Each is a name (letters, digits, `.`, `_`, `-`; up to 64) and a token, or `{token, previous}` while that token is being rotated. An entry whose token is empty is ignored, so an unset variable disables that operator. Every token must be different. `admin_token` still works and is recorded as the operator `admin`. Any operator token also opens `/metrics`. From the environment: `AGENTMETER_ADMIN_TOKENS__ALICE=...`, or `AGENTMETER_ADMIN_TOKENS__ALICE__TOKEN`, `__PREVIOUS`, `__SCOPE`, `__EXPIRES` and `__PREVIOUS_EXPIRES`.

**Read-only operators.** `scope: read` in an operator's entry (`{token: ${DASH_TOKEN}, scope: read}`) lets that token read run reports, agent breakers, `GET /admin/audit` and `/metrics`, but not reset anything: a reset answers 403 and is recorded as `admin_denied`. The default scope is `admin` (read and act), and `admin_token` is always `admin`.

**Expiry.** `expires` in an operator's entry, and `previous_expires` for the token being rotated out, stop that token working from then on: it gets 401 with `"detail": "Token expired"` and counts in `am_auth_expired_token_total`. A date (`expires: 2027-01-31`) means 00:00 UTC on that day, so the token works through 2027-01-30; a time without a zone is UTC. Each expiry is exported as `am_auth_token_expiry_timestamp_seconds{operator,token}`, and at startup the proxy logs a warning for every token that has expired or expires within 7 days. With `metrics_token` set, the worker does the same at startup for the tokens its `/metrics` accepts (the metrics tokens and the admin tokens); it exports no expiry gauge, as the proxy's covers the same tokens. The single tokens expire the same way with `admin_token_expires`, `admin_token_previous_expires`, `metrics_token_expires` and `metrics_token_previous_expires` (for example `AGENTMETER_ADMIN_TOKEN_EXPIRES=2027-01-31`); in the gauge they are the operators `admin` and `metrics`, so neither name can be used in `admin_tokens` while that token is set.

```yaml
admin_tokens:
  contractor: {token: ${CONTRACTOR_TOKEN}, scope: read, expires: 2027-03-01}
```

The client address is the TCP peer, so behind a load balancer it's the balancer's address.

### Rotating a token

1. Set the new token as `admin_token` and the old one as `admin_token_previous` (`AGENTMETER_ADMIN_TOKEN`, `AGENTMETER_ADMIN_TOKEN_PREVIOUS`), and restart the replicas. Both tokens work.
2. Give clients the new token. `am_auth_previous_token_total{scope="admin"}` counts requests that still use the old one.
3. Once it stops growing, remove `admin_token_previous` and restart again. The old token now gets 401.

An operator rotates the same way with `previous` in their `admin_tokens` entry; the trail shows `token: previous` for requests that still use the old one. `metrics_token` rotates with `metrics_token_previous` (`scope="metrics"`).

The agent breaker has its own pair, with the same access rules:

```bash
curl localhost:8080/agents/support-bot/breaker -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
# {"agent": "support-bot", "state": "open", "breaker": {"reason": "runs_stopped", "runs": 5, "opened_ms": ..., "last_run": "r7", "closes_in_ms": 812000}}
curl -X POST localhost:8080/admin/agents/support-bot/reset -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"
# {"agent": "support-bot", "reset": true, "breaker_was": {...}, "runs_was": 5}
```

The agent reset closes the agent's breaker and forgets its counted runs. Each run's own breaker is left as it is.

Four reads for the admin console, with the same access rules (read-only tokens included):

```bash
curl localhost:8080/admin/whoami -H "Authorization: Bearer $TOKEN"
# {"operator": "alice", "token": "current", "scope": "admin", "expires": "2027-03-01T00:00:00+00:00"}
curl localhost:8080/admin/agents -H "Authorization: Bearer $TOKEN"
# {"agents": [{"agent": "support-bot", "state": "closed", "breaker": null, "runs_to_open": 3}, ...]}
```

```bash
curl localhost:8080/admin/budgets -H "Authorization: Bearer $TOKEN"
# {"day": "2026-12-15", "month": "2026-12",
#  "agents": [{"agent": "support-bot", "limit_micro": 5000000, "spent_micro": 1234567, "reserved_micro": 120000}, ...],
#  "teams": [{"team": "platform", "limit_micro": 100000000, "spent_micro": 41250000, "reserved_micro": 120000}]}
```

```bash
curl "localhost:8080/admin/runs?count=50&agent=support-bot" -H "Authorization: Bearer $TOKEN"
# {"runs": [{"run_id": "ticket-4790", "last_call_ms": 1765760000000, "agent": "support-bot", "team": "platform",
#   "calls": 3, "steps": 3, "limit_micro": 500000, "spent_micro": 18420, "reserved_micro": 0,
#   "breaker": {"state": "closed", "reason": null, "agent_open": false}}, ...],
#  "next": "1765759000000:ticket-4781"}
```

`/admin/runs` lists runs newest first by their last call (`count` 1 to 200, default 50; `agent` for one agent's). For the next page pass `next` as `before` (`null`: no older runs); a run that makes a call in the meantime moves to the top, so later pages don't list it. Every call records its run in `am:runs` (and `am:runs:agent:{agent}`) in `admit.lua`, before the breaker check, so stopped runs are listed. Each index keeps the newest 1,000 runs and drops runs past `run_ttl_seconds`; a listed run whose data has expired is left out. The breaker's `state` is the run's own (`closed`, `open` or `half_open`); `agent_open` is true while the run's agent breaker is open, which refuses every call of the run whatever its own state. `/admin/budgets` reads the current UTC day's and month's keys; the limit is the configured one, and a name with no call yet in the period shows 0. `/admin/agents` lists the configured agents (`budgets.agents` and `loop.agents`), sorted, with the agent breaker as `GET /agents/{agent}/breaker` returns it and `runs_to_open`, the number of stopped runs that open it for that agent (0: off).

## Configuration

AgentMeter reads `agentmeter.yaml` (path from `AGENTMETER_CONFIG`). Money is written in USD and stored as integer micro-USD; amounts finer than 1 µUSD are rejected.

```yaml
upstream: https://api.openai.com/v1
default_max_tokens: 1024
pricing:            # USD per 1M tokens (the shipped file lists 31 models)
  gpt-5.4: {input: 2.50, cached_input: 0.25, output: 15.00}
  gpt-4o-mini: {input: 0.15, cached_input: 0.075, output: 0.60}
  gemini-3-flash-preview: {input: 0.50, cached_input: 0.05, output: 3.00}
budgets:
  default_run_usd: 0.50
  max_run_usd: 5          # X-AM-Run-Budget can't ask for more
  global_daily_usd: 100   # every call, per UTC day, whatever its headers
  agents:
    support-bot: {daily_usd: 20}
  teams:
    platform: {monthly_usd: 500}
loop:
  repeat_threshold: 3
  step_cap: 50
  consecutive_tool_calls: 3
  max_cycle: 3
  cooldown_seconds: 0  # > 0: a loop breaker lets one probe call through after this long
  agents:            # per-agent overrides (X-AM-Agent), e.g. for a legitimate poller
    status-poller: {repeat_threshold: 20, step_cap: 500}
alerts:
  thresholds: [0.5, 0.75, 0.9]
  webhook_url: ${ALERT_WEBHOOK}
  retry_idle_seconds: 30
events:
  stream_maxlen: 100000
```

> **Check the prices.** The shipped prices were copied from OpenAI's and Google's standard-tier price pages on 2026-12-22 (the file names both pages). Compare them again before you rely on any budget: prices change, and the table is the only source AgentMeter uses. Gemini 3.8 and 3.6 Flash are listed at their prices from 2027-01-01, twice their December 2026 price, so a budget doesn't under-count across the change.
>
> **Not modelled:** OpenAI's long-context rate (gpt-5.4 and newer: when a request has more than 272K input tokens, every token of it costs up to 2x) and Gemini 3.1 Pro's (above 200K), regional-processing surcharges (+10%), and the Batch, Flex and Fast tiers. Such requests cost more than AgentMeter records.

| Key | Default | Meaning |
|---|---|---|
| `upstream` | `https://api.openai.com/v1` | The OpenAI-compatible base URL to forward to. |
| `redis_url` | `redis://localhost:6379/0` | The Redis that holds budgets (single node, see limitations). |
| `redis_timeout_seconds` | `1` | Connect and per-command timeout of the Redis clients (more than 0, at most 60), also `/healthz`'s ping. The alert worker's per-command timeout is this plus its 5 s blocking read, so a quiet stream isn't taken for a dead Redis; a Redis that stops answering makes the worker log `worker loop error` and try again a second later instead of hanging. A call that can't reach Redis in time gets 503: raise it for a slow or distant Redis, at the cost of slower refusals while it's down. |
| `default_max_tokens` | `1024` | Injected when a request sets no output limit; also the estimate's output side. |
| `max_completion_tokens_models` | `[o1, o3, o4-mini, gpt-5, gpt-5.1, gpt-5.2, gpt-5.4, gpt-5.5, gpt-5.6, gpt-6, gpt-6.1, gpt-6.2, gpt-6.3]` | Models that get the injected limit as `max_completion_tokens` instead of `max_tokens`, because they reject `max_tokens`. Matched like `pricing`: the exact name, or the name followed by `-`, so `gpt-5` doesn't cover `gpt-5.4` and each dotted version is listed. Add newer reasoning models here. |
| `pricing.<model>` | none | `{input, output}` in USD per 1M tokens, and optionally `cached_input`: the price of prompt tokens the provider served from its cache (`usage.prompt_tokens_details.cached_tokens`). Without it, cached tokens cost the full input price. Lookup is exact first, then the longest configured prefix followed by `-` (so `gpt-4o-mini-2024-07-18` uses `gpt-4o-mini`). |
| `budgets.default_run_usd` | `0.50` | The run limit when there is no `X-AM-Run-Budget` header. |
| `budgets.max_run_usd` | unset | The most a run may get: a larger `X-AM-Run-Budget` is lowered to it. Unset: no cap. Must be at least `default_run_usd`. |
| `budgets.global_daily_usd` | unset | One budget per UTC day that every call counts against, whatever its headers. Unset: off. |
| `budgets.agents.<name>.daily_usd` | none | The agent's limit per UTC day. |
| `budgets.teams.<name>.monthly_usd` | none | The team's limit per UTC month. |
| `pricing.<model>.image` | none | How the model counts image tokens, from OpenAI's vision guide. Tiles: `{base, tile}` (gpt-4o and gpt-4.1: 85/170; gpt-4o-mini: 2833/5667; gpt-5 and gpt-5.1: 70/140; o1 and o3: 75/150). Patches: `{multiplier, max_patches}` (for example gpt-4.1-mini: 1.62 with 6144; gpt-5.4: 1.2 with 10000, the largest budget over its detail levels). See below. |
| `image_part_tokens` | `1105` | Flat token count per image for models without an `image` formula. |
| `upstream_timeout_seconds` | `600` | httpx timeout for upstream calls. |
| `run_ttl_seconds` | `604800` (7 days) | A run's budget is forgotten this long after its last call. |
| `reservation_ttl_seconds` | `3600` | The sweeper releases an unsettled reservation this long after its last reserve or heartbeat. It must exceed `upstream_timeout_seconds`. |
| `reservation_heartbeat_seconds` | `60` | How often a live stream extends its reservation. It must be less than `reservation_ttl_seconds`. |
| `sweep_charges_estimate` | `true` | Charge the estimate of a reservation that expired without a settle (the call may have been billed). A settle that arrives later corrects it to the actual cost. `false`: only release it. |
| `sweep_interval_seconds` | `30` | How often each replica sweeps expired reservations (up to 100 per batch). |
| `loop.repeat_threshold` | `3` | The same request fingerprint this many times in a run opens the breaker (`loop`). At least 2. |
| `loop.step_cap` | `50` | Calls allowed per run; call `step_cap + 1` opens the breaker (`step_cap`). |
| `loop.consecutive_tool_calls` | `3` | The same tool call in this many responses in a row, or a cycle of tool calls repeated this many times, opens the breaker (`loop`) for the next call. At least 2. |
| `loop.max_cycle` | `3` | The longest cycle of response tool calls looked for (1 to 10). `1` only catches the same call in a row. |
| `loop.mask_volatile` | `true` | Mask UUIDs, date-times, Unix timestamps and long hex ids in loop fingerprints. Global only. |
| `loop.cooldown_seconds` | `0` | Seconds after a loop opened the breaker before it lets one probe call through (half-open, see [How a run is stopped](#how-a-run-is-stopped)). `0`: it stays open until an admin reset. Never applies to the step cap. |
| `loop.agent_breaker.runs` | `0` | Stop a whole agent when this many of its runs were stopped within `window_seconds`. `0`: off. |
| `loop.agent_breaker.window_seconds` | `600` | The window those runs are counted in. |
| `loop.agent_breaker.open_seconds` | `900` | How long the agent stays stopped (or until `POST /admin/agents/{agent}/reset`). |
| `loop.agents.<name>` | none | Overrides of `repeat_threshold`, `step_cap`, `consecutive_tool_calls`, `max_cycle`, `cooldown_seconds` and `agent_breaker_runs` for one agent. |
| `log_level` | `INFO` | Log level of the proxy and the alert worker: `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL` (any case). `DEBUG` adds one `settled` line per call. |
| `admin_token` | unset | Bearer token for `POST /admin/runs/{id}/reset`, `GET /runs/{id}` and the run page. Unset or empty disables them (404). Prefer setting it with `AGENTMETER_ADMIN_TOKEN`. |
| `admin_tokens.<operator>` | none | A named admin token, `token` or `{token, previous, scope}`: the audit trail records the operator. `scope`: `admin` (default) or `read` (no resets). `expires`, `previous_expires`: a date (00:00 UTC) or time from which that token is refused. See [Admin](#admin). |
| `admin_token_previous` | unset | For rotation: the token being replaced, accepted next to `admin_token` until removed. Needs `admin_token`. See [Rotating a token](#rotating-a-token). |
| `admin_token_expires`, `admin_token_previous_expires` | unset | A date (00:00 UTC) or time from which `admin_token` (or `admin_token_previous`) is refused with `"Token expired"`. Each needs its token. See [Expiry](#admin). |
| `settle_journal` | unset | A file on local disk that keeps failed settles across a restart; replayed at the next start. One file per replica, never shared. Unset: failed settles are retried from memory only. |
| `metrics_token` | unset | Bearer token for `GET /metrics`, on the proxy and the worker (the admin token is accepted too). Unset or empty: `/metrics` is open. Prefer `AGENTMETER_METRICS_TOKEN`. |
| `metrics_token_previous` | unset | The same for `metrics_token` (`admin_token_previous` is accepted on `/metrics` too). |
| `metrics_token_expires`, `metrics_token_previous_expires` | unset | The same expiry for `metrics_token` and `metrics_token_previous`. |
| `alerts.thresholds` | `[0.5, 0.75, 0.9]` | Alert thresholds as ratios, stored as integer basis points. Strictly increasing, finer than 1 bp is rejected. |
| `alerts.committed_thresholds` | `[]` | Early-warning thresholds on spent plus reserved, checked when a call is admitted (`threshold_committed`). Same rules as `thresholds`. Empty: off. |
| `alerts.webhook_url` | unset | Slack-compatible incoming webhook for the worker. Unset or empty: alerts are only logged. |
| `alerts.webhook_secret` | unset | Signs each webhook post (`X-AgentMeter-Signature`, see [Events and alerts](#events-and-alerts)). Unset or empty: unsigned. The shipped config reads `ALERT_WEBHOOK_SECRET`. |
| `alerts.retry_idle_seconds` | `30` | A failed webhook post is retried once it has been pending this long. |
| `alerts.webhook_timeout_seconds` | `10` | httpx timeout for one webhook post. |
| `alerts.max_attempts` | `10` | Deliveries after which a failing alert is dead-lettered to `am:alerts:dead` and acknowledged. |
| `events.stream_maxlen` | `100000` | Approximate length cap of `am:events` (`XADD MAXLEN ~`). |
| `events.audit_maxlen` | `100000` | Approximate length cap of the audit trail, `am:audit`. `0`: never trimmed. |
| `worker_metrics_port` | `9101` | Port of the alert worker's `/metrics`. |

**Image formulas.** With `image: {base, tile}`, detail `low` costs `base`. Otherwise the image is scaled down to fit 2048×2048, then its short side down to 768, and costs `base + tile ×` the number of 512 px squares that cover it: at most 8. With `image: {multiplier, max_patches}`, an image costs `ceil(patches × multiplier)`, where `patches` is the number of 32 px squares that cover the original size, capped at `max_patches`; resizing only removes patches, so this never under-counts. When the size is unknown, the largest value is used.

`${VAR}` and `${VAR:-default}` placeholders in the YAML are filled from the environment. Every key can also be overridden with an `AGENTMETER_` variable, using `__` for nesting. For example: `AGENTMETER_UPSTREAM`, `AGENTMETER_REDIS_URL`, `AGENTMETER_BUDGETS__DEFAULT_RUN_USD=1.25`.

## Architecture

```
Agent (OpenAI SDK / LangGraph)
   │  headers: X-AM-Run-Id, X-AM-Agent, X-AM-Team, X-AM-Run-Budget
   ▼
┌──────────────── AgentMeter (FastAPI, async) ────────────────┐
│ 1. Identify   → run / agent / team from headers             │
│ 2. Breaker?   → if the run is OPEN, return 429 right away   │
│ 3. Loop check → fingerprint the request and count repeats   │
│ 4. Reserve    → estimate the worst-case cost, then run an   │
│                 atomic Lua reserve across run⊂agent⊂team    │
│ 5. Forward    → httpx to the upstream (streaming supported) │
│ 6. Settle     → actual usage → spent += actual, release the │
│                 rest of the reservation                     │
│ 7. Emit       → event to a Redis Stream                     │
└─────────────────────────────────────────────────────────────┘
   │                                   │
   ▼                                   ▼
Upstream LLM API              Worker: threshold alerts → webhook
(OpenAI / Gemini / LiteLLM)            Prometheus /metrics
```

Everything in the diagram is implemented: steps 2 and 3 run as one atomic script before the reserve, step 7 happens inside the settle and breaker scripts, and `/metrics` is served by every replica and by the worker.

Budget state in Redis (all values integer micro-USD):

| Key | Contents |
|---|---|
| `am:b:run:{run_id}` | `limit`, `spent`, `reserved`; expires `run_ttl_seconds` after the last call |
| `am:b:agent:{agent}:{YYYYMMDD}` | the same fields, per UTC day |
| `am:b:team:{team}:{YYYYMM}` | the same fields, per UTC month |
| `am:b:global:{YYYYMMDD}` | the same fields, for every call per UTC day (`budgets.global_daily_usd`) |
| `am:r:{id}` | one in-flight reservation: `amount`, its level keys, and `run`, `agent`, `team`. After a settle, a `settled` tombstone for `reservation_ttl_seconds`; after a charging sweep, a `swept` tombstone (the estimate, and the level keys it was charged at) for `run_ttl_seconds` |
| `am:resv` | sorted set of in-flight reservation ids, scored by expiry in Unix ms from Redis `TIME` |
| `am:brk:{run_id}` | the run's breaker; present means OPEN: `reason`, `source`, `steps`, `opened_ms`, and while a half-open probe is out, `probe_ms` (when it went) and `probe_id` (its reservation id) |
| `am:steps:{run_id}` | the run's step count |
| `am:agbrk:{agent}` | the agent's breaker; present means OPEN: `reason` (`runs_stopped`), `runs`, `opened_ms`, `last_run`. Expires after `open_seconds`. |
| `am:agtrips:{agent}` | sorted set: run id → when its breaker last opened (ms), trimmed to `window_seconds` |
| `am:fp:{run_id}` | request fingerprint → times seen |
| `am:tch:{run_id}` | the run's last response tool-call fingerprints, newest first (a list of at most `consecutive_tool_calls × max_cycle`). The older `am:tc:{run_id}` hash is no longer written; it expires, and a reset deletes it. |
| `am:alert:{level}:{id}:{bp}` | one-shot flag of a threshold that has fired; expires with its budget key |
| `am:events` | the event stream (consumer group `am:alerts`) |
| `am:alerts:dead` | alerts that failed `alerts.max_attempts` times |
| `am:audit` | `admin_action` events (the audit trail), capped by `events.audit_maxlen` |
| `am:runs`, `am:runs:agent:{agent}` | sorted sets: run id → its last call (ms), all runs and one agent's; written by every call (`admit.lua`), refused ones included; the newest 1,000, none older than `run_ttl_seconds` |
| `am:run:{run_id}:stats` | the run report's totals: `calls`, tokens, `cost_micro`, `estimate_micro`, `agent`, `team`; expires with the run |
| `am:run:{run_id}:breaker` | the run's last 20 breaker events (JSON); expires with the run |

The breaker keys expire together with the run's budget key.

The scripts are in [app/lua/](../app/lua/): `gate` and `toolcall` (the breaker, in [app/breaker.py](../app/breaker.py)), `reset` and `agentreset` (the admin resets), and `reserve`, `settle`, `extend` and `sweep`. Each runs atomically, so a settle and a sweep racing for the same reservation release it exactly once. The proxy runs them in pairs, so each call costs two Redis round trips: `admit` runs `gate` then `reserve` before the call is forwarded, and `finish` runs `settle` then `toolcall` after the response ([app/call_scripts.py](../app/call_scripts.py)). The pairs are built at startup from the same files, wrapped unchanged as Lua functions, so each check has one definition. The client and the full key documentation are in [app/budget.py](../app/budget.py). The sweeper loop is in [app/sweeper.py](../app/sweeper.py).

## Known limitations

- **Image estimates are upper bounds, and only as good as the formula you configure:** a model with an `image` formula is counted by OpenAI's rules. The size is read from base64 `data:` URLs only; remote image URLs are never fetched, so they're counted at the most an image can cost (8 tiles, or `max_patches`), which can be far above the bill (settlement then charges the real usage). For patch models, `max_patches` should be the largest patch budget of any detail level the model accepts, so the estimate doesn't depend on the detail. A model without a formula still counts the flat `image_part_tokens`, which under-counts large images on models like gpt-4o-mini. Non-OpenAI image rules (for example Gemini's) aren't modelled.
- **Cache discounts need a price:** prompt tokens served from the provider's cache are charged `cached_input` only when the model has one and the response reports them in `usage.prompt_tokens_details.cached_tokens` (OpenAI's format). Otherwise they cost the full input price, so for cache reads the spend can be higher than the invoice, never lower. Cache writes that a provider bills above the input price aren't modelled. Anthropic's OpenAI-compatible endpoint doesn't support prompt caching, so calls to it have neither; a gateway in front of Anthropic that does cache can bill writes above what AgentMeter counts. Reservations still estimate every prompt token at the full price.
- **Single Redis node:** one request's keys span several hash slots, so Redis Cluster is not supported. Use a single primary, with replicas for failover if you need them.
- **Clocks:** everything follows the Redis server's clock. Reservation expiry uses `TIME` inside the scripts. Day and month budget keys are named before the script runs, so each replica measures its offset from Redis `TIME` at startup and every 60 s and names periods from the corrected time: replicas agree to within a few milliseconds (half a round trip plus drift) however far their own clocks are off. The offset is exported as `am_redis_clock_offset_seconds`, and an offset of 1 s or more is logged. If Redis is down at startup, the local clock is used until the first measurement succeeds.
- **A failed settle is retried, but only for a while:** if Redis is unreachable when a call settles, the settle is retried in the background with backoff (logged at WARNING when it's queued). Retries stop after half of `reservation_ttl_seconds` from the first failure, counted on the wall clock across restarts, because a later retry could count the cost twice. With `settle_journal` set, pending settles are also written to local disk (fsynced before the call returns), kept there at shutdown and replayed at the next start; the compose file sets it, on a volume. Without it, a process that stops loses them. The cost is lost when Redis stays unreachable for the whole window, the retry queue is full (10,000), the journal can't be written and the process stops, or (without a journal) the process stops. Then it's logged at ERROR (`settle failed: cost NOT recorded`, with the run id, reservation id and amount) and counted in `am_settle_failures_total`, so it can be reconciled by hand. A failed settle's tool call isn't checked for a loop, because that check isn't safe to repeat.
- **A journal belongs to one replica:** two processes must not share a `settle_journal` path. A replica that never comes back leaves its file; start a proxy on it within the retry window to replay it.
- **A crash mid-call is charged its estimate, not its real cost:** a call in flight when the process is killed never settles, so the sweeper charges its worst-case estimate, which can be well above the bill. With `sweep_charges_estimate: false` it costs nothing instead, as before. The spend metric is a counter, so when a late settle corrects a swept call downwards, `am_spend_usd_total` keeps the estimate (Redis's `spent` and the run report have the corrected cost).
- **A stream whose reservation is reclaimed is ended:** if a stream's heartbeat finds its reservation gone (Redis unreachable from that replica for longer than `reservation_ttl_seconds`), the stream ends with an `agentmeter_reservation_lost` error event at the next upstream chunk and settles from what was relayed.
- **Reclaiming takes time:** a crashed call's reservation is held until `reservation_ttl_seconds` has passed and the next sweep runs. That blocks budget for up to an hour by default; it never allows overspend.
- **Reasoning models must be listed:** AgentMeter injects `max_completion_tokens` only for models in `max_completion_tokens_models`. A new reasoning model that isn't listed gets `max_tokens` and the provider rejects the call. Add it to the list, or set `max_completion_tokens` in the request yourself. A limit the client sets is never renamed.
- **Loop detection is heuristic:** only the last two messages of a request and the first tool call of a response are compared. Response-side cycles longer than `max_cycle`, and loops that change a small number or a word each turn (a counter, `attempt 3`), aren't detected: masking those would make pagination look like a loop. The step cap is the backstop. Polling agents that legitimately repeat should send `X-AM-Loop-Exempt: true` or get a per-agent override.
- **Breakers are per run and per agent:** there is no team-wide breaker. A loop breaker closes on its own only with `loop.cooldown_seconds` set, and only after a probe call that doesn't repeat the loop. A probe is judged by its own request and its first tool call, so an agent that loops with a cycle longer than one call can get one probe through per cool-down before the cycle shows again.
- **Alerts are at least once:** if the worker dies after the webhook accepted a post but before the `XACK`, that alert is posted again. An alert that keeps failing is retried every `retry_idle_seconds` up to `max_attempts` deliveries, then dead-lettered; an entry trimmed from the stream by `MAXLEN` while still pending is dropped.
- **Spent alerts wait for settles:** `thresholds` are measured on `spent`, so a burst of large in-flight calls alerts only once they settle. Set `committed_thresholds` for a warning at admission time; it is measured on worst-case estimates, so it can warn about money that is never spent.
- **Metrics are per replica:** each replica runs a single uvicorn process (no `--workers`), so there is no prometheus_client multiprocess mode; scale with more replicas. Each replica and the worker keep their own counters, which reset when the process restarts (Prometheus' `rate()` and `increase()` handle resets). Sum across instances in queries.
- **Only `/v1/chat/completions`** is proxied. Other endpoints, including the Responses API and Anthropic's `/v1/messages`, are not.
