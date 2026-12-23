<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo-for-dark-background.png">
    <img alt="AgentMeter" src="docs/logo-for-light-background.png" width="360">
  </picture>
</h1>

<p align="center"><strong>AgentMeter stops an AI agent before it spends too much money.</strong></p>

You put it between your agent and the AI model. Every agent run gets a budget. When a call would go over that budget, or when the agent is stuck repeating itself, AgentMeter says "no" *before* the call reaches the model, so that call costs nothing.

> Status: all planned features (milestones M0 to M6) are built and tested. Speed numbers are not published yet. See [Status](#status).

## The problem

An AI agent calls a model again and again in a loop. If something goes wrong (a tool keeps failing, a retry never stops, the agent never decides it's finished), it can keep calling all night and run up a big bill.

AI providers only let you set a rough monthly limit for your whole account. Nothing watches *one run* of *one agent* and stops it when it goes wrong. AgentMeter does exactly that.

## How it fits in

Your agent keeps using the normal OpenAI client. You change one line, the address it sends requests to, so requests go through AgentMeter first.

```mermaid
flowchart LR
    A["Your AI agent"] -->|"the same OpenAI call,<br/>plus a few labels"| M["AgentMeter"]
    M -->|"only calls that are allowed"| L["The AI model<br/>(OpenAI, Gemini, ...)"]
    M <-->|"budgets and counters"| R[("Redis")]
    R -->|"events"| W["Alert worker"]
    W -->|"budget warnings,<br/>runs stopped"| S["Slack or any webhook"]
    M -->|"charts and numbers"| P["Prometheus"]
```

- **AgentMeter** checks each call and keeps track of the money.
- **Redis** is a fast database where the budgets and counters live, so several copies of AgentMeter can share them.
- **The alert worker** sends a message when a budget is 50%, 75% or 90% used, or when a run is stopped.
- **Prometheus** collects numbers for charts (spend per agent, stops, speed).

AgentMeter never stores your API key. It passes it through to the model unchanged.

## What happens on each call

```mermaid
sequenceDiagram
    participant Agent as Your agent
    participant AM as AgentMeter
    participant DB as Redis
    participant LLM as AI model
    Agent->>AM: chat request
    AM->>DB: 1. Is this run stopped? Is it repeating itself?
    alt stopped or repeating
        AM-->>Agent: refused (429). The model is never called.
    else fine
        AM->>DB: 2. Put the most this call could cost on hold
        alt not enough budget left
            AM-->>Agent: refused (429). The model is never called.
        else enough budget
            AM->>LLM: 3. Send the request on
            LLM-->>AM: answer, with the real token count
            AM->>DB: 4. Charge the real cost, free the rest of the hold
            AM-->>Agent: answer
        end
    end
```

**Why "put on hold" first?** Before the call, AgentMeter works out the most it could possibly cost: the prompt, plus the longest answer the model is allowed to give. It holds that amount, like a hotel holding money on your card. After the answer comes back, it charges the real cost and frees the rest.

The check and the hold happen in one step that nothing else can interrupt (a small Redis script). So even when an agent makes many calls at the same moment, through several copies of AgentMeter, the budget can't be overspent.

Money is counted in whole millionths of a dollar, never as decimals, so rounding can't lose or create money. Costs always round up.

## Three budgets, one inside the other

A run can belong to an agent, and an agent to a team. A call must fit in **every** budget it belongs to.

```mermaid
flowchart TB
    subgraph T["Team budget, per month (example: team platform, $500)"]
        subgraph A["Agent budget, per day (example: support-bot, $20)"]
            R1["Run ticket-4711: $0.25"]
            R2["Run ticket-4712: $0.50"]
            R3["... more runs"]
        end
    end
```

The run budget is always on (50 cents by default). Agent and team budgets apply only if you set them up.

The run budget and the labels come from your agent, so a badly broken agent could ask for a huge budget, or start a new run for every call. Two settings put limits out of its reach:

- `max_run_usd`: the most any run can get. If an agent asks for more, it gets this much. The shipped settings use $5.
- `global_daily_usd`: one budget for **every** call in a day, whatever labels it carries. Think of it as the ceiling for the whole building, above every room's own limit.

## When a run is stopped

Besides money, AgentMeter watches for an agent that's stuck. Each run has a **circuit breaker**, like the fuse in your house: normally *closed* (calls go through), and *open* when something is wrong (every call is refused).

```mermaid
flowchart LR
    C["Closed<br/>calls go through"] -->|"stuck in a loop,<br/>or too many calls"| O["Open<br/>every call refused"]
    O -->|"an admin resets it"| C
    O -->|"a wait is over<br/>(if turned on)"| H["Half-open<br/>one test call"]
    H -->|"no loop this time"| C
    H -->|"loops again"| O
    O -->|"7 days after<br/>the run's last call"| E["Run forgotten"]
```

The breaker opens when:

- **The same request comes 3 times** in one run (the agent keeps sending the same thing and getting the same result).
- **The model asks for the same tool call 3 times in a row,** or goes round in a small circle of tool calls (A, B, A, B, A, B).
- **The run makes more than 50 calls** (the step cap, a safety net for loops the other two checks miss).

All three numbers can be changed, for everyone or for one agent. An agent that's *meant* to repeat (one that checks a status every minute, say) can send `X-AM-Loop-Exempt: true`.

By default an open breaker stays open until an admin resets it. Set `loop.cooldown_seconds` and a breaker opened by a loop tries again by itself: after that many seconds it lets **one test call** through. If that call doesn't repeat the loop, the run carries on. If it does, the breaker opens again for another wait. The refusal says how long to wait (`retry_after_seconds`). A run stopped by the 50-call cap always needs a reset.

Many runs of one agent stopped at once usually means something they all share is broken, like a bad deploy or a tool that's down. Set `loop.agent_breaker.runs` and AgentMeter then pauses the **whole agent** for a while (15 minutes by default) when that many of its runs are stopped within 10 minutes. An admin can lift it sooner with `POST /admin/agents/<agent>/reset`.

Running out of money doesn't open the breaker. Calls are refused only while the budget is too low, and each refusal says which budget ran out.

## Try it in two minutes

You need Docker. This starts AgentMeter with a fake AI model that answers for free:

```bash
docker compose up -d --build     # starts redis, a fake model and AgentMeter on port 8080
curl localhost:8080/healthz      # {"status":"ok","redis":true}
```

Then point any OpenAI client at AgentMeter. The `base_url` line is the only change:

```python
from openai import OpenAI

# The API key still comes from OPENAI_API_KEY as usual (any value works with the fake model).
client = OpenAI(base_url="http://localhost:8080/v1")  # was: the default api.openai.com

resp = client.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "hi"}],
    extra_headers={"X-AM-Run-Id": "ticket-4711", "X-AM-Run-Budget": "0.25"},
)
```

To use a real model, set `AGENTMETER_UPSTREAM` (for example `https://api.openai.com/v1`) before `docker compose up`.

To run it on a server that other machines reach, follow [docs/deploy.md](docs/deploy.md): it adds HTTPS and stops publishing Redis and the other internal ports.

## Labels you can send

You tell AgentMeter who is calling with a few extra HTTP headers. All of them are optional, and they're removed before the request goes to the model.

| Header | What it means | Example |
|---|---|---|
| `X-AM-Run-Id` | Which run this call belongs to. Calls with the same id share one budget. If you leave it out, every call is its own run. | `ticket-4711` |
| `X-AM-Run-Budget` | The run's budget in US dollars. Only the first call of a run sets it, and never above `max_run_usd`. | `0.25` |
| `X-AM-Agent` | The agent's name, for its daily budget. | `support-bot` |
| `X-AM-Team` | The team's name, for its monthly budget. | `platform` |
| `X-AM-Loop-Exempt` | `true` turns off the loop check for this call. The 50-call cap still applies. | `true` |

## What your agent sees when it's stopped

A refused call gets HTTP status **429** with a normal OpenAI-style error, so the OpenAI library raises its usual error and doesn't retry. For example (shortened):

```json
{"error": {
  "type": "agentmeter_breaker_open", "reason": "budget", "level": "run",
  "run_id": "ticket-4711", "spent_usd": 0.000098, "limit_usd": 0.0007,
  "message": "run budget exhausted: ...", "code": "budget_exhausted"}}
```

`reason` says why: `budget` (with `level`: which budget), `loop` or `step_cap`. Every error type is listed in the [reference](docs/reference.md#errors).

## Seeing what happened

- **Run report page:** open `http://localhost:8080/runs/<run id>/view` in a browser. It shows the money spent and on hold, the number of calls, tokens, whether the breaker is open and why, and a button to reset it. It asks for the admin password (`admin_token`) first.

  ![Run report page for a run stopped by the loop breaker](docs/run-report.png)

- **Admin console:** open `http://localhost:8080/admin/console`. It shows each agent's and team's spend against its budget, the latest runs (with links to their reports), lists your agents and whether each one is stopped (with a reset button), shows who reset what and when, and opens any run's report. A read-only token sees everything but can't reset.

  ![Admin console with one stopped agent and the audit trail](docs/admin-console.png)

- **Alerts:** set `alerts.webhook_url` to a Slack webhook. You get one message when a budget passes 50%, 75% and 90%, and one when a run is stopped.
  - Each warning is sent once. Very rarely (the alert worker crashing at just the wrong moment) a message arrives twice; every message ends with an event id, so a repeat is easy to spot.
  - If the webhook is down, the message is tried again later. One that keeps failing is put aside, and can be sent again once the webhook works (`python -m worker.alerts replay-dead`).
  - Set `ALERT_WEBHOOK_SECRET` and every message is signed, so a receiver of your own can check that it really came from AgentMeter and not from someone who found the webhook address.
- **Health:** `docker compose ps` shows AgentMeter and the alert worker as `healthy` or `unhealthy`. The worker counts as healthy only if it's actually getting through to Redis, not just running. Prometheus also has example rules for an alert worker that is down, stuck, or failing to deliver ([deploy/alert_rules.yml](deploy/alert_rules.yml)).
- **Charts:** every copy of AgentMeter serves numbers at `/metrics` (set `metrics_token` to require a password for them), and `docker compose up` also starts Prometheus on [localhost:9090](http://localhost:9090).

  ![The three plan metrics in Prometheus after the scripted loop agent ran](docs/prometheus.png)

- **A call cut off by a crash is still counted:** if AgentMeter is killed in the middle of a call, the call can't report its real cost, so once its hold expires it's charged the most it could have cost.
- **Restarts don't lose costs:** if Redis is down when a call finishes, the cost is retried in the background. With `settle_journal` set (the compose file sets it), it's also saved to disk, so a restart in the meantime doesn't lose it.
- **Reset a stopped run:** `curl -X POST localhost:8080/admin/runs/ticket-4711/reset -H "Authorization: Bearer $AGENTMETER_ADMIN_TOKEN"`. This reopens the run but doesn't give back money: a run that is out of budget stays out of budget.

## Settings

Settings live in `agentmeter.yaml`. Money is written in US dollars:

```yaml
upstream: https://api.openai.com/v1   # where real requests go
pricing:                              # US dollars per 1 million tokens
  gpt-4o-mini: {input: 0.15, output: 0.60, image: {base: 2833, tile: 5667}}  # image rule
budgets:
  default_run_usd: 0.50               # when a call doesn't send X-AM-Run-Budget
  max_run_usd: 5                      # a run can't ask for more than this
  global_daily_usd: 100               # every call together, per day
  agents:
    support-bot: {daily_usd: 20}
  teams:
    platform: {monthly_usd: 500}
loop:
  repeat_threshold: 3                 # same request this many times: stop
  step_cap: 50                        # more calls than this: stop
  consecutive_tool_calls: 3           # same tool call (or circle of calls) this many times: stop
  cooldown_seconds: 300               # after 5 minutes, let one test call through (0 = wait for a reset)
alerts:
  thresholds: [0.5, 0.75, 0.9]
  webhook_url: ${ALERT_WEBHOOK}
```

> **Check the prices.** The shipped `agentmeter.yaml` prices 24 OpenAI models and 7 Gemini models, copied from the providers' price pages on 2026-12-22. Prices change, so compare them again before you rely on a budget. AgentMeter only knows the prices you give it, and a model with no price is refused, because a call it can't price can't be budgeted.
>
> Two things the prices don't cover: OpenAI charges up to twice as much for gpt-5.4 and newer when a request has more than 272K input tokens (Gemini 3.1 Pro: more than 200K), and regional processing adds 10%. AgentMeter counts such requests at the normal rate, so they cost more than it records.

Any setting can also be set with an environment variable, such as `AGENTMETER_UPSTREAM` or `AGENTMETER_BUDGETS__DEFAULT_RUN_USD=1.25`. Every setting and its default is in the [reference](docs/reference.md#configuration).

## Good to know

- **It's not a full AI gateway.** No routing between models, no caching, no key storage. If you need those, you can put a gateway such as LiteLLM *behind* AgentMeter.
- **Only chat completions** (`/v1/chat/completions`) go through it, with or without streaming.
- **It errs on the safe side.** Prompt-cache reads are charged the model's `cached_input` price when you set one, and the full input price otherwise, so recorded spend can be a bit higher than your bill, never lower. Images are counted by the model's own rules when you give its `image` formula in the settings (as large as they could be, when the size is unknown); without one they get a fixed count, which can be too low for big images.
- **Loop detection is a best guess.** Values that change every turn, like timestamps and request IDs, are ignored when comparing, so those loops are caught. A loop that only changes a small number each time (`attempt 3`, `attempt 4`) isn't, because that would make normal paging look like a loop; the 50-call cap stops it instead.
- **If Redis is down, calls are refused** (status 503), because no budget can be checked.

The full list is in [Known limitations](docs/reference.md#known-limitations).

## Demo

[examples/langgraph_demo/agent.py](examples/langgraph_demo/agent.py) is a small LangGraph agent with a tool that always fails. The agent keeps asking for the same tool, so it loops. AgentMeter answers the first three calls, refuses the fourth with `reason=loop`, and the script prints the run report. No real model or key is needed.

```bash
MOCK_TOOL_CALL='{"name": "get_weather", "arguments": {"city": "Paris"}}' \
AGENTMETER_ADMIN_TOKEN=demo-token docker compose up -d --build
pip install -c requirements.lock -e ".[demo]"        # langgraph + openai; not in the image
AGENTMETER_ADMIN_TOKEN=demo-token python examples/langgraph_demo/agent.py
```

## Benchmark

[bench/overhead.py](bench/overhead.py) measures how much time AgentMeter adds to each call. It sends the same calls straight to the fake model and then through AgentMeter, and compares the two.

```bash
docker compose up -d --build
python bench/overhead.py -n 2000 -c 20 --notes "laptop, compose on Docker Desktop"
# writes bench/results.md (use --out to write elsewhere)
```

Results: **not measured yet.** [bench/results.md](bench/results.md) is a template, and its values are placeholders until the benchmark has been run.

| Phase | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|
| Direct to mock | TBD | TBD | TBD |
| Through AgentMeter | TBD | TBD | TBD |
| Proxy overhead (server-side, forwarded) | TBD | TBD | TBD |

The numbers depend a lot on the machine. Only compare runs made on the same setup.

The benchmark connects to `127.0.0.1` by default, not `localhost`. On Windows, `localhost` resolves to IPv6 `::1` first, and through Docker Desktop's IPv6 port forwarding we measured about 50 ms extra on every call, direct or proxied. If you pass your own URLs, use an IPv4 address.

## Status

| Milestone | State |
|---|---|
| M0: Skeleton (config, `/healthz`, compose, CI) | ✅ done |
| M1: Pass-through proxy, plain and streaming | ✅ done |
| M2: Prices, worst-case estimate, budgets that hold up under parallel calls | ✅ done |
| M3: Loop detection, step cap, circuit breaker, admin reset | ✅ done |
| M4: Events, one-time 50/75/90% alerts, webhook worker | ✅ done |
| M5: Prometheus metrics, run report | ✅ done |
| M6: LangGraph demo, benchmark, docs | ✅ done (benchmark numbers not measured yet) |

## Releases

Each release is a git tag (`v0.1.0`), a [GitHub release](https://github.com/abduljalilmemon/agentmeter/releases) with its notes from [CHANGELOG.md](CHANGELOG.md), and a Docker image:

```bash
docker pull ghcr.io/abduljalilmemon/agentmeter:0.1.0   # or :latest
```

The same image runs the proxy (its default command) and the worker (`python -m worker.alerts`). It contains the example `agentmeter.yaml`; mount your own over `/srv/agentmeter.yaml`, or point `AGENTMETER_CONFIG` at it. The image is built for linux/amd64.

To cut a release: move the notes under `## [Unreleased]` in CHANGELOG.md to a new `## [x.y.z] - date` heading, set `version = "x.y.z"` in `pyproject.toml`, commit, and push the tag `vx.y.z`. [.github/workflows/release.yml](.github/workflows/release.yml) refuses a tag that doesn't match both, runs the full test suite, then publishes.

## Learn more

- [docs/deploy.md](docs/deploy.md): running it on a server, behind HTTPS.
- [docs/reference.md](docs/reference.md): every header, error, event, metric, setting and Redis key, and how each step works in detail.
- [PROGRESS.md](PROGRESS.md): what was built when, and why things were done the way they were.
- [PLAN.md](PLAN.md): the original plan.

## License

MIT: use, change and share it freely, including in commercial work, as long as the copyright notice stays. See [LICENSE](LICENSE).

## Development

```bash
python -m venv .venv && . .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -c requirements.lock -e ".[dev,demo]"   # demo: only for examples/ and its test
docker compose up -d redis mock_upstream
ruff check . && ruff format --check . && pytest -q
```

Tests run against the fake model and never call a real AI API. Redis tests use database 15 and empty it before each test. Set `AGENTMETER_TEST_REDIS_URL` to use a different one. The demo tests skip when the `demo` extra isn't installed; CI sets `AGENTMETER_REQUIRE_DEMO=1` (and `AGENTMETER_REQUIRE_REDIS=1`) so a missing extra or Redis fails the run instead of skipping.

### Lockfile

`requirements.lock` pins every runtime, dev and demo dependency. It is a pip constraints file: CI and the Dockerfile install with `-c requirements.lock`, so they get exactly these versions while `pyproject.toml` stays the place where dependencies are declared. A test fails when a dependency in `pyproject.toml` is missing from the lock or the pinned version no longer satisfies it.

After changing dependencies in `pyproject.toml`, regenerate it in a clean Python 3.12 Linux environment (the one CI and the image use). From the repository root:

```bash
docker run --rm -v "$PWD:/src:ro" -v "$PWD:/out" python:3.12-slim sh -c '
  set -e; cp -r /src /tmp/am && cd /tmp/am && rm -rf .venv *.egg-info build
  pip install --no-cache-dir -q ".[dev,demo]"
  { echo "# Constraints for pip: pip install -c requirements.lock -e \".[dev,demo]\""
    echo "# Generated by pip freeze in a clean python:3.12-slim container. Regenerate with the"
    echo "# command in the README (Development > Lockfile) after changing dependencies."
    pip freeze --exclude agentmeter; } > /out/requirements.lock'
```

On Git Bash for Windows, prefix the command with `MSYS_NO_PATHCONV=1`.
