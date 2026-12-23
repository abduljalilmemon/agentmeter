# Changelog

All notable changes to AgentMeter. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). While the version starts with 0, a minor release can change settings or behaviour; the entry says how.

To release: move the Unreleased notes under a new version heading, set the same version in `pyproject.toml`, commit, then push a tag `v<version>`. The release workflow checks that the three match, runs the tests, publishes the image and creates the GitHub release from that version's notes.

## [Unreleased]

### Fixed

- Re-running the release workflow for a tag that already has a GitHub release now updates that release's notes instead of failing.

## [0.1.0] - 2026-12-22

The first release.

### Proxy
- OpenAI-compatible `POST /v1/chat/completions` pass-through, plain and streaming (SSE), to any OpenAI-compatible upstream.
- `max_tokens` (or `max_completion_tokens` for reasoning models, every gpt-5 and gpt-6 version included) is injected when the client sends none, so every call has a known worst case.

### Budgets
- Prices per model in USD per 1M tokens, with cached prompt tokens (`cached_input`) and per-model image token formulas. A model without a price is refused.
- The example config prices 24 OpenAI and 7 Gemini models, checked against their price pages on 2026-12-22. Long-context rates (above 272K input tokens on OpenAI's newest models) aren't modelled yet.
- Every call reserves its worst-case cost before it is forwarded and settles the real cost after, atomically in Redis (Lua), so parallel calls across replicas can't overspend.
- Budgets per run, per agent (daily) and per team (monthly); `max_run_usd`, a cap the `X-AM-Run-Budget` header can't exceed; and `global_daily_usd`, one daily ceiling for every call.
- Calls that never settle are charged their estimate by a sweeper; failed settles are retried and kept on disk across restarts (`settle_journal`).
- Budget periods follow the Redis clock, so replicas agree on when a day or month ends.

### Stopping runaway agents
- Loop detection: repeated requests, repeated tool calls and short cycles of tool calls, ignoring ids and timestamps that change on each try.
- A step cap per run, and a circuit breaker that refuses the rest of a stopped run.
- An optional half-open probe after a cooldown, and a breaker for a whole agent when many of its runs are stopped.
- Admin reset of a run or an agent.

### Alerts
- One-time alerts at 50, 75 and 90% of each budget, and optional early warnings on committed spend.
- A worker that posts alerts to a Slack-compatible webhook: retries, dead letters with replay, signed posts (`ALERT_WEBHOOK_SECRET`), and warnings about tokens that are about to expire.

### Operating it
- Prometheus metrics for the proxy and the worker, with example alert rules.
- A run report (`GET /runs/{id}` and an HTML view) and an admin console with budgets, recent runs, the audit trail and dead-lettered alerts.
- Admin and metrics tokens with rotation and expiry, named per-operator tokens and read-only operators, and an audit trail of admin actions.
- Docker Compose healthchecks for the proxy and the worker.
- A guide to running it on a server ([docs/deploy.md](docs/deploy.md)), and `deploy/compose.https.yml`: Caddy in front with a Let's Encrypt certificate, and no other port published.
- A LangGraph demo agent stopped by the loop breaker, and a benchmark script for the proxy's overhead.
