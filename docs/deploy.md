# Running AgentMeter on a server

`docker-compose.yml` is made for your own machine: it publishes Redis, the proxy, Prometheus and the fake model on every network interface, over plain HTTP. On a server that other machines can reach, that isn't safe:

- **Everything on the way can be read.** AgentMeter speaks plain HTTP. Every call carries your agent's provider API key (the `Authorization` header AgentMeter forwards to OpenAI), the prompts and the answers. Admin and metrics tokens travel the same way.
- **Redis has no password.** Anyone who can reach port 6379 can read or wipe every budget, or give a run unlimited money.
- **`/metrics` names your agents, teams and models**, and Prometheus has no login at all.

The fix: put an HTTPS server in front of the proxy and publish nothing else. The proxy's own calls to your provider already use HTTPS and check the provider's certificate.

## With Caddy (included)

[deploy/compose.https.yml](../deploy/compose.https.yml) adds [Caddy](https://caddyserver.com), which gets a free Let's Encrypt certificate and renews it on its own. It also stops publishing every other port: the services still reach each other inside Docker's own network.

1. Point a DNS name at the server (an `A` or `AAAA` record), for example `agentmeter.example.com`.
2. Open ports 80 and 443 in the server's firewall. Let's Encrypt checks the name over port 80, and Caddy redirects plain HTTP to HTTPS.
3. Start it with your name, a real provider and an admin token:

   ```bash
   export AGENTMETER_DOMAIN=agentmeter.example.com
   export AGENTMETER_UPSTREAM=https://api.openai.com/v1
   export AGENTMETER_ADMIN_TOKEN="$(openssl rand -hex 32)"
   docker compose -f docker-compose.yml -f deploy/compose.https.yml up -d --build
   ```

   It needs Docker Compose 2.24 or newer (`docker compose version`), for the `!reset` that takes the ports away.
4. Point your agents at `https://agentmeter.example.com/v1` instead of the provider.

Check from another machine:

```bash
curl https://agentmeter.example.com/healthz            # {"status":"ok","redis":true}
curl -o /dev/null -w "%{http_code}\n" https://agentmeter.example.com/metrics   # 404
nc -zv agentmeter.example.com 6379                     # should fail: Redis isn't reachable
```

What the [Caddyfile](../deploy/Caddyfile) does:

| Setting | Why |
|---|---|
| `reverse_proxy proxy:8080` with `flush_interval -1` | Passes streamed answers on chunk by chunk, not all at the end. |
| `/metrics` answers 404 | Prometheus scrapes the proxy inside Docker's network; nobody outside needs it. |
| `request_body max_size 50MB` | Requests with base64 images can be large. |

Keep the `caddy-data` volume: it holds the certificate and its key. Without it, Caddy asks Let's Encrypt for a new certificate on every start, and Let's Encrypt limits how often it hands them out.

Without `AGENTMETER_DOMAIN`, Caddy serves `https://localhost` with a certificate from its own local authority, which browsers and clients don't trust by default (`curl -k` to try it).

## Reaching Prometheus and the console

- **Admin console:** `https://agentmeter.example.com/admin/console`, with the admin token. Set `AGENTMETER_ADMIN_TOKEN` (or per-operator `admin_tokens`), or the admin endpoints stay off.
- **Prometheus** isn't published. To look at it, publish it on the server's loopback in an override file of your own:

  ```yaml
  services:
    prometheus:
      ports: !override
        - "127.0.0.1:9090:9090"
  ```

  and open an SSH tunnel from your machine: `ssh -L 9090:localhost:9090 you@server`, then http://localhost:9090.

## With another HTTPS server

If you already run nginx, a cloud load balancer or another reverse proxy, point it at the proxy's port 8080 and don't use `compose.https.yml`. Take the published ports away in an override file of your own, keeping 8080 on the loopback only, for the HTTPS server on the same machine:

```yaml
services:
  redis: {ports: !reset []}
  mock_upstream: {ports: !reset []}
  prometheus: {ports: !reset []}
  proxy:
    ports: !override
      - "127.0.0.1:8080:8080"
```

Whatever you use, make sure that it:

- **doesn't buffer responses**, or streamed answers arrive all at once at the end;
- **waits at least as long as `upstream_timeout_seconds`** (600 s by default) for an answer, since long generations are slow;
- **accepts large request bodies** (images);
- **passes the `Authorization` and `X-AM-*` headers** through unchanged (most do by default);
- **keeps `/metrics` private**, or set `AGENTMETER_METRICS_TOKEN` and give Prometheus the token (see the comments in `docker-compose.yml`);
- **is the only thing published:** Redis and port 8080 stay off the public network.

For nginx, the part that matters:

```nginx
location /metrics { return 404; }
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_buffering off;          # streamed answers
    proxy_read_timeout 610s;      # longer than upstream_timeout_seconds
    client_max_body_size 50m;     # images
}
```

## Before you go live

- [ ] Agents reach AgentMeter only through `https://`.
- [ ] Ports 6379, 8080, 8001 and 9090 aren't reachable from outside (`nc -zv` from another machine).
- [ ] `AGENTMETER_ADMIN_TOKEN` is set to a long random value, and `AGENTMETER_METRICS_TOKEN` too if `/metrics` can be reached by anyone but Prometheus.
- [ ] `agentmeter.yaml` has your prices and budgets (the prices in the shipped one were checked on 2026-12-22; check them again).
- [ ] The `caddy-data` volume is kept across upgrades.
