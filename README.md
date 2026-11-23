# mlx-router

**Treat a cluster of Apple Silicon / [mlx-serve](https://github.com/ddalcu/mlx-serve) machines as one fast, resilient LLM endpoint.**

Point your coding agents, IDE plugins, and scripts at a single URL (`http://cluster:11234`). Behind that address, `mlx-router` spreads work across every healthy Mac in your cluster while keeping each conversation pinned to the machine holding its warm KV prefix cache—so multi-turn agent loops hit cached prefixes in milliseconds instead of re-prefilling 60k+ tokens on every turn.

![mlx-router Overview dashboard showing 4 Mac Studio backends, 1m/5m/1h latency windows, and 60-minute cluster traffic](docs/images/dashboard-overview.png)

---

## Why you care

Running multiple `mlx-serve` boxes today forces an ugly trade-off:
- **Point every tool at one Mac** and the rest of your cluster sits idle while one box queues or OOMs.
- **Put a generic round-robin proxy in front** and every turn of a coding agent lands on a different Mac, throwing away the KV prefix cache and paying a full cold prefill on every tool call.

`mlx-router` gives you the best of both worlds with zero changes to your clients:

- **One endpoint, OpenAI & Anthropic compatible** — Works out of the box with Claude Code (`/v1/messages`), OpenAI SDKs, Cursor, Aider, Codex, and `curl` (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/models`).
- **Transparent KV-cache affinity** — Automatically pins each conversation to the backend holding its prefix cache by hashing the `system` prompt, first `user` message, and cache-affecting template parameters (`tools`, `reasoning_effort`, `response_format`, `enable_thinking`, etc.). Branching conversations get distinct `X-Session-Key` chains without clobbering sibling prefixes.
- **Load-aware placement** — New conversations are placed on the healthy backend with the fewest inflight requests, keeping throughput balanced across the cluster as concurrent agents spin up.
- **Automatic failover & memory-refusal re-homing** — Unreachable backends are marked down for 30 s while traffic shifts seamlessly. If a backend rejects a growing context due to GPU memory pressure (`400 memory_refused` / `no_memory`, or a mid-stream refusal), `mlx-router` transparently retries on a node with headroom and re-homes the sticky mapping instead of failing your agent mid-task.
- **Full cluster observability** — Real-time token rates, 5-minute TTFT percentiles and prefix-cache hit rates, live inflight and recent requests with prompt tails, and even direct-to-server traffic that bypassed the router.

---

## How it works

```text
  Claude Code · Cursor · Aider · OpenAI / Anthropic SDKs · curl
                              │
                              │  One URL: http://<router>:11234
                              ▼
                 ┌─────────────────────────┐
                 │       mlx-router        │
                 │                         │
                 │  • Conversation key     │──▶ Warm sticky hit? Stay on same Mac
                 │    + cache-variant hash │──▶ New session? Pick least-inflight Mac
                 │  • Health & OOM retry   │──▶ Connect fail / memory refusal? Re-home
                 │  • Live feed & sampler  │──▶ /dashboard, /stats.json, /backends.json
                 └────┬───────┬───────┬────┘
                      │       │       │  Unbuffered HTTP/1.1 SSE relay
                      ▼       ▼       ▼  (stamps X-DS41-Request-Id & X-DS41-Group)
                  studio1  studio2  studio3 ...
                 mlx-serve mlx-serve mlx-serve
```

- **Streaming safety**: Responses stream chunked without buffering. If a backend drops mid-stream, `mlx-router` closes the client socket without a terminating chunk (so the client sees a real error, never a silently truncated completion) and counts a `cut`; if the client hangs up early, it records `client_gone` without penalizing the backend.
- **Explicit pinning when you need it**: Pass `X-DS41-Pin-Group: S2` to pin a benchmark or batch job to one backend (unknown names return `400`; unreachable pinned backends fail closed with `503`).
- **Internal endpoint isolation**: `/v1/cache*` and `/v1/internal*` always return `404` and are never exposed through the proxy.

---

## Quickstart

### 1. Configure your backends

Copy [`examples/router.json`](examples/router.json) and list your `mlx-serve` instances:

```json
{
  "listen": "0.0.0.0:11234",
  "title": "Mac Studio MLX Cluster",
  "api_key_env": "MLX_ROUTER_API_KEY",
  "backends": [
    {"name": "S1", "url": "http://127.0.0.1:11311",  "box": "studio1", "mem_total_gb": 512},
    {"name": "S2", "url": "http://10.254.12.2:11312", "box": "studio2", "mem_total_gb": 512}
  ]
}
```

### 2. Validate and run

```bash
# Strict config validation (rejects typos / unknown keys with exact dotted path)
python3 -m mlx_router -c router.json --check

# Start the router
MLX_ROUTER_API_KEY="your-router-secret" python3 -m mlx_router -c router.json
```

Or install the `mlx-router` CLI entrypoint with `pip install -e .`.

### 3. Point your clients at one URL

**OpenAI SDK / compatible tools:**
```bash
export OPENAI_BASE_URL="http://127.0.0.1:11234/v1"
export OPENAI_API_KEY="your-backend-or-router-key"
```

**Claude Code / Anthropic SDK:**
```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:11234"
export ANTHROPIC_API_KEY="your-backend-or-router-key"
```

**Verify sticky routing with `curl`:**
```bash
curl -i http://127.0.0.1:11234/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"default","messages":[{"role":"user","content":"Hello cluster"}]}'
```
The response includes `X-DS41-Group: S1` (or whichever backend was picked). Subsequent turns in that conversation automatically return to the same backend to reuse its warm KV cache.

Open **`http://127.0.0.1:11234/dashboard`** to watch your cluster live.

---

## Live Cluster Dashboard

`mlx-router` ships a built-in, four-tab dashboard at `/dashboard` (`GET /` redirects there) with light/dark theme support and isolated per-panel error banners.

### Per-Backend Live Telemetry (`Backends`)
Live decode & prefill throughput computed from `mlx-serve`'s live token gauges over an 8 s window (so rates read accurately mid-stream instead of dropping to zero until a request completes), alongside running/waiting queue depth, GPU utilization, memory footprint, 5-minute TTFT `p50`/`p90`, prefix-cache hit rate, and active sessions:

![mlx-router Backends tab showing live decode/prefill charts, running/waiting queues, GPU and memory curves, TTFT p50/p90, and cache hit rate](docs/images/dashboard-backends.png)

### Live Request Feed & Direct-to-Server Visibility (`Requests`)
Watch every inflight and finished request across the cluster—including cached vs. total prompt tokens, TTFT, total duration, sticky session key, `moved from <group>` re-homing events, and expandable 500-character prompt tails that stay open across refreshes. Below the router table, **Direct to mlx-serve** surfaces requests that hit a backend directly without going through the router (for example, local evals or benchmark harnesses):

![mlx-router Requests tab showing live inflight requests, sticky cache hits, moved-from notes, expanded prompt tail, and direct-to-server requests](docs/images/dashboard-requests.png)

---

## Optional: Built-in 128×64 Cluster Display & Hardware Mirroring

When `"display": {"enabled": true}` is configured, `mlx-router` also drives a 128×64 cluster status board directly in the **Display** tab—and can optionally mirror live frames to a [pixoticker](https://github.com/STRML/pixoticker) LED matrix relay or any ESP32 driver accepting raw RGB888 over HTTP (`POST <url>/frame?fmt=888`).

![mlx-router Display tab showing all five 128x64 pixel layouts across 4 Studios, mirror controls, and live node telemetry](docs/images/dashboard-display.png)

- **Five layouts**: `rows`, `cols`, `quad`, `spark`, and `focus` (click any tile to pin it, or toggle **Auto** to rotate every `rotate_s` seconds).
- **Sampler + agent telemetry**: Works out of the box from `mlx-router`'s own `/metrics.json` sampler, and upgrades seamlessly when [`pixostat` (`board/agent.py`)](docs/agent-setup.md#2-pixostat-node-telemetry-agents-boardagentpy) posts per-Mac GPU temp, system watts, CPU %, and tensor-parallel worker state to `POST /ingest`.
- **Night dimming & learned peaks**: `display.dim` (`"HH:MM-HH:MM@LEVEL[:FLOOR]"`, evaluated in `display.tz`) dims mirrored hardware frames at night while keeping dashboard previews full brightness. Learned rate peaks, pinned layout, and mirror state persist atomically in `display.state_file`.

---

## Lightweight by Design

- **Python 3.9+ standard library only at runtime** — Runs directly on macOS stock `/usr/bin/python3` (3.9.6) as well as Python 3.12+ with zero `pip` runtime dependencies, no Pillow required at runtime, no frontend build step, and no external CDN assets.
- **Strict configuration validation** — Unknown keys fail fast at startup with their exact dotted path (`unknown config key: display.mirror.foo`), preventing silent typos in production.
- **Graceful persistence** — `SIGTERM` / `SIGINT` cleanly flushes both `sticky.file` (preserving warm routing across router restarts) and `display.state_file`.

---

## CLI & Configuration Reference

```text
python3 -m mlx_router [-c CONFIG] [--check] [--version]
```

| Flag | Description |
|---|---|
| `-c`, `--config PATH` | Path to JSON configuration file (required unless `--version`). |
| `--check` | Validate config strictly, print backend count & bind address, and exit `0` (`2` on error). |
| `--version` | Print `mlx-router <version>` and exit `0`. |

All configuration keys with their defaults (from [`mlx_router/config.py`](mlx_router/config.py)):

```json
{
  "listen": "0.0.0.0:11234",
  "title": "mlx-router",
  "api_key_env": "MLX_ROUTER_API_KEY",
  "api_key_file": null,
  "read_timeout_s": 3600,
  "probe_ttl_s": 3,
  "backends": [
    {
      "name": "S1",
      "url": "http://127.0.0.1:11311",
      "box": "studio1",
      "mem_total_gb": 256
    }
  ],
  "sticky": {
    "table_size": 4096,
    "file": null
  },
  "request_log": {
    "path": null,
    "max_mb": 256
  },
  "feed": {
    "size": 1000,
    "prompt_tail_chars": 500
  },
  "sampler": {
    "interval_s": 1,
    "history": 300
  },
  "display": {
    "enabled": false,
    "nodes": ["studio1", "studio2"],
    "layout": "auto",
    "rotate_s": 15,
    "ttl_s": 10,
    "ingest_key_file": null,
    "state_file": null,
    "dim": null,
    "tz": "UTC",
    "mirror": {
      "enabled": false,
      "url": null,
      "key_file": null
    }
  }
}
```

- **Router API key precedence**: Non-empty env var named by `api_key_env` → stripped contents of `api_key_file` → `None`. Secrets are never printed to logs, URLs, `/stats.json`, or unauthenticated `/display/state.json`.
- **`backends[].box` & `mem_total_gb`**: Links each backend to `GET /metrics.json?node=<box>` and fallback display metrics.
- **`request_log.path`**: Optional `0600` JSONL log (rotates to `.1` above `max_mb`) that seeds `/requests.json` on startup.

---

## HTTP API & Auth Model

Protected inspection and control routes use **feed auth**:
- **Loopback peers** (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) are admitted automatically.
- **Remote peers** must send `Authorization: Bearer <router-key>` or `X-Api-Key: <router-key>` (constant-time). Without a configured router key, only loopback is admitted.

> [!WARNING]
> **Same-host reverse proxy caveat:** Feed auth checks the TCP peer address (`client_address[0]`) and ignores `X-Forwarded-For`. Fronting `mlx-router` with nginx, Caddy, or Tailscale Serve on the **same host** makes every external caller arrive from `127.0.0.1`/`::1` (loopback). See [docs/deploy.md](docs/deploy.md#3-reverse-proxy-caveats-x-forwarded-for-warning) for safe deployment patterns.

| Method & Path | Auth | Behavior |
|---|---|---|
| `GET /` | open | `302` redirect to `/dashboard`. |
| `GET /health` | open | `200 {"status":"ok"}` when any backend answers `/health`, else `503`. |
| `GET /stats.json` | open | Cluster uptime, sticky keys/sessions, `1m`/`5m`/`1h` windows, `series_1h`, per-backend counters. |
| `GET /backends.json` | open | Live sampler snapshot (`latest`, `series`, `window_5m`, `sessions`). Never includes `recent_requests`. |
| `GET /requests.json?limit=N` | feed auth | `{now, inflight, recent, seeded, direct}` with bounded `prompt_tail` and direct-to-server rows. |
| `GET /metrics.json?node=BOX` | open (partial) | Proxies `/metrics.json` for backend `BOX` (`404` unknown, `503` down); strips `recent_requests` unless feed auth. |
| `GET /dashboard`, `/dashboard/<file>` | open | Serves static dashboard assets (`html`, `js`, `css`); path traversal returns `404`. |
| `GET /display/state.json` | open (partial) | Display state & mirror status (`mirror.url` & `mirror.last_error` only with feed auth). |
| `GET /display/frame.png?layout=` | open | 128×64 undimmed PNG (`400` invalid layout). |
| `GET /display/frame.rgb?layout=` | open | Raw 24,576-byte undimmed RGB888 frame. |
| `POST /display/select` | feed auth or ingest key | Pin layout (`"auto"` or `"rows"`/`"cols"`/`"quad"`/`"spark"`/`"focus"`). |
| `POST /display/mirror` | feed auth | Toggle hardware frame mirroring (`{"enabled": true \| false}`). |
| `POST /layout` | `X-Api-Key` == ingest key | Alias of `/display/select` for pixoticker scripts (refused if no ingest key configured). |
| `POST /ingest` | `X-Api-Key` == ingest key | Accepts `pixostat` agent telemetry JSON (refused if no ingest key configured). |
| `/display/*`, `/ingest`, `/layout` (display off) | — | Always `404`, **never forwarded** to backends. |
| `/v1/cache*`, `/v1/internal*` | — | Always `404`, **never forwarded** to backends. |
| Any other path | backend auth | Forwarded to selected backend with `X-DS41-Request-Id` and response `X-DS41-Group`. |

---

## Guides & Documentation

- **[Agent Setup Guide](docs/agent-setup.md)** — Connecting Claude Code, Cursor, OpenAI/Anthropic SDKs, setting up `pixostat` (`board/agent.py`) Mac LaunchDaemons, and a complete automated setup runbook.
- **[Production Deployment Guide](docs/deploy.md)** — `0600` secret files, macOS `launchd` service plist, reverse-proxy security rules, shadow deployment alongside `ds41-router.py`, and ESP32/pixoticker relay mirroring.
- **[Example Configuration](examples/router.json)** — Two-Studio starter config with request logging, night dimming, and relay mirroring.
- **[Architecture & Contracts](docs/plan.md)** — Module boundaries, schemas, and verification gates.

---

## Development & Testing

```bash
# Run full suite on macOS stock Python 3.9
/usr/bin/python3 -m unittest discover -s tests -v

# Run full suite on Python 3.12+
python3.12 -m unittest discover -s tests -v
```

The test suite covers unit tests, 60 byte-for-byte golden display parity fixtures (regenerable via `tests/fixtures/display/make_golden.py` using Pillow), static + Node VM dashboard checks, and live subprocess E2E tests.
