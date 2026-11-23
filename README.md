# mlx-router

**A sticky, OpenAI- and Anthropic-compatible proxy, live web dashboard, and 128×64 pixel cluster display for [mlx-serve](https://github.com/ddalcu/mlx-serve) backends.**

- **Zero runtime dependencies** — Python 3.9+ standard library only (runs directly on stock macOS `/usr/bin/python3` 3.9.6 as well as Python 3.12+; no frontend build step, no CDN, no Pillow at runtime).
- **Prefix-cache-aware sticky routing** — pins conversations by system + first user message and cache-variant hash, balances new sessions by least-inflight, and automatically retries/re-homes on GPU memory refusals.
- **Real-time web dashboard (`/dashboard`)** — Overview, Backends (live 8 s token-rate & hardware charts, 5 m TTFT & prefix-cache hit tiles), Requests (router inflight/recent feed with bounded prompt tails + direct-to-server ring), and Display gallery.
- **Built-in 128×64 pixel display** — renders all five [pixoticker](https://github.com/STRML/pixoticker) cluster layouts (`rows`, `cols`, `quad`, `spark`, `focus`) in pure Python with byte-for-byte parity, fed by `/ingest` node agents or the backend sampler, and optionally mirrored to a pixoticker relay or any ESP32 HTTP receiver.

---

## Architecture

```text
  LLM clients & coding agents              pixostat node agents (each Mac)
  (OpenAI / Anthropic / curl)              (GPU, mem, temp, watts, CPU, TP)
              │                                           │
              │ POST /v1/{chat/completions,messages,...}  │ POST /ingest (X-Api-Key)
              ▼                                           ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │                              mlx-router                                   │
  │                                                                           │
  │  Sticky Router & Proxy      Request Feed & Log      Backend Sampler       │
  │  • LRU sticky table         • Inflight + recent     • 1 Hz /metrics.json  │
  │  • Least-inflight pick      • Bounded prompt tail   • 8 s live-gauge TPS  │
  │  • Memory-refusal re-home   • Direct-to-server ring • 5 m TTFT / hit rate │
  │  • X-DS41-Request-Id        • 0600 JSONL rotation                         │
  │                                                                           │
  │  Web Dashboard (/dashboard)             128×64 Display Engine (/display)  │
  │  • Overview / Backends / Requests /     • rows, cols, quad, spark, focus  │
  │    Display tabs (light & dark)          • Learned peaks + night dimming   │
  └───────────────┬──────────────────────────────────────────┬────────────────┘
                  │                                          │
                  │ HTTP/1.1 streaming relay                 │ POST /frame?fmt=888
                  ▼                                          │ (24,576 B RGB888,
        mlx-serve backends                                   │  on change only)
    (S1/studio1, S2/studio2, ...)                            ▼
                                                   pixoticker relay / ESP32
```

---

## Quickstart

### 1. Install (or run from checkout)

```bash
# Editable install (exposes the `mlx-router` console script)
pip install -e .

# Or run directly without installing (Python 3.9+)
python3 -m mlx_router --version
```

### 2. Configure & validate

Copy [`examples/router.json`](examples/router.json), adjust your backend URLs/boxes, and validate strictly before starting:

```bash
cp examples/router.json router.json
python3 -m mlx_router -c router.json --check
```

`--check` validates every key, type, range, URL, timezone, and dim spec without binding a port (exit `0` on success, `2` on error).

### 3. Run

```bash
MLX_ROUTER_API_KEY="your-router-secret" python3 -m mlx_router -c router.json
```

### 4. Verify & open the dashboard

- Open **`http://127.0.0.1:11234/dashboard`** (`GET /` redirects to `/dashboard`).
- Smoke-test routing and inspect the sticky group header (`X-DS41-Group`):

```bash
curl -i http://127.0.0.1:11234/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "default",
    "messages": [{"role": "user", "content": "Hello from mlx-router"}]
  }'
```

Look for `X-DS41-Group: S1` in the response headers; repeating the same conversation routes back to `S1` to hit its warm KV prefix cache.

---

## Core Capabilities

### Sticky Routing & Failure Handling
- **Conversation affinity**: Computes a SHA-256 conversation key from the `system` message(s) and first `user` message (or `prompt` prefix for completions), plus a message-chain and cache-variant hash (`tools`, `response_format`, `enable_thinking`, `reasoning_effort`, etc.) so branched conversations keep distinct `X-Session-Key` sessions.
- **Least-inflight placement**: New keys go to the healthy backend with the fewest inflight requests (breaking ties deterministically). Backends whose TCP connect fails are marked down for 30 s while traffic shifts to remaining healthy backends.
- **Memory-refusal retry & re-home**: If a backend returns a memory refusal (`400` with `memory_refused` / `no_memory` / `import_no_room`, or an SSE refusal), the router retries on another live backend and re-homes the sticky key; if all backends refuse, it returns the refusal and restores the prior mapping.
- **Unbuffered streaming relay**: SSE streams pass through chunked without buffering. A mid-stream backend failure cuts the chunked response cleanly (no terminating `0\r\n\r\n`) and increments `cut`; client hangups increment `client_gone` without blaming the backend.
- **Headers & pinning**: Every forwarded request is stamped with `X-DS41-Request-Id` (for `mlx-serve`'s `recent_requests` ring correlation) and responses carry `X-DS41-Group`. Clients may force a backend with `X-DS41-Pin-Group: <name>` (unknown group returns `400`; unavailable pinned group fails closed).
- **Internal route isolation**: `/v1/cache*` and `/v1/internal*` always return `404` and are never forwarded.

### Live Web Dashboard (`/dashboard`)
Pure vanilla HTML/CSS/JS served straight from [`mlx_router/dashboard/`](mlx_router/dashboard/) with light/dark theme toggle (`Auto` / `Light` / `Dark`) and isolated per-panel error banners (a failing endpoint never stalls other tabs):

| Tab | What it shows |
|---|---|
| **Overview** | Cluster title, uptime, inflight & routed totals, sticky keys/sessions, rolling `1m` / `5m` / `1h` latency & error windows, 1-hour traffic bar chart (`series_1h`), and per-backend status cards. |
| **Backends** | HTML5 `<canvas>` live charts per backend (`decode_tps`, `prefill_tps`, `running`/`waiting`, GPU %, memory GB), 5-minute TTFT `p50`/`p90` & prefix-cache hit-rate tiles, and active sessions table. |
| **Requests** | Live `inflight` + `recent` router requests alongside each backend's **Direct to mlx-serve** table (requests that bypassed the router). Expandable prompt tails stay open across refreshes; 401 triggers an inline API key drawer stored in `sessionStorage` with an in-memory fallback when storage is denied. |
| **Display** | Live gallery of all 5 rendered 128×64 PNG layouts (`image-rendering: pixelated`). Click any tile to pin it (`POST /display/select`), toggle **Auto** rotation, toggle **Mirror** (`POST /display/mirror`) with delivery counters, and inspect live node metrics. Shows a clean disabled state when `display.enabled` is `false`. |

### Built-in 128×64 Pixel Display & Mirroring
When `display.enabled` is `true`, `mlx-router` runs a 1 Hz render loop over the first four `display.nodes`:
- **Five layouts**: `rows`, `cols`, `quad`, `spark`, `focus` — or `"auto"` to rotate every `display.rotate_s` seconds.
- **Color-coded metrics**: Cyan GPU (`G`), violet memory (`M`, red above 90%), blue CPU (`C`), green decode (`D`), amber prefill (`P`), neutral watts (`W`), white/amber/red temperature (`C`).
- **Two data sources**: A fresh [`pixostat` agent](docs/agent-setup.md#2-pixostat-node-telemetry-agents-boardagentpy) report via `POST /ingest` wins whole for that node until `display.ttl_s` expires; otherwise `mlx-router` falls back to its backend sampler for the backend whose `box` matches the node name. Agent-only nodes (such as tensor-parallel workers) are supported seamlessly.
- **Learned peaks & persistence**: Focus-view range bars learn each node's sustained peak (3-sample hold, 3-day half-life decay, keyed by node and TP width) and persist alongside the pinned layout and mirror toggle in `display.state_file` (written atomically).
- **Night dimming (`display.dim` & `display.tz`)**: Optional `"HH:MM-HH:MM@LEVEL[:FLOOR]"` schedule (e.g. `"20:00-07:30@0.25"`, default floor `40`) evaluated in `display.tz`. Dimming applies **only to mirrored frames** — dashboard previews (`/display/frame.png`) and `/display/frame.rgb` are always full brightness.
- **HTTP frame mirroring (`display.mirror`)**: Posts raw 24,576-byte RGB888 frames (`128 × 64 × 3`) to `<url>/frame?fmt=888` only when pixels change, attaching `X-Api-Key` from `key_file` when set. Redirects (`3xx`) are never followed.

---

## CLI Reference

```text
python3 -m mlx_router [-c CONFIG] [--check] [--version]
```

| Flag | Description |
|---|---|
| `-c`, `--config PATH` | Path to the JSON configuration file (required unless `--version`). |
| `--check` | Parse and strictly validate the config, print summary, and exit `0` (`2` on error). |
| `--version` | Print `mlx-router <version>` and exit `0`. |

Sending `SIGTERM` or `SIGINT` triggers a graceful shutdown that flushes `sticky.file` and `display.state_file`.

---

## Configuration Reference

`mlx-router` uses **strict validation**: any unknown key raises a `ConfigError` naming its exact dotted path (e.g. `unknown config key: display.mirror.foo` or `unknown config key: backends[0].extra`).

All keys and their defaults (from [`mlx_router/config.py`](mlx_router/config.py)):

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

### Field Notes
- **Router API key precedence**: Non-empty env var named by `api_key_env` → stripped contents of `api_key_file` → `None` (no key configured). Secrets are never printed to logs, URLs, `/stats.json`, or unauthenticated `/display/state.json`.
- **`backends[]`**: Non-empty list with unique `name` and valid `http://` or `https://` `url`. `box` links a backend to `GET /metrics.json?node=<box>` and fallback display metrics; `mem_total_gb` enables memory-percentage rendering from sampler data.
- **`sticky.file`**: When set, saves the sticky LRU table atomically every 60 s and on shutdown, reloading on restart.
- **`request_log.path`**: Writes one JSON line per finished `POST` (mode `0600`, rotates to `.1` above `max_mb`) and seeds `/requests.json` on startup.
- **`sampler`**: Polls `/metrics.json` on each backend in a background thread with a per-fetch timeout of `interval_s`. Live decode/prefill rates come from `gauges.generation_tokens_live` and `gauges.prefill_tokens_live` over an 8 s window so rates stay non-zero mid-stream; 5-minute TTFT percentiles and cache hit rate automatically reset on server restart.

---

## HTTP Surface & Auth Model

### Feed Auth
Protected telemetry and control endpoints use **feed auth**:
- **Loopback peers** (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) are admitted automatically.
- **Remote peers** must send `Authorization: Bearer <router-key>` or `X-Api-Key: <router-key>` (compared in constant time). With no router key configured, only loopback is admitted.

> [!WARNING]
> **Same-host reverse proxy caveat:** Feed auth inspects the TCP socket peer address (`client_address[0]`) and ignores `X-Forwarded-For`. Placing nginx, Caddy, or Tailscale Serve on the **same host** makes every proxied request arrive from `127.0.0.1`/`::1`, granting loopback feed auth to all external callers. See [docs/deploy.md](docs/deploy.md#3-reverse-proxy-caveats-x-forwarded-for-warning) before fronting `mlx-router` with a reverse proxy.

### Route Table

| Method & Path | Auth | Behavior |
|---|---|---|
| `GET /` | open | `302` redirect to `/dashboard`. |
| `GET /health` | open | `200 {"status":"ok"}` if any backend answers `/health`, else `503`. |
| `GET /stats.json` | open | Router title, uptime, sticky keys/sessions, `1m`/`5m`/`1h` windows, `series_1h`, per-backend counters. |
| `GET /backends.json` | open | Sampler snapshot (`latest`, `series`, `window_5m`, `sessions`). Never includes `recent_requests`. |
| `GET /requests.json?limit=N` | feed auth | `{now, inflight, recent, seeded, direct}` including bounded `prompt_tail` and direct-to-server rows. |
| `GET /metrics.json?node=BOX` | open (partial) | Proxies `/metrics.json` from the backend whose `box` is `BOX` (`404` unknown, `503` unreachable). Strips `recent_requests` unless caller has feed auth. Bare `/metrics.json` forwards normally. |
| `GET /dashboard`, `/dashboard/<file>` | open | Serves dashboard assets (`html`, `js`, `css`). Traversal attempts return `404`. |
| `GET /display/state.json` | open (partial) | Display layout, rotation, dim factor, node states, mirror counters (`mirror.url` & `mirror.last_error` only with feed auth). |
| `GET /display/frame.png?layout=` | open | 128×64 PNG (undimmed, cached per tick & layout; `400` on unknown layout). |
| `GET /display/frame.rgb?layout=` | open | Raw 24,576-byte RGB888 frame (undimmed). |
| `POST /display/select` | feed auth or ingest key | `{"layout": "auto" \| "rows" \| "cols" \| "quad" \| "spark" \| "focus"}`. |
| `POST /display/mirror` | feed auth | `{"enabled": true \| false}`. |
| `POST /layout` | `X-Api-Key` == ingest key | Alias of `/display/select` for existing pixoticker board scripts (refused when no ingest key is configured). |
| `POST /ingest` | `X-Api-Key` == ingest key | Accepts `pixostat` agent JSON (refused when no ingest key is configured). |
| `/display/*`, `/ingest`, `/layout` (display off) | — | Always `404`, **never forwarded** to backends. |
| `/v1/cache*`, `/v1/internal*` | — | Always `404`, **never forwarded** to backends. |
| Any other path | backend auth | Forwarded to selected backend with `X-DS41-Request-Id` and response `X-DS41-Group`. |

---

## Guides & Documentation

- **[Agent Setup Guide](docs/agent-setup.md)** — Connecting AI coding agents & OpenAI/Anthropic SDKs, setting up `pixostat` (`board/agent.py`) Mac telemetry daemons, and an automated agent runbook for provisioning & verifying `mlx-router`.
- **[Production Deployment Guide](docs/deploy.md)** — Key generation & `0600` permissions, macOS `launchd` service plist, reverse-proxy security rules, shadow deployment beside `ds41-router.py`, and ESP32/pixoticker relay mirroring.
- **[Example Configuration](examples/router.json)** — Ready-to-adapt two-Studio config with request logging, night dimming, and relay mirroring.
- **[v1 Design & Contracts](docs/plan.md)** — Module ownership, data schemas, and verification gates.

---

## Development & Testing

Run the full test suite (unit tests, 60 byte-for-byte golden display parity tests, static & Node VM dashboard checks, and live subprocess E2E tests) on Python 3.9 and 3.12:

```bash
# macOS stock Python 3.9
/usr/bin/python3 -m unittest discover -s tests -v

# Python 3.12+
python3.12 -m unittest discover -s tests -v
```

### Regenerating display golden fixtures
Golden `.rgb` fixtures in [`tests/fixtures/display/`](tests/fixtures/display/) are generated against pinned pixoticker commit `7dca062da807bb26c5f3e7f80ae1b11d4dabb602` using Pillow (dev-only; runtime & tests require zero Pillow):

```bash
python3 tests/fixtures/display/make_golden.py --pixoticker-dir /path/to/pixoticker
```

### Package layout

```text
mlx_router/
  __main__.py, cli.py   CLI entrypoint (`python3 -m mlx_router`)
  config.py, util.py    strict JSON schema validation, loopback/secret/atomic helpers
  server.py             wires config -> Router, Sampler, DisplayService, HTTP server
  router.py, sticky.py  sticky LRU routing, refusal re-homing, 1m/5m/1h stats & persistence
  proxy.py              HTTP/1.1 route table, streaming relay, static dashboard serving
  feed.py, auth.py      RequestLog, RequestFeed, bounded prompt_tail, UsageTail, feed_allowed
  direct.py             parallel direct-to-server recent_requests cache
  sampler.py            1 Hz /metrics.json sampler, live-gauge Rates, 5m windows
  display/              pure-Python 128x64 canvas, PNG encoder, 5 layouts, board, peaks, dimmer, sink
  dashboard/            vanilla HTML/CSS/JS live dashboard (no build step, no CDN)
tests/                  unit tests, stubs, 60 golden RGB fixtures, and full E2E subprocess suite
```
