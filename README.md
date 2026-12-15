# mlx-router

**Treat a cluster of Apple Silicon / [mlx-serve](https://github.com/ddalcu/mlx-serve) machines as one fast, self-healing LLM endpoint.**

Point your coding agents, IDE plugins, and scripts at a single URL (`http://cluster:11234`). Behind that address, `mlx-router` - a single Rust binary (~6.5 MB, ~35 MB RSS, zero runtime dependencies) - spreads work across every healthy Mac in your cluster, keeps each conversation pinned to its warm KV prefix cache, migrates live KV caches peer-to-peer over **Thunderbolt 5 RDMA**, and orchestrates live **4x TP1 <-> 2x TP2 <-> TP4** cluster switching without dropping clients.

![mlx-router Overview dashboard showing 4 Mac Studio backends, 128x64 Pixoticker mirror, generation and prompt speed charts, Thunderbolt 5 RDMA mesh, live and recent requests, and 60-minute cluster traffic](docs/images/dashboard-overview.png)

---

## Why you care

Running multiple `mlx-serve` boxes today forces ugly trade-offs:
- **Point every tool at one Mac** and the rest of your cluster sits idle while one box queues or OOMs.
- **Put a generic round-robin proxy in front** and every turn of a coding agent lands on a different Mac, throwing away the KV prefix cache and paying a full cold prefill on every tool call.
- **Run TP4 for single-user speed** and you're stuck when multiple agents spin up—or you lose warm KV caches every time a box drains, restarts, or rebalances.

`mlx-router` v2 handles the entire lifecycle in one binary with zero changes to your clients:

- **One endpoint, OpenAI & Anthropic compatible** — Works out of the box with Claude Code (`/v1/messages`), OpenAI SDKs, Cursor, Aider, Codex, and `curl` (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/models`).
- **Transparent KV-cache affinity & branching** — Pins each conversation to the backend holding its prefix cache by hashing the `system` prompt, first `user` message, and cache-affecting template parameters (`tools`, `reasoning_effort`, `response_format`, `enable_thinking`, etc.). Branching conversations get distinct `X-Session-Key` chains without clobbering sibling prefixes.
- **Direct peer-to-peer Thunderbolt 5 RDMA KV-cache transfer** — When a session moves to another Studio (failover, memory refusal, drain/borrow evacuation, or rebalancing), `mlx-router` acts purely as the 1 KB HTTP control plane while `src` and `dst` `mlx-serve` instances transfer KV-cache pages directly over their cabled TB5 `rdma_en*` link—zero router hops, zero kernel socket copies—with automatic fallback to buffered HTTP `relay` for unmodified `mlx-serve` builds.
- **Live 4x TP1 <-> 2x TP2 <-> TP4 switching and 3-tier admission holds** - Automatically steps between 4x TP1, paired 2x TP2 (`P12`/`P34`), and 4-way TP4 (`T4`) based on active branch demand (`SwitchController`), quiescing RDMA QPs before `jaccl` group formation and holding callers in `AdmissionQueue` across transitions, large prompts, ablation requests, or borrowed boxes.
- **Proactive evacuation, rebalancing & stall recovery** — Background `Mover` drains stopped/borrowed boxes and rebalances hot nodes; `ProgressWatchdog` watches live token progress counters (decode + prefill) and orders atomic `restart.<box>` recovery if an instance hangs.
- **Built-in live dashboard & 128×64 pixel display** — Embedded web UI at `/dashboard` (zero external assets, zero CDN) plus a pure-Rust 128×64 cluster status board that can mirror to a [pixoticker](https://github.com/STRML/pixoticker) / ESP32 LED matrix.

---

## How it works

### Request routing & proxy path

```text
  Claude Code · Cursor · Aider · OpenAI / Anthropic SDKs · curl
                              │
                              │  One URL: http://<router>:11234
                              ▼
                 ┌──────────────────────────────────┐
                 │        mlx-router (Rust)         │
                 │                                  │
                 │  • Conversation key + variant    │──▶ Warm sticky hit? Stay on same Mac
                 │  • AdmissionQueue & SwitchCtrl   │──▶ Hold cleanly across TP1 ↔ TP4 / recovery
                 │  • Mover & PeerFetch (TB5 RDMA)  │──▶ Migrate warm KV cache before/on re-home
                 │  • ProgressWatchdog & Sampler    │──▶ /dashboard, /stats.json, /backends.json
                 └────┬───────────┬───────────┬─────┘
                      │           │           │  Unbuffered HTTP/1.1 SSE relay
                      ▼           ▼           ▼  (stamps X-DS41-Request-Id & X-DS41-Group)
                  studio1     studio2     studio3 ...
                 mlx-serve   mlx-serve   mlx-serve
```

### Direct Thunderbolt 5 RDMA KV-cache migration

When `cluster.enabled` and `cluster.peer_fetch.enabled` are active, the router coordinates single-flight KV transfers without touching cache bytes on the data path:

```text
                       ┌──────────────────────────────┐
                       │      mlx-router (Rust)       │
                       │  Control plane only (~1 KB)  │
                       │  • Single-flight dedup       │
                       │  • Fresh /props + link map   │
                       │  • Inflight barrier & unpin  │
                       └──────┬────────────────┬──────┘
          1. POST /v1/cache/  │                │ 2. POST /v1/cache/
             rdma/offer       │                │    rdma/pull (ticket)
                              ▼                ▼
                     ┌─────────────┐      ┌─────────────┐
                     │ mlx-serve A │══════│ mlx-serve B │
                     │  (src box)  │ RDMA │  (dst box)  │
                     └─────────────┘ READ └─────────────┘
                       Direct TB5 RDMA (rdma_enX ↔ rdma_enY)
                       3. DELETE /v1/cache/rdma/offer/{id}?clean=1|0
```

- **Two-tier transport ladder (`auto` / `rdma` / `relay`)**: Probes `GET /props` for `cache_transfer.{enabled, http, rdma}` and `server_version`, and uses direct TB5 RDMA whenever a configured `rdma_links` pair exists and `cache_transfer.rdma` is true. Automatically falls back to 2 MB buffered HTTP `relay` (`POST /v1/cache/export` → `POST /v1/cache/import`) if either endpoint lacks RDMA routes (`404`/`501`) or has no direct link. Uses `cluster.cache_transfer_key_file` (when configured) as `Authorization: Bearer <key>` on `/v1/cache/*`.
- **Strict terminal vs. fallback classification**: `400 import_no_room` / `507` / `memory_refused`, `cache_miss`, `409` duplicate, `409 mixed_build` / `409 version_mismatch`, and `422` never waste bandwidth falling back to relay.
- **DMA-safe unpinning**: `OfferPinGuard` holds backend `inflight` guards across Step 3 `DELETE` unpin (including detached async `Drop` cleanup on cancelled futures), sending `?clean=1` only on clean completion or pre-DMA rejections and `?clean=0` on `5xx`/timeouts so `src` quarantines pinned pages until `offer.expires_ms`.
- **TP4 QP coexistence**: `SwitchController` calls `POST /v1/cache/rdma/quiesce` after `begin_hold_if_idle()` succeeds and before sending `drain`/`tp4`/`join` so `jaccl` TP4 QPs never collide with KV-transfer QPs.
- **Streaming & isolation guarantees**: Unbuffered chunked SSE relay; backend drops mid-stream deliberately abort the chunked stream without a terminating chunk (`cut`) so clients never see silent truncation; client hang-ups record `client_gone` without penalizing the backend; `/v1/cache*` and `/v1/internal*` always return `404` externally.

---

## Quickstart

### 1. Build the Rust binary

Requires Rust 1.92+ (`cargo`):

```bash
cargo build --release
# Produces ./target/release/mlx-router (~4.5 MB stripped binary, ~6 MB RSS)
```

> **Note:** The original Python 3.9+ standard-library runtime (`python3 -m mlx_router`) remains in-tree for standalone v1 routing/display/dashboard use (without v2 cluster switching or TB5 RDMA).

### 2. Configure your cluster

Copy [`examples/router.json`](examples/router.json) and list your `mlx-serve` instances (add `"cluster": {"enabled": true, ...}` when you want TB5 RDMA transfers, `Mover`, TP1↔TP4 switching, or `ProgressWatchdog`):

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

### 3. Validate and run

```bash
# Strict config validation (rejects typos / unknown keys with exact dotted path)
./target/release/mlx-router -c router.json --check

# Start the router
MLX_ROUTER_API_KEY="your-router-secret" ./target/release/mlx-router -c router.json
```

### 4. Point your clients at one URL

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
The response includes `X-DS41-Group: S1` (or whichever backend was picked). Subsequent turns in that conversation automatically return to the same backend to reuse its warm KV cache. Pass `X-DS41-Pin-Group: S2` to pin a benchmark or batch job to one backend (unknown names return `400`; unreachable pinned backends fail closed with `503`).

Open **`http://127.0.0.1:11234/dashboard`** to watch your cluster live.

---

## Live Cluster Dashboard

`mlx-router` embeds a five-tab dashboard (`Overview`, `Backends`, `Requests`, `Stats`, `Display`) directly inside the binary at `/dashboard` (`GET /` redirects there) with light/dark theme support, strict safe-DOM rendering (`createElement`/`textContent` only, zero `innerHTML`), and isolated per-panel error banners.

- **Overview and telemetry**: Cluster summary bar with inline 128×64 Pixoticker mirror, per-node Studio cards showing silicon metadata (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), decode/prefill rates, GPU/CPU/memory bars, temps/watts, cache hit ring, Latch lease state, and active sessions. Below the node cards, a draggable and resizable 12-column grid (powered by bundled `react-grid-layout/core`, zero React, with lock/reset controls and a full-width Requests toggle) arranges the **Generation speed** area chart (Aggregate / Per Node), **Prompt speed** lollipop chart (one point per finished request), **Thunderbolt 5 Mesh & Cluster Mode** (`TP1`/`TP2`/`TP4`, RDMA vs. relay transfers, `SwitchController` / `AdmissionQueue`), **Cluster Traffic & TTFB** (`60m` volume + `1m`/`5m`/`1h` TTFB whiskers), and **Live & Recent Requests** (live `Prefilling M/N` and fixed-width `Generating N tok` step pills, smart conversation labels, click-to-expand previews, and **Follow conversation** auto-tracking across shared-cache turns).
- **Backends, Requests, and Stats**: Per-backend live decode/prefill/queue/GPU/memory charts; a full-width **Active Requests** table fusing live SSE relay progress with backend `sessions[]` telemetry alongside searchable recent and direct-to-server rows; and a SQLite-backed **Stats** history view (`5m` through `lifetime`, filterable by model, swarm, and session). Protected inspection routes use `Authorization: Bearer` / `X-Api-Key`; the key persists in `localStorage` and a `401` surfaces an inline **Add API key** button.
- **Optional 128x64 display and Pixoticker controls**: Inline Pixoticker controls on Overview appear only when `"display": {"enabled": true}` is configured.

## Optional: Built-in 128×64 Cluster Display & Hardware Mirroring

When `"display": {"enabled": true}` is configured, `mlx-router` drives a pure-Rust 128×64 cluster status board (byte-for-byte identical across all 60 golden `.rgb` fixtures) and can mirror live frames to a [pixoticker](https://github.com/STRML/pixoticker) LED matrix relay or any ESP32 driver accepting raw RGB888 over HTTP (`POST <url>/frame?fmt=888`).

- **Five layouts**: `rows`, `cols`, `quad`, `spark`, and `focus` (click any tile to pin, or toggle **Auto** to rotate every `rotate_s` seconds).
- **Sampler + built-in node agent (`mlx-router agent`)**: Works out of the box from `/metrics.json` sampling, and upgrades when [`mlx-router agent`](docs/agent-setup.md#2-node-telemetry-agent-mlx-router-agent) runs on each node to post GPU %, CPU %, memory %, whole-board watts (`PD0R`/`PSTR` SMC), GPU temperature (SMC `Tg*` / `latch sensors`), hardware specs (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), Latch leases, and TP worker `follows` state to `POST /ingest`.
- **Night dimming and learned peaks**: Supports static schedules (`display.dim`, `"HH:MM-HH:MM@LEVEL[:FLOOR]"` with IANA timezone `display.tz`) and optional live Home Assistant WebSocket night-mode dimming (`display.ha_dim`, subscribing to room lights + `sun_entity` with automatic fallback to `display.dim` when stale). Learned rate peaks, pinned layout, and mirror state persist atomically (`0600`) in `display.state_file`.

---

## CLI & Configuration Reference

```text
mlx-router [-c CONFIG] [--check] [--version]
```

| Flag | Description |
|---|---|
| `-c`, `--config PATH` | Path to JSON configuration file (required unless `--version`). |
| `--check` | Validate config strictly (rejecting unknown keys with dotted paths), verify secrets, and exit `0` (`2` on error). |
| `--version` | Print `mlx-router <version>` and exit `0`. |

Full configuration schema with defaults (from [`src/config.rs`](src/config.rs)):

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
      "mem_total_gb": 256,
      "chip": "M5 Ultra",
      "cpu_cores": 30,
      "gpu_cores": 64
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
    "ha_dim": null,
    "mirror": {
      "enabled": false,
      "url": null,
      "key_file": null
    }
  },
  "cluster": {
    "enabled": false,
    "layout_dir": "~/.mlx-router/layout",
    "internal_key_file": null,
    "cache_transfer_key_file": null,
    "backend_api_key_file": null,
    "members": null,
    "node_addrs": {
      "studio1": "127.0.0.1",
      "studio2": "10.254.12.2",
      "studio3": "10.254.13.3",
      "studio4": "10.254.14.4"
    },
    "rdma_links": [
      {"a": "studio1", "a_dev": "rdma_en2",  "a_ip": "10.254.12.1", "b": "studio2", "b_dev": "rdma_en2",  "b_ip": "10.254.12.2"},
      {"a": "studio1", "a_dev": "rdma_en13", "a_ip": "10.254.13.1", "b": "studio3", "b_dev": "rdma_en13", "b_ip": "10.254.13.3"},
      {"a": "studio1", "a_dev": "rdma_en3",  "a_ip": "10.254.14.1", "b": "studio4", "b_dev": "rdma_en13", "b_ip": "10.254.14.4"},
      {"a": "studio2", "a_dev": "rdma_en4",  "a_ip": "10.254.23.2", "b": "studio3", "b_dev": "rdma_en2",  "b_ip": "10.254.23.3"},
      {"a": "studio2", "a_dev": "rdma_en3",  "a_ip": "10.254.24.2", "b": "studio4", "b_dev": "rdma_en2",  "b_ip": "10.254.24.4"},
      {"a": "studio3", "a_dev": "rdma_en4",  "a_ip": "10.254.34.3", "b": "studio4", "b_dev": "rdma_en3",  "b_ip": "10.254.34.4"}
    ],
    "window_ports": [11311, 11312, 11313, 11314],
    "peer_fetch": {
      "enabled": true,
      "transport": "auto",
      "timeout_s": 30,
      "offer_grace_ms": 5000,
      "min_bytes_per_s": 1000000
    },
    "mover": {
      "enabled": true,
      "interval_s": 2,
      "max_concurrent": 1
    },
    "switcher": {
      "enabled": false,
      "leader": "S1",
      "up_stable_s": 10,
      "calm_s": 120,
      "backoff_s": 120,
      "hold_max_s": 4.5,
      "hold_s": 30,
      "down_drain_s": 60,
      "recover_hold_s": 120,
      "recover_hold_max": 32,
      "tp2_floor_mib": 16384,
      "tp4_floor_mib": 16384,
      "groups": null
    },
    "watchdog": {
      "enabled": true,
      "poll_s": 5,
      "stall_s": 120,
      "prefill_stall_s": 300
    }
  }
}
```

- **Hardware auto-detection**: `backends[].mem_total_gb`, `chip`, `cpu_cores`, and `gpu_cores` are optional overrides. When omitted, `mlx-router` auto-detects local hosts via OS probes (`sysctl`/`ioreg` on macOS, `/proc` on Linux), probes remote backends via `/props` and `/metrics.json`, and merges hardware telemetry reported by node agents on `/ingest`.
- **3-state adaptive TP2/TP4 groups**: When all four backends `S1`..`S4` are configured, set `cluster.switcher.groups` to map group names (`P12`, `P34`, `T4`) to `{"members": [...], "coordinator": "<ip>:<port>"}`.

- **Router API key precedence**: Non-empty env var named by `api_key_env` → stripped contents of `api_key_file` → `None`. Secrets (`api_key`, `internal_key`, `ingest_key`, `mirror.key_file`) are never printed to logs, URLs, `/stats.json`, or unauthenticated `/display/state.json`.
- **Atomic `0600` persistence**: `requests.jsonl` (rotates to `.1` above `max_mb`), `sticky.file`, `display.state_file`, and `layout_dir/switch.n` are written atomically with mode `0600`. `SIGTERM` / `SIGINT` cleanly drains and flushes `sticky.file` and `display.state_file`.
- **Layout control files (`cluster.layout_dir`)**: Plain filesystem markers (`switch.on`, `fetch.on`, `drain.<box>`, `borrow.<box>`, `restart.<box>`, `switch.n`) match `ds41-tp2x2.sh` directly with zero split-brain.

---

## HTTP API & Auth Model

Protected inspection and control routes use **feed auth**:
- **Loopback peers** (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) are admitted automatically.
- **Remote peers** must send `Authorization: Bearer <router-key>` or `X-Api-Key: <router-key>` (constant-time). Without a configured router key, only loopback is admitted.

> [!WARNING]
> **Same-host reverse proxy caveat:** Feed auth checks the raw TCP peer address and ignores `X-Forwarded-For`. Fronting `mlx-router` with nginx, Caddy, or Tailscale Serve on the **same host** makes every external caller arrive from `127.0.0.1`/`::1` (loopback). See [docs/deploy.md](docs/deploy.md#3-reverse-proxy-caveats-x-forwarded-for-warning) for safe deployment patterns.

| Method & Path | Auth | Behavior |
|---|---|---|
| `GET /` | open | `302` redirect to `/dashboard`. |
| `GET /health` | open | `200 {"status":"ok"}` when any backend answers `/health`, else `503`. |
| `GET /stats.json`, `GET /router.json` | open | Cluster uptime, sticky keys/sessions, `1m`/`5m`/`1h` windows, `series_1h`, per-backend counters, and `cluster` telemetry when enabled. |
| `GET /backends.json` | open | Live sampler snapshot (`latest`, `series`, `window_5m`, `sessions`). Never includes `recent_requests`. |
| `GET /requests.json?limit=N` | feed auth | `{now, inflight, recent, seeded, direct}` with bounded `prompt_tail` and direct-to-server rows. |
| `GET /metrics.json?node=BOX` | open (partial) | Proxies `/metrics.json` for backend `BOX` (`404` unknown / `follows` on TP worker, `503` down); strips `recent_requests` unless feed auth. |
| `GET /dashboard`, `/dashboard/<file>` | open | Serves embedded dashboard assets (`html`, `js`, `css`); path traversal returns `404`. |
| `GET /display/state.json` | open (partial) | Display state & mirror status (`mirror.url` & `mirror.last_error` only with feed auth). |
| `GET /display/frame.png?layout=` | open | 128×64 undimmed PNG (`400` invalid layout). |
| `GET /display/frame.rgb?layout=` | open | Raw 24,576-byte undimmed RGB888 frame. |
| `POST /display/select` | feed auth or ingest key | Pin layout (`"auto"` or `"rows"`/`"cols"`/`"quad"`/`"spark"`/`"focus"`). |
| `POST /display/mirror` | feed auth | Toggle hardware frame mirroring (`{"enabled": true \| false}`). |
| `POST /layout` | `X-Api-Key` == ingest key | Alias of `/display/select` for pixoticker scripts (refused if no ingest key configured). |
| `POST /ingest` | `X-Api-Key` == ingest key | Accepts `mlx-router agent` telemetry JSON (refused if no ingest key configured). |
| `/display/*`, `/ingest`, `/layout` (display off) | — | Always `404`, **never forwarded** to backends. |
| `/v1/cache*`, `/v1/internal*` | — | Always `404`, **never forwarded** to backends (used only by router ↔ `mlx-serve` with `cache_transfer_key` / `internal_key`). |
| Any other path | backend auth | Forwarded to selected backend with `X-DS41-Request-Id` and response `X-DS41-Group`. |

---

## Guides & Documentation

- **[v2 Architecture & Direct TB5 RDMA Spec](docs/plan-v2.md)** — Full Rust crate architecture, direct TB5 RDMA control protocol (`offer` / `pull` / `DELETE` unpin / `quiesce`), 3-tier admission hold budgets, and `mlx-serve` hardware kill tests.
- **[Agent Setup Guide](docs/agent-setup.md)** — Connecting Claude Code, Cursor, OpenAI/Anthropic SDKs, setting up `mlx-router agent` node telemetry daemons, and a complete automated setup runbook.
- **[Production Deployment Guide](docs/deploy.md)** — `0600` secret files (`api_key`, `internal_key`, `ingest_key`, `relay_key`), macOS `launchd` service plist, reverse-proxy security rules, shadow deployment alongside `ds41-router.py`, and ESP32/pixoticker relay mirroring.
- **[Example Configuration](examples/router.json)** — Two-Studio starter config with request logging, night dimming, and relay mirroring.
- **[v1 Design & HTTP Contracts](docs/plan.md)** — Original module boundaries, schemas, and golden display specs.

---

## Development & Testing

```bash
# Rust lint (including await_holding_lock) + full Rust test suite (227 tests: 207 unit + 3 dial + 17 adversarial)
cargo clippy --all-targets -- -D warnings -W clippy::await_holding_lock
cargo test

# Build release binary and run black-box v1 E2E + v2 TB5 RDMA / SwitchController conformance tests
cargo build --release
ROUTER_BIN=./target/release/mlx-router python3 -m unittest \
  tests/test_e2e.py tests/conformance/test_cluster_e2e.py tests/test_dashboard_static.py -v

# Run full Python reference suite (macOS stock Python 3.9 or Python 3.12+)
/usr/bin/python3 -m unittest discover -s tests -v
```
