# mlx-router

**Treat a cluster of Apple Silicon / [mlx-serve](https://github.com/ddalcu/mlx-serve) machines as one fast, self-healing LLM endpoint.**

Point your coding agents, IDE plugins, and scripts at one URL (`http://cluster:11234`). Behind it, `mlx-router` - a single Rust binary with zero runtime dependencies - routes traffic across every healthy node, keeps each conversation pinned to its warm KV prefix cache, migrates live KV caches peer-to-peer over **Thunderbolt 5 RDMA**, switches between **4x TP1, 2x TP2, and TP4**, and manages dual-engine sidecars without dropping clients.

![mlx-router Overview dashboard showing 4 node cards, 128x64 pixel display mirror, generation and prompt speed charts, Thunderbolt 5 RDMA mesh, live and recent requests, and 60-minute cluster traffic](docs/images/dashboard-overview.png)

---

## Why you care

Running multiple `mlx-serve` boxes today forces bad trade-offs:
- Point every tool at one Mac and the rest of the cluster sits idle while that box queues or OOMs.
- Put a generic round-robin proxy in front and every turn hits a different Mac, dropping the KV prefix cache and paying a full cold prefill on every tool call.
- Run TP4 for single-stream speed and requests pile up when multiple agents run - or warm KV caches vanish every time a box drains, restarts, or rebalances.

`mlx-router` handles all three in one binary with no client changes:

- **One OpenAI- and Anthropic-compatible endpoint** - Works with Claude Code (`/v1/messages`), OpenAI SDKs, Cursor, Aider, Codex, and `curl` (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/models`).
- **KV-cache affinity and branching** - Pins each conversation to the node holding its prefix cache by hashing the `system` prompt, first `user` message, and cache-affecting parameters (`tools`, `reasoning_effort`, `response_format`, `enable_thinking`, and related fields). Branches get distinct `X-Session-Key` chains without clobbering sibling prefixes.
- **Direct Thunderbolt 5 RDMA KV migration** - Moves live KV caches directly between `src` and `dst` over `rdma_en*` links using a ~1 KB HTTP control plane, falling back to buffered HTTP `relay` when a build lacks RDMA routes.
- **Safe spillover gating** - Voluntary sticky spills verify `transfer_open` on both home and destination outside the routing lock before mutating sticky state, avoiding cold spills onto closed TP groups.
- **Adaptive TP1 <-> TP2 <-> TP4 switching** - Steps between 4x TP1, paired 2x TP2, and 4-way TP4, quiescing RDMA QPs before group formation and holding callers across transitions, large prompts, ablation requests, or leased boxes.
- **Dual-engine sidecars** - Hosts headless `mlx-serve` sidecars beside primary engines on separate ports (`0 MB` GPU idle) with fail-closed drain, evacuation, and unload transitions.
- **Live-calibrated TP layout solver** - Replaces hardcoded concurrency cliffs with a hardware-seeded, online-calibrated throughput model (`policy: "legacy" | "shadow" | "solver"`). See [Live-calibrated TP layout solver](#live-calibrated-tp-layout-solver).
- **Evacuation, stall recovery, and live controls** - Drains stopped or leased nodes automatically, orders atomic `restart.<box>` recovery on stalled token counters, and exposes force-close and `Stop all` controls for stuck live requests.
- **Embedded dashboard and 128x64 pixel display** - Serves a zero-CDN web UI at `/dashboard` plus an optional 128x64 status board that mirrors to a [pixoticker](https://github.com/STRML/pixoticker) / ESP32 LED matrix.

---

## How it works

### Request routing and proxy path

```mermaid
flowchart TB
  C["Clients (Claude Code, Cursor, Aider, SDKs, curl)"] -->|"http://router:11234"| R

  subgraph R["mlx-router (single Rust binary)"]
    direction TB
    K["Conversation key + variant hash"] -->|"Warm hit"| G["transfer_open spill gate"]
    G --> Q["AdmissionQueue & SwitchController"]
    Q --> M["Mover & PeerFetch (TB5 RDMA / relay)"]
    Q --> S["SidecarPool (primary / sidecar swap)"]
    W["ProgressWatchdog & Sampler"] -.-> D["/dashboard, /stats.json, /backends.json"]
  end

  R -->|"Unbuffered SSE relay (X-DS41-Request-Id, X-DS41-Group)"| N1["node1 (mlx-serve)"]
  R -->|"Unbuffered SSE relay"| N2["node2 (mlx-serve)"]
  R -->|"Unbuffered SSE relay"| N3["node3 (mlx-serve)"]
```

### Direct Thunderbolt 5 RDMA KV-cache migration

When `cluster.enabled` and `cluster.peer_fetch.enabled` are `true`, `mlx-router` coordinates single-flight KV transfers without touching cache bytes on the data path:

```mermaid
sequenceDiagram
  autonumber
  participant R as mlx-router (control plane, ~1 KB)
  participant A as mlx-serve A (src)
  participant B as mlx-serve B (dst)

  R->>A: POST /v1/cache/rdma/offer
  A-->>R: ticket (pages pinned)
  R->>B: POST /v1/cache/rdma/pull (ticket)
  B->>A: Direct TB5 RDMA READ (rdma_enX <-> rdma_enY)
  A-->>B: KV-cache pages (zero router hops)
  B-->>R: pull result
  R->>A: DELETE /v1/cache/rdma/offer/{id}?clean=1|0
```

- **Two-tier transport ladder (`auto` / `rdma` / `relay`)**: Probes `GET /props` for `cache_transfer.{enabled, http, rdma}` and `server_version`. Uses direct TB5 RDMA when a configured `rdma_links` pair exists and `cache_transfer.rdma` is `true`, and falls back to 2 MB buffered HTTP `relay` (`POST /v1/cache/export` -> `POST /v1/cache/import`) otherwise. Sends `cluster.cache_transfer_key_file` (when set) as `Authorization: Bearer <key>` on `/v1/cache/*`.
- **Terminal vs. fallback errors**: `400 import_no_room` / `507` / `memory_refused`, `cache_miss`, `409` duplicate, `409 mixed_build` / `409 version_mismatch`, and `422` stop immediately instead of retrying over relay.
- **DMA-safe unpinning**: `OfferPinGuard` holds backend `inflight` slots across Step 3 `DELETE` unpin (including detached async `Drop` cleanup on cancelled futures). It sends `?clean=1` on clean completion or pre-DMA rejections, and `?clean=0` on `5xx` or timeouts so `src` quarantines pinned pages until `offer.expires_ms`.
- **TP4 QP coexistence**: `SwitchController` calls `POST /v1/cache/rdma/quiesce` after acquiring an idle hold and before sending `drain`, `tp4`, or `join`, so `jaccl` TP4 QPs do not collide with KV-transfer QPs.
- **Streaming and isolation**: Uses unbuffered chunked SSE relay. Upstream drops mid-stream deliberately abort the chunked stream without a terminating chunk (`cut`) so clients never accept a silent truncation; client hang-ups record `client_gone` without penalizing the backend; `/v1/cache*`, `/v1/internal*`, and `/metrics` return `404` externally.

### Deferred spillover commit (`transfer_open` gate)

When a chat session has a warm sticky home and load rises, `Router::pick_route_for_request` checks `transfer_open` for both home and candidate peers outside `RouterCore`'s lock:

```mermaid
flowchart TD
  P["pick_from_snapshot (holds only inflight slot on dst)"] --> V["Recheck admits(dst), !barred(dst), transfer_open(home), transfer_open(dst)"]
  V -->|Rejected| R["Release dst slot; leave table/sessions untouched; retry (final retry stays on home)"]
  V -->|Accepted| C["Lock core; verify table[key] == home; commit provisional claim"]
  C -->|"Home moved concurrently"| R
```

Unvalidated voluntary spills never mutate `core.table` or `core.sessions`, so concurrent requests cannot adopt an unchecked target, restored sticky homes survive rejected spills, and `sticky.table_size` pruning cannot evict a claim mid-validation. Compulsory reroutes (drained or down homes) still pick the best live backend regardless of `transfer_open`.

### Dual-engine sidecar switching

When `sidecar.enabled` is `true`, each box runs its primary engine and a headless `mlx-serve` sidecar on separate ports. `SidecarPool` enforces single-owner GPU residency per box:

- **Primary -> Sidecar**: Drains primary inflight, asks `Mover` to RDMA-evacuate hot sticky KV caches while the primary still owns its model, and calls `POST <primary>/v1/unload-model` fail-closed. Cold boxes flip ahead of hot cached ones.
- **Sidecar -> Primary**: Confirms zero sidecar inflight and calls `POST <sidecar>/v1/unload-model {"model": m, "if_idle": true}` for every configured sidecar model fail-closed.
- **Co-residency and restart recovery**: Multiple sidecar models can share an already-flipped box so primary traffic keeps the remaining nodes warm. `reconcile_on_startup()` probes every sidecar's `/v1/models` before serving traffic so router restarts keep live ownership intact.

---

## Live-calibrated TP layout solver

Static concurrency thresholds break down across mixed prefill/decode workloads, heterogeneous hardware, differing engine builds, and multi-cable TB5 topologies (`k_e = 0, 1, 2, 4...`). The pure engine under `src/solver/` does zero I/O and zero async; it seeds weak priors from hardware specs and updates them continuously from live traffic. `server.rs`, `sampler.rs`, `stats.rs`, and `SwitchController` handle I/O, timers, persistence, and actuation.

![Live-calibrated TP layout solver overview showing the 5-stage closed control loop, 3 decoupled EKF sub-models, uncensored flow-time objective, and fail-closed safety guarantees](docs/images/solver-overview.png)

> **Status:** Wired end-to-end into `SwitchController`, `server.rs`, `sampler.rs`, `stats.rs` (`meta['solver_posterior_v1']`), and `router.json` validation. Set `cluster.switcher.solver.policy` to `"legacy"` (default), `"shadow"` (observe and score without switching), or `"solver"` (live actuation with immutable `SolverAction` handoff, monotonic `layout_rev` tenure tracking, per-leg validation, and fail-closed fallback). `probe_enabled` defaults to `false`.

### Module layout (`src/solver/`)

| Module | Responsibility |
|---|---|
| `signature.rs` | Canonical `UnitSignature` (`chip`, `gpu_cores`, `mem_total_gib`, `engine_build`, `topology`, ordered edge multiplicity `k_e` with `0..=7` exact and `8` = `>=8`). Missing or unqualified `unknown` tags stay unpooled per node. Enforces bounded LRU/TTL maps (`64` signatures, `32` edges, `64` candidates/tick). |
| `prior.rs` | Weak hardware-seeded roofline priors (`sigma_log = 0.8-1.0`, straggler-anchored across heterogeneous nodes). No pre-baked model benchmark tables. Resets when `engine_build` changes. |
| `model.rs` | Three decoupled Joseph-form block-diagonal EKF sub-models (7 core params) plus `t_p0` EWMA (`ttft_ms - fetch_ms`) and L2-shrunk `delta_inst`. Aggregates `3-5 s` linear-space windows, vetoes pure decode via monotonic `prefill_tokens_total` delta, checks unchanged `router_id` cohorts (with lossless `req:<id>` fallback up to 256 chars when engines omit `router_id`), applies Huber clamping (`\|z\| <= 3.5`), trust region (`<= 0.5`), full Loewner PSD bound (`P_prior - P >= 0`), and CUSUM drift blending. |
| `sim.rs` | Routing-faithful uncensored mean flow-time simulator (`H = 30 s` arrival window, drained to empty with per-arrival cap `MAX_FLOW_S = 600 s`). Models transition preamble once (drain, blackout, KV transfer/re-prefill, partial multi-group timeout), `B_mem(P_cur) = 0` (cap `10 s`), `transfer_open` gating, and a synthetic `32k/256` solo prompt when idle. Requires `FullMesh` and matching `(name, members, width, leader, signature)` retention rules. |
| `policy.rs` | Anti-thrash leaky bucket (`EMA tau = 3 s`, `8% / 6 s` step-down, `15% / 15 s` step-up, `0.5/s` leak, `30 s` min dwell, sliding cap `<= 2` demand switches/hr). Classifies direction by admitting leader count (`max_slots > 0`). Tracks action-owned tenure, waiter tripwires, exponential release backoff, and fail-closed idle-probe preconditions. |
| `audit.rs` | Pre-update calibration sketches (`64` buckets, `signed_err_pct_sum`, `ape_sum`, `z_cov_1sig_hits`/`z_cov_2sig_hits`, `max_abs_z`, `extrapolation_count`), rate-limited `PredictionMissEvent` (`128` keys, `z_score`, control-char stripped), and post-switch regret verdicts (`Right`, `Wrong`, `Cancelled`, `InconclusiveHighUncertainty`). |
| `mod.rs` | `SolverConfig` (`#[serde(deny_unknown_fields)]`), `SolverState`, `SolverEngine` (`Mutex` -> `RwLock` snapshot lock order, `catch_unwind` -> permanent `legacy` fallback latch with generation-acked tombstone), tick-only engine clock, fail-closed `allowed_signatures`, and `SolverStatsSnapshot::public_summary()` emitting only `{policy, mode, healthy}`. |

### Safety invariants

- **Tick-only clock**: Observation timestamps are validated against the router's tick clock and never advance `engine_clock_s` or trigger TTL expiry, so skewed observations cannot wipe posteriors or silence ticks.
- **Fail-closed allowlist**: An empty `allowed_signatures` set denies new model creation so unknown backend strings cannot churn out learned models.
- **Bounded work**: `workload.jobs.len()` is capped at `MAX_SIM_JOBS = 128`, and event-cap exits return `KeepCurrent` rather than scoring truncated queues as `600 s` flows.
- **No poison leaks**: Interrupted, unsafe, or signature-failed polls clear both partial windows and baselines; clean spikes rebase without wedging; gap, overflow, or clock-regress ticks reset the leaky bucket and cap single-tick credit at `2.0 s`.
- **Auth boundary**: `/router.json` emits only `{policy, mode, healthy}`. Full diagnostics attach to `/stats.json` only when feed auth succeeds.

---

## Quickstart

### 1. Build the Rust binary

Requires a current stable Rust toolchain (`cargo`):

```bash
cargo build --release
# Produces ./target/release/mlx-router
```

> **Note:** The Python 3.9+ standard-library runtime (`python3 -m mlx_router`) remains in-tree for standalone routing, display, and dashboard use without cluster switching, sidecars, or TB5 RDMA. It returns `404` for `POST /cluster/mode` and `501` for `POST /requests/cancel`.

### 2. Configure your cluster

Copy [`examples/router.json`](examples/router.json) and list your `mlx-serve` instances. Add `"cluster": {"enabled": true, ...}` to turn on TB5 RDMA transfers, `Mover`, TP1 <-> TP4 switching, or `ProgressWatchdog`:

```json
{
  "listen": "0.0.0.0:11234",
  "title": "MLX Cluster",
  "api_key_env": "MLX_ROUTER_API_KEY",
  "backends": [
    {"name": "S1", "url": "http://127.0.0.1:11311", "box": "node1", "mem_total_gb": 512},
    {"name": "S2", "url": "http://10.0.0.2:11312",  "box": "node2", "mem_total_gb": 512}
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
The response includes `X-DS41-Group: S1` (or whichever backend served it). Later turns in that conversation stay on the same backend to reuse its warm KV cache. Pass `X-DS41-Pin-Group: S2` to pin a benchmark or batch job to one backend (unknown names return `400`; unreachable pinned backends fail closed with `503`).

Open **`http://127.0.0.1:11234/dashboard`** to watch the cluster live.

---

## Live cluster dashboard

`mlx-router` embeds a five-tab dashboard (`Overview`, `Backends`, `Requests`, `Stats`, `Display`) inside the binary at `/dashboard` (`GET /` redirects there). It supports light/dark themes, uses safe DOM APIs only (`createElement`/`textContent`, zero `innerHTML`), and isolates errors per panel.

- **Overview**: Cluster summary bar with inline 128x64 display mirror, plus per-node cards showing silicon metadata (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), decode/prefill rates, GPU/CPU/memory bars, temps/watts, cache hit ring, lease controls (`40 s` client timeout with explicit `pending` draining status), and active sessions. Below the cards, a draggable and resizable 12-column grid (`react-grid-layout/core`, zero React, with lock/reset and a full-width Requests toggle) arranges **Generation speed** (Aggregate / Per Node), **Prompt speed**, **Thunderbolt 5 Mesh & Cluster Mode** (`TP1`/`TP2`/`TP4`, RDMA vs. relay transfers, `SwitchController` / `AdmissionQueue`), **Cluster Traffic & TTFB** (`60m` volume + `1m`/`5m`/`1h` TTFB whiskers), and **Live & Recent Requests** (`Prefilling M/N` and `Generating N tok` step pills, click-to-expand previews, **Follow conversation**, per-row `×` force-close, and a header **Stop all** button).
- **Backends, Requests, and Stats**: Per-backend live decode/prefill/queue/GPU/memory charts; a full-width **Active Requests** table fusing live SSE relay progress with backend `sessions[]` alongside searchable recent and direct-to-server rows; and a SQLite-backed **Stats** view (`5m` through `lifetime`, filterable by model, swarm, and session). Protected routes use `Authorization: Bearer` / `X-Api-Key`; the key persists in `localStorage` and a `401` reveals an inline **Add API key** button.
- **Display controls**: Inline Pixoticker controls on Overview appear only when `"display": {"enabled": true}` is set.

## Built-in 128x64 cluster display (optional)

When `"display": {"enabled": true}` is configured, `mlx-router` renders a pure-Rust 128x64 cluster status board (byte-for-byte identical across all 60 golden `.rgb` fixtures) and can mirror frames to a [pixoticker](https://github.com/STRML/pixoticker) LED matrix relay or any ESP32 driver accepting raw RGB888 over HTTP (`POST <url>/frame?fmt=888`).

- **Five layouts**: `rows`, `cols`, `quad`, `spark`, and `focus` (click any tile to pin, or toggle **Auto** to rotate every `rotate_s` seconds).
- **Sampler + node agent (`mlx-router agent`)**: Works from `/metrics.json` sampling alone, and adds GPU %, CPU %, memory %, whole-board watts, GPU temperature, hardware specs, per-port RDMA link health, lease state, and TP worker `follows` state when [`mlx-router agent`](docs/agent-setup.md#2-node-telemetry-agent-mlx-router-agent) posts to `POST /ingest`.
- **Night dimming and learned peaks**: Supports static schedules (`display.dim`, `"HH:MM-HH:MM@LEVEL[:FLOOR]"` with IANA timezone `display.tz`) and optional Home Assistant WebSocket night-mode dimming (`display.ha_dim`, subscribing to room lights + `sun_entity` with fallback to `display.dim` when stale). Learned rate peaks, pinned layout, and mirror state persist atomically (`0600`) in `display.state_file`.

---

## CLI and configuration reference

```text
mlx-router [-c CONFIG] [--check] [--version]
```

| Flag | Description |
|---|---|
| `-c`, `--config PATH` | Path to JSON configuration file (required unless `--version`). |
| `--check` | Validate config strictly (rejects unknown keys with dotted paths), verify secrets, and exit `0` (`2` on error). |
| `--version` | Print `mlx-router <version>` and exit `0`. |

Full configuration schema with defaults (verified against [`src/config.rs`](src/config.rs), [`src/types.rs`](src/types.rs), and [`src/solver/mod.rs`](src/solver/mod.rs)):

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
      "box": "node1",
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
  "stats": {
    "enabled": true,
    "db_path": "~/.mlx-router/stats.db",
    "electricity_usd_per_kwh": 0.15
  },
  "sidecar": {
    "enabled": false,
    "models": [],
    "primary_model": "",
    "idle_reclaim_s": 60,
    "backends": {}
  },
  "display": {
    "enabled": false,
    "nodes": ["node1", "node2"],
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
    "layout_dir": "~/bench/layout",
    "internal_key_file": null,
    "cache_transfer_key_file": null,
    "backend_api_key_file": null,
    "members": null,
    "node_addrs": {
      "node1": "127.0.0.1",
      "node2": "10.0.0.2"
    },
    "rdma_links": [
      {"a": "node1", "a_dev": "rdma_en2", "a_ip": "10.0.0.1", "b": "node2", "b_dev": "rdma_en2", "b_ip": "10.0.0.2"}
    ],
    "window_ports": [11321, 11322, 11323, 11324],
    "peer_fetch": {
      "enabled": true,
      "transport": "auto",
      "timeout_s": 30,
      "offer_grace_ms": 5000,
      "min_bytes_per_s": 50000000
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
      "groups": null,
      "solver": {
        "policy": "legacy",
        "horizon_s": 30,
        "margin_down": 0.08,
        "margin_up": 0.15,
        "confirm_down_s": 6,
        "confirm_up_s": 15,
        "min_dwell_s": 30,
        "allow_asymmetric": false,
        "probe_enabled": false
      }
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

- **Hardware auto-detection**: `backends[].mem_total_gb`, `chip`, `cpu_cores`, and `gpu_cores` are optional overrides. When omitted, `mlx-router` probes local hosts via OS APIs (`sysctl`/`ioreg` on macOS, `/proc` on Linux), reads remote `/props` and `/metrics.json`, and merges node-agent payloads from `/ingest`.
- **3-state TP2/TP4 groups**: With four backends `S1`..`S4`, set `cluster.switcher.groups` to map group names (`P12`, `P34`, `T4`) to `{"members": [...], "coordinator": "<ip>:<port>"}`.
- **API key precedence**: Non-empty env var named by `api_key_env`, then stripped contents of `api_key_file`, then `None`. Secrets (`api_key`, `internal_key`, `ingest_key`, `mirror.key_file`) stay out of logs, URLs, `/stats.json`, and unauthenticated `/display/state.json`.
- **Atomic `0600` persistence**: `requests.jsonl` (rotates to `.1` above `max_mb`), `sticky.file`, `display.state_file`, and `layout_dir/switch.n` are written atomically with mode `0600`. `SIGTERM` / `SIGINT` drain and flush `sticky.file` and `display.state_file`.
- **Layout control files (`cluster.layout_dir`)**: Plain filesystem markers (`switch.on`, `fetch.on`, `drain.<box>`, `borrow.<box>`, `restart.<box>`, `switch.n`) coordinate cluster lifecycle.

---

## HTTP API and auth model

Protected inspection and control routes use **feed auth**:
- **Loopback peers** (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) pass automatically.
- **Remote peers** must send `Authorization: Bearer <router-key>` or `X-Api-Key: <router-key>` (constant-time). When no router key is configured, only loopback is admitted.
- **Control POST routes** (`/cluster/mode`, `/cluster/lease`, `/requests/cancel`) also require `Content-Type: application/json`, `Sec-Fetch-Site` of `same-origin` or `none`, and matching `Origin`/`Host` when sent.

> [!WARNING]
> **Same-host reverse proxy caveat:** Feed auth checks the raw TCP peer address and ignores `X-Forwarded-For`. Fronting `mlx-router` with nginx, Caddy, or Tailscale Serve on the **same host** makes every external caller arrive from `127.0.0.1`/`::1` (loopback). See [docs/deploy.md](docs/deploy.md#3-reverse-proxy-caveats-x-forwarded-for-warning) for safe deployment patterns.

| Method and path | Auth | Behavior |
|---|---|---|
| `GET /` | open | `302` redirect to `/dashboard`. |
| `GET /health` | open | `200 {"status":"ok"}` when any backend answers `/health`, else `503`. |
| `GET /router.json` | open | Cluster uptime, sticky counts, windows, and `cluster.solver` summary (`{policy, mode, healthy}` only). |
| `GET /stats.json` | open (partial) | Same summary as `/router.json`, plus full `cluster.solver` diagnostics when feed auth passes. |
| `GET /stats/history.json` | feed auth | SQLite-backed time-series history (`5m` through `lifetime`) for the **Stats** tab. |
| `GET /backends.json` | open | Live sampler snapshot (`latest`, `series`, `window_5m`, `sessions`). Excludes `recent_requests`. |
| `GET /requests.json?limit=N` | feed auth | `{now, inflight, recent, seeded, direct}` with bounded `prompt_tail` and direct-to-server rows. |
| `GET /metrics.json?node=BOX` | open (partial) | Proxies `/metrics.json` for backend `BOX` (`404` unknown / `follows` on TP worker, `503` down); strips `recent_requests` unless feed auth passes. |
| `GET /dashboard`, `/dashboard/<file>` | open | Serves embedded dashboard assets (`html`, `js`, `css`); path traversal returns `404`. |
| `GET /display/state.json` | open (partial) | Display state and mirror status (`mirror.url` and `mirror.last_error` only with feed auth). |
| `GET /display/frame.png?layout=` | open | 128x64 undimmed PNG (`400` invalid layout). |
| `GET /display/frame.rgb?layout=` | open | Raw 24,576-byte undimmed RGB888 frame. |
| `POST /display/select` | feed auth or ingest key | Pin layout (`"auto"` or `"rows"`/`"cols"`/`"quad"`/`"spark"`/`"focus"`). |
| `POST /display/mirror` | feed auth | Toggle hardware frame mirroring (`{"enabled": true \| false}`). |
| `POST /layout` | `X-Api-Key` == ingest key | Alias of `/display/select` for pixoticker scripts (refused if no ingest key configured). |
| `POST /ingest` | `X-Api-Key` == ingest key | Accepts `mlx-router agent` telemetry JSON (refused if no ingest key configured). |
| `POST /cluster/mode` | feed auth + same-origin | Pin cluster mode (`"auto"`, `"tp1"`, `"tp2"`, `"tp4"`). Python proxy returns `404`. |
| `POST /cluster/lease` | feed auth + same-origin | Acquire or release a node lease (`{"action": "acquire" \| "release", "node": ..., "owner": ..., "duration_s": ...}`). Waits up to `30 s` to return refusal reasons (`409`) or accepted claim status (`200`, `pending: true` while draining). |
| `POST /requests/cancel` | feed auth + same-origin | Force-close one live request (`{"id": "<rid>"}`) or all live requests (`{"all": true}`); rejects mixed payloads (`400`) and logs audit events. Cancels queued, peer-fetch, prefilling, buffered-400, and streaming SSE requests. Python proxy rejects locally with `501`. |
| `/display/*`, `/ingest`, `/layout` (display off) | - | Always `404`; never forwarded to backends. |
| `/v1/cache*`, `/v1/internal*`, `/metrics` | - | Always `404`; never forwarded to backends (`/v1/cache*` and `/v1/internal*` are router <-> `mlx-serve` only). |
| Any other path | backend auth | Forwarded to selected backend with `X-DS41-Request-Id` and response `X-DS41-Group`. |

---

## Guides and documentation

- **[Cluster architecture and direct TB5 RDMA spec](docs/plan-v2.md)** - Rust crate architecture, TB5 RDMA control protocol (`offer`, `pull`, `DELETE` unpin, `quiesce`), 3-tier admission holds, and `mlx-serve` hardware kill tests.
- **[Agent setup guide](docs/agent-setup.md)** - Connecting Claude Code, Cursor, OpenAI/Anthropic SDKs, setting up `mlx-router agent` telemetry daemons, and an automated setup runbook.
- **[Production deployment guide](docs/deploy.md)** - `0600` secret files, macOS `launchd` service plist, reverse-proxy security rules, shadow deployment, and ESP32/pixoticker relay mirroring.
- **[Example configuration](examples/router.json)** - Two-node starter config with request logging, night dimming, and relay mirroring.
- **[Original design and HTTP contracts](docs/plan.md)** - Initial module boundaries, schemas, and golden display specs.

---

## Development and testing

```bash
# Rust lint (including await_holding_lock) + full library and integration suites
cargo clippy --all-targets -- -D warnings -W clippy::await_holding_lock
cargo test

# Build release binary and run black-box E2E + TB5 RDMA / SwitchController conformance tests
cargo build --release
ROUTER_BIN=./target/release/mlx-router python3 -m unittest \
  tests/test_e2e.py tests/conformance/test_cluster_e2e.py tests/test_dashboard_static.py -v

# Run full Python reference suite (stock Python 3.9 or Python 3.12+)
/usr/bin/python3 -m unittest discover -s tests -v
```
