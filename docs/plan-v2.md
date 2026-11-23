# mlx-router v2 plan — Rust + Full Cluster Control + Direct TB5 RDMA KV-Cache Transfer

Status: scoped design plan (Carbon-reviewed 2026-11-23; findings folded in and marked `(C)`). Owner: Sam (STRML).

---

## 1. Goal and scope

Consolidate `mlx-router` v1 and `local-llm`'s `bench/studio-cluster/ds41-router.py` into a **single Rust binary** (`mlx-router`) that owns the entire Studio cluster lifecycle—retiring `ds41-router.py` completely—while upgrading peer KV-cache migration from router-relayed HTTP to **direct peer-to-peer Thunderbolt 5 RDMA**.

What v2 includes:
1. **100% v1 parity** — Sticky OpenAI/Anthropic proxy, strict JSON config, request feed & `0600` JSONL log, bounded 20 MB `prompt_tail`, feed auth, direct-to-server ring, 1 Hz backend sampler (`Rates`, 5 m TTFT/cache-hit windows), embedded 4-tab web dashboard, and pure-Rust 128×64 pixel display (byte-for-byte parity on all 60 golden `.rgb` fixtures + mirror sink).
2. **Direct TB5 RDMA KV-cache transfer** — Router acts as the HTTP control plane and single-flight coordinator while `src` and `dst` `mlx-serve` instances transfer KV-cache pages directly over their cabled Thunderbolt 5 RDMA link (`rdma_en*`), with zero router hops and zero kernel socket copies. Includes automatic 2-tier fallback to `relay` (day-1 drop-in with unmodified `mlx-serve`) `(C: cut direct_http to keep transport matrix minimal)`.
3. **Full `ds41-router.py` cluster control** — `Mover` (proactive idle evacuation & rebalancing), `SwitchController` + `AdmissionRequest` (live TP1 ↔ TP4 switching with drain/form/release barriers, 3-tier hold budgets, and prompt-size gating), borrow/drain layout files + `window_ports` + `members` (`404 follows`), `/router.json` compatibility, and `ProgressWatchdog` (stalled token-counter restart ordering).
4. **Dashboard visibility for cluster control** — Surface TP mode (`tp1`/`tp4`), active peer KV transfers (transport, GB/s, bytes, stage latency), admission hold queue, `Mover` counts, and borrowed/drained group states in `/stats.json` and `/dashboard` (via safe DOM `createElement`/`textContent`, zero `innerHTML`).

Out of scope for v2:
- Rewriting `pixoticker`'s `board/agent.py` (optional `mlx-router agent` subcommand in v2.1).
- Cross-WAN or multi-hop RDMA routing (non-adjacent peers fall back cleanly to `relay`).
- HTTP admin overrides for `layout_dir` files or FSEvents/notify watchers `(C: plain stat/readdir matches ds41-tp2x2.sh with zero split-brain)`.

---

## 2. Language and crate stack (Rust)

Single static `aarch64-apple-darwin` (and Linux CI) binary built with `rustc >= 1.92` (`edition = "2021"`).

| Concern | Crate | Why |
|---|---|---|
| Async runtime & timers | `tokio` (`rt-multi-thread`, `net`, `time`, `sync`, `signal`, `fs`) | Structured cancellation (`tokio::select!`) for admission holds, deadlines, and full-duplex relay early-status checks. |
| HTTP/1.1 server & client | `hyper` 1.x + `hyper-util` + `http-body-util` + `bytes` + `socket2` | Exact control over unbuffered chunked streaming, deliberate `cut` (`Poll::Ready(Some(Err(..)))` from `Body::poll_frame`; pre-header `Err` on truncated `400`), `held_client_gone` socket readiness peeking, and 2 MB buffered relay. |
| JSON & raw cache variant | `serde`, `serde_json = { features = ["preserve_order"] }` `(C: required for message_chain insertion-order variant hashing & StickyStore LRU order)` | Custom byte scanner for `raw_cache_variant` and O(tail) `TailText` on 20 MB prompts. |
| Hashing & constant-time auth | `sha2`, `hmac`, `subtle`, `hex` | Conversation/session chains and constant-time key verification. |
| IANA timezones (`display.tz`) | `jiff` | Thread-safe TZif lookup from `/usr/share/zoneinfo` without mutating process-global `TZ`. |
| PNG encoding | `miniz_oxide` (pure Rust zlib) + ~40L PNG writer | Zero C deps, sub-millisecond 128×64 PNG encoding. |
| CLI & logging | `clap`, `tracing` | Stdout banner `mlx-router <ver> listening on <host>:<port> (<N> backends)` `(C: required by test_e2e.py)`, structured JSON cluster event logs. |
| Embedded dashboard | `include_bytes!` of `mlx_router/dashboard/{index.html,app.js,style.css}` | Single binary, zero runtime files to deploy. |

---

## 3. Direct TB5 RDMA KV-cache transfer architecture

### 3.1 Router-orchestrated direct RDMA

Your Studios form a full point-to-point TB5 mesh (`10.254.<ab>.0/24` with dedicated `rdma_en*` devices between every pair `(a, b)`):

```text
                       ┌──────────────────────────────┐
                       │      mlx-router (Rust)       │
                       │  Control plane only (1 KB)   │
                       │  • Single-flight dedup       │
                       │  • Fresh build_id + link map │
                       │  • Deadline, unpin, fallback │
                       └──────┬────────────────┬──────┘
          1. POST /v1/cache/  │                │ 2. POST /v1/cache/
             rdma/offer       │                │    rdma/pull (ticket)
                              ▼                ▼
                     ┌─────────────┐      ┌─────────────┐
                     │ mlx-serve A │══════│ mlx-serve B │
                     │  (src box)  │ RDMA │  (dst box)  │
                     └─────────────┘ READ └─────────────┘
                       Direct TB5 RDMA (rdma_enX ↔ rdma_enY)
                       1 hop · zero kernel copy · ~7-9 GB/s
```

The router never touches KV-cache bytes in RDMA mode. `mlx-serve` owns the Metal/MLX buffer pages and `ibverbs` memory registration; `mlx-router` owns single-flight coordination, admission/inflight barriers, fallback, and metrics.

### 3.2 Two-tier transport ladder & strict outcome classification `(C)`

`CacheTransport` supports `"auto"` (default), `"rdma"`, or `"relay"`:
1. **`rdma`**: Direct `src → dst` over `rdma_en*` when pair has a configured `rdma_links` entry, cluster mode is `tp1` (no switch active), and `internal_key` is available.
2. **`relay`**: Existing router-relayed `POST src:/v1/chat/completions (X-Cache-Export: 1)` → `POST dst:/v1/cache/import` in Rust with 2 MB buffers (day-1 compatible with unmodified `mlx-serve`).

**Explicit outcome classification `(C)`**:
- **Terminal outcomes — NEVER fall back from `rdma` to `relay`**:
  - `400 import_no_room` / `507` / `memory_refused` (`dst` lacks KV headroom regardless of transport; falling back stalls `Mover` retargeting and wastes link/RAM bandwidth).
  - `404 {"error":{"reason":"cache_miss"}}` or `204` (session not cached on `src`).
  - `422` (`UNMOVABLE_EXPORTS`), `409` duplicate (`move_verdict == "flip"`), `409 mixed_build`, or fetch deadline exceeded.
- **Fallback triggers (`rdma` → `relay`, ONLY in `"auto"` and ONLY after Step 3 `DELETE` unpins `src`)**:
  - Pair has no `rdma_links` entry, or `cache_rdma == false` on either endpoint.
  - `501` or route-level `404` **lacking** `reason: "cache_miss"` on `/v1/cache/rdma/offer` or `/v1/cache/rdma/pull` (unmodified `mlx-serve`).
  - Pre-transfer `503 rdma_unavailable` / QP link down.

### 3.3 Exact Direct RDMA Control Protocol (router ↔ `mlx-serve`) `(C)`

All `/v1/cache/rdma/*` endpoints require `Authorization: Bearer <internal_key>` (never client keys) and are blocked (`404`) from external clients on `mlx-router`.

1. **Fresh `build_id` gate `(C)`**: Never rely on cached `build_id`. Poll `/v1/internal/mode` fresh before export (`started_ns > monotonic_ns()`) and again before import (`expected == build_id`). `dst` ALSO verifies `offer.build_id == dst.build_id` inside `/v1/cache/rdma/pull` (`409 mixed_build`).
2. **Step 1 — Offer (`router → src`)**:
   `POST /v1/cache/rdma/offer` with `{"session_key", "dst_box", "rdma_dev", "expires_ms"}` where `expires_ms = pull_deadline_ms + offer_grace_ms` (default `offer_grace_ms = 5000`) `(C: prevents DMA UAF race on timeout)`.
   - `src` pins the session's KV cache under a single-use `transfer_id` (blocking offer replay), binds a per-offer Type-2 Memory Window (`ibv_mw_bind`) or staging slab slice, and returns `200`:
     `{"transfer_id", "build_id", "byte_len", "import_peak", "token_count", "rdma_dev", "qp_mode", "gid", "qpn", "psn", "regions": [{"addr", "rkey", "len"}], "metadata_b64", "expires_ms"}`.
   - Returns `404 {"error":{"reason":"cache_miss"}}` on session miss.
3. **Step 2 — Pre-flight check & RDMA Pull (`router → dst`)**:
   `POST /v1/cache/rdma/pull` with `{"transfer_id", "session_key", "src_box", "rdma_dev", "deadline_ms", "offer"}` `(C: no arbitrary src_control_url from JSON; ephemeral QP accept is either mediated through router via POST src:/v1/cache/rdma/accept or persistent pairwise QPs are used, so mlx-serve makes zero outbound HTTP calls and has zero SSRF / 127.0.0.1 loopback bugs)`.
   - `dst` checks `offer.build_id == dst.build_id` (`409 mixed_build`) and `import_peak` / `byte_len` headroom (`400 {"error":{"reason":"import_no_room"}}` in <1 ms before transferring a single byte).
   - `dst` issues `IBV_WR_RDMA_READ` directly over `rdma_dev` into destination KV pages, attaches to prefix cache, and returns `200 {"status": "imported", "bytes", "rdma_ms", "attach_ms"}`.
4. **Step 3 — Safe Unpin & Async Drop `(C)`**:
   - On **clean completion** (`200` or pre-transfer `400`/`409`): router sends `DELETE src:/v1/cache/rdma/offer/{transfer_id}?clean=1` immediately to unpin.
   - On **unclean timeout or cancelled future**: Rust's synchronous `Drop` guard spawns a detached `tokio::spawn` task with an **independent 3 s timeout** sending `DELETE src:/v1/cache/rdma/offer/{transfer_id}?clean=0`; `src` invalidates the Type-2 MW or quarantines the pinned pages until `offer.expires_ms` elapses (preventing cross-session DMA disclosure or persistent QP `IBV_QPS_ERR`).

### 3.4 Companion `mlx-serve` RDMA PR & Hardware Kill Tests

| Kill test | Question | Decision |
|---|---|---|
| **KT1 — QP coexistence with `jaccl` TP4** | Can `mlx-serve` hold persistent RC QPs on `rdma_en*` while `SwitchController` forms TP4 (`jaccl` opens QPs on the same `rdma_en*`)? | `SwitchController::form_group` ALWAYS calls `POST /v1/cache/rdma/quiesce` *after* `begin_hold_if_idle()` succeeds and *before* sending `tp4`/`join` `(C)`. |
| **KT2 — `ibv_reg_mr` / `ibv_mw_bind` latency** | What is registration cost on 4–8 GB MLX KV buffers on macOS? | If <15 ms, bind per offer; otherwise use a pre-registered staging ring / KV arena with Type-2 MW per `transfer_id`. |

**Inflight barrier invariant `(C)`**: `PeerFetch` and `Mover` MUST hold `Backend.inflight` on `src` (and `dst`) across the entire transfer **including Step 3 `DELETE` unpin**—this is the barrier that prevents `SwitchController::begin_hold_if_idle()` from triggering TP4 drain/formation mid-transfer (including after `mover.preimport` budget expiry).

---

## 4. Cluster subsystems ported from `ds41-router.py`

1. **Single-flight `PeerFetch` (`src/cluster/peer_fetch.rs`)**:
   - Per-key leader/waiter dedup (`watch`/`Notify`); followers wait up to `max(FETCH_WAIT_MAX_S, fetch_timeout + 10s)`.
   - Monotonic `credit_gen: u64` on every prompt credit entry `(C: replaces Python object identity check so invalidated credits are never applied after a restart/switch)`.
   - Emits structured `peer_fetch` JSON log events with `transport`, `bytes`, `stage_ms`, `gb_per_s`, `outcome`.
2. **Background `Mover` (`src/cluster/mover.rs`)**:
   - Scans `layout_dir` drains/borrows, overload, and recovered backends; orders idle candidates (`order_idle_candidates`, `idle_candidates_within_budget`).
   - Parked-session backoff on `import_no_room` / `memory_refused`; stopped-source idle evacuation; `preimport(leader, budget)`.
3. **`SwitchController` & `AdmissionRequest` (`src/cluster/switcher.rs`, `src/cluster/admission.rs`)**:
   - `InternalClient` (mtime-cached `internal_key_file`) polling `/v1/internal/mode` at 1 Hz with `valid_mode_report`, `normalize_report`, clock-skew & miss-limit guards.
   - **Three explicit hold budgets `(C)`**:
     - `hold_max_s = 4.5` (normal switch hold)
     - `down_drain_s = 60.0` (+ `15.0` slack = `75.0` dynamic extension during `begin_down_drain()`)
     - `recover_hold_s = 120.0` (`recover_hold_max = 32`, enforcing `recover_hold_s <= 0 || recover_hold_s >= hold_max_s`)
   - Step-down triggers: `prompt_waiters` (uncached prompt > TP4 limit via `tp1_only_reason`), `switch.on` removed, borrow/drain active, concurrency (`take_generation_peak() >= 2` with `calm_s`).
   - Step-up gate: `up_blocker` (no prompt waiters, `switch.on` active, past `backoff_until` & `calm_until`, all boxes supported + poll ok + open + unblocked, zero inflight) held for `up_stable_s`. Calls `/v1/cache/rdma/quiesce` after `begin_hold_if_idle()` before `tp4`/`join`.
   - Runtime `layout_dir` files `(C)`: `drain.<group>`, `borrow.<group>`, `switch.on`, `fetch.on`, `tp4.max_prompt_tokens`, `tp4.floor_mib`, `switch.n` (persisted `0600` before sending any `N`), `switch.pinned`, `restart.<box>`.
4. **Borrow / Drain / Window Ports & `/router.json` (`src/cluster/layout.rs`)**:
   - Plain `stat`/`readdir` on `layout_dir` (no FSEvents).
   - `members` defaults from `backends[].box` (`group -> [box]`) unless overridden; `node_addrs[box]` maps box → router-reachable IP for `window_ports` probing (`5 s` cache) during borrows; TP workers answer `404 {"error":"worker","node":...,"follows":leader}`.
   - `/stats.json` keeps `"layout"` for per-group borrow/drain state and exposes `{mode, N, boxes, switch, mover, peer_fetch}` under `"cluster"`; `/router.json` is also served (triggering `mover.scan_drains()`) for `ds41-tp2x2.sh` compatibility `(C)`.
5. **`ProgressWatchdog` (`src/cluster/watchdog.rs`)**:
   - Reads raw 4-counter progress sum (`generation_tokens_total + prefill_tokens_total + generation_tokens_live + prefill_tokens_live`) plus `inflight`, `prefilling`, and `fetched_at` advance check `(C: never treats a stale/failed sampler cache as live progress)`.
   - Fires after `stall_s` (120 s decode) or `prefill_stall_s` (300 s prefill): marks backend down, writes atomic `restart.<box>`, notifies `SwitchController::leader_stalled`.

---

## 5. Configuration additions (backwards-compatible with v1)

All v1 configs remain valid unchanged. Cluster features live under an optional `"cluster"` object (strict unknown-key validation preserved):

```json
{
  "cluster": {
    "enabled": false,
    "layout_dir": "~/bench/layout",
    "internal_key_file": null,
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
      {"a": "studio3", "a_dev": "rdma_en4",  "a_ip": "10.254.34.3", "b": "studio4", "b_dev": "rdma_en4",  "b_ip": "10.254.34.4"}
    ],
    "window_ports": [11321, 11322, 11323, 11324],
    "peer_fetch": {
      "enabled": true,
      "transport": "auto",
      "timeout_s": 30.0,
      "offer_grace_ms": 5000,
      "min_bytes_per_s": 50000000
    },
    "mover": {
      "enabled": true,
      "interval_s": 2.0,
      "max_concurrent": 1
    },
    "switcher": {
      "enabled": false,
      "leader": "S1",
      "up_stable_s": 10.0,
      "calm_s": 120.0,
      "backoff_s": 120.0,
      "hold_max_s": 4.5,
      "down_drain_s": 60.0,
      "recover_hold_s": 120.0,
      "recover_hold_max": 32,
      "tp4_floor_mib": 16384
    },
    "watchdog": {
      "enabled": true,
      "poll_s": 5.0,
      "stall_s": 120.0,
      "prefill_stall_s": 300.0
    }
  }
}
```

---

## 6. Concurrency model, module ownership & black-box conformance `(C)`

### Lock hierarchy (pinned in `V2-U0` `src/types.rs` to eliminate Python `RLock` → Rust `Mutex` deadlocks)
- **Single non-reentrant `Mutex<RouterCore>`**: all `*_locked` methods take `&mut RouterCore` explicitly; never acquire `RouterCore` while holding `SwitchState`, and never hold any lock across `.await` / network I/O.
- **Shared trait interfaces pinned in `src/types.rs`**: `SamplerApi`, `DisplayApi`, `CacheTransport`, `ClusterApi`, `InternalApi` — so parallel workers `V2-U1..V2-U7` compile cleanly against the exact same signatures on first merge.

### Package layout
```text
Cargo.toml
src/
  lib.rs, types.rs        canonical shared types, RouterCore, trait boundaries              [V2-U0]
  main.rs                 CLI (-c, --check, --version), stdout banner, SIGTERM/SIGINT       [V2-U1]
  config.rs               v1 + cluster config schema, strict unknown-key dotted paths       [V2-U1]
  util.rs                 loopback IPv4/IPv6, secret files, atomic JSON write               [V2-U1]
  router/
    mod.rs, sticky.rs     Backend, LRU sticky table, message_chain, raw_cache_variant,      [V2-U2]
    windows.rs            StickyStore, 1m/5m/1h windows, series_1h, refusal re-homing,
                          credit_gen prompt credits
  proxy/
    mod.rs, relay.rs      Hyper HTTP/1.1 router, ROUTES, chunked-cut relay, static UI,      [V2-U2]
                          held_client_gone peek, /router.json
  feed/
    mod.rs, tail.rs       RequestLog (0600 + .1), RequestFeed, UsageTail, O(tail) TailText  [V2-U3]
    auth.rs, direct.rs    constant-time feed_allowed, metrics_for_caller, DirectCache
  sampler.rs              1 Hz /metrics.json sampler, Rates, 5m windows, raw watchdog sums  [V2-U4]
  display/
    font46.rs, canvas.rs  pure-Rust 128x64 RGB888 framebuffer + PNG encoder                 [V2-U5]
    layouts.rs, board.rs  5 pixel-exact layouts (60/60 golden parity), Peaks, Dimmer
    sink.rs, service.rs   no-redirect FrameSink, DisplayService (§6 contract)
  cluster/
    layout.rs             drain/borrow/switch.on/fetch.on/tp4.*/switch.n, members, windows  [V2-U6]
    peer_fetch.rs         CacheTransport (Rdma / Relay), single-flight dedup, async unpin   [V2-U6]
    mover.rs              idle evacuation, rebalance budgets, parked-queue backoff          [V2-U6]
    internal.rs           mtime-cached internal_key_file HTTP client                        [V2-U7]
    admission.rs          AdmissionRequest 3-tier hold queue + deadline/cancel wakeups      [V2-U7]
    switcher.rs           SwitchController (TP1 <-> TP4 drain/quiesce/form/release)         [V2-U7]
    watchdog.rs           ProgressWatchdog (raw 4-counter freeze detector + restart.<box>)  [V2-U7]
mlx_router/dashboard/     shared UI assets embedded into Rust binary via include_bytes!     [V2-U8]
tests/
  stubs.py                extended with cache export/import, rdma offer/pull, internal API  [V2-U0]
  test_e2e.py             parameterized on ROUTER_BIN                                       [V2-U0]
  conformance/            black-box HTTP conformance tests runnable against ROUTER_BIN      [V2-U8]
  fixtures/display/*.rgb  existing 60 Pillow golden fixtures (reused verbatim by Rust!)
```

---

## 7. Work units for the swarm

Order: **V2-U0** (Cargo workspace + `cargo fetch` + `src/types.rs` contracts + extended `tests/stubs.py` + `ROUTER_BIN` hook) → **V2-U1..V2-U7 in parallel** → **V2-U8** (server wiring + dashboard cluster strip + black-box conformance tests + CI + `agent-browser` check) → final **Carbon review**.

| Unit | Owns | Done when |
|---|---|---|
| **V2-U0** scaffold & contracts | `Cargo.toml`, `Cargo.lock`, `src/lib.rs`, `src/types.rs`, stub modules, extended `tests/stubs.py`, `ROUTER_BIN` hook in `tests/test_e2e.py` | `cargo check --offline` passes; all crates cached; Python v1 passes 118/118. |
| **V2-U1** config + cli + util | `src/config.rs`, `src/util.rs`, `src/main.rs` (wiring calls `Server::run`) | Strict dotted-path unknown-key validation on v1 + `cluster` schemas; `--check` passes `examples/router.json`; stdout boot banner matches `test_e2e.py`; SIGTERM flushes state. |
| **V2-U2** router + sticky + proxy | `src/router/*`, `src/proxy/*` | Sticky LRU, `raw_cache_variant`, `message_chain` (insertion-order variant + sorted messages), `StickyStore`, refusal re-home, deliberate `cut`, `held_client_gone`, `/router.json`, all §5 routes + unit tests pass. |
| **V2-U3** feed + auth + direct | `src/feed/*` | Ported cases 1–15 pass; 20 MB `prompt_tail` <1 ms; `0600` log rotation + seed; constant-time `feed_allowed`, `metrics_for_caller`, parallel `DirectCache`. |
| **V2-U4** sampler | `src/sampler.rs` | Exact `Rates` parity with `agent.py`; 5 m TTFT/hit-rate windows with restart reset; `/backends.json` exact schema; `node_metrics()`; raw 4-counter progress sum + `fetched_at` for watchdog. |
| **V2-U5** display | `src/display/*` | **60/60 golden `.rgb` fixtures match byte-for-byte** in `cargo test`; valid PNG; rotation/pin/TTL/Peaks/Dimmer (mirrored only); no-redirect `FrameSink`. |
| **V2-U6** peer fetch (RDMA + Relay) + Mover + layout | `src/cluster/{layout,peer_fetch,mover}.rs` | `RdmaTransport` (fresh `build_id`, offer → pull → unpin, `Drop`-spawned detached unpin, zero-byte `import_no_room` terminal refusal, `reason:"cache_miss"` vs route-404 fallback), `RelayTransport` (2 MB buf + early-status check), single-flight dedup holding `Backend.inflight`, `Mover` evacuation/recovery/preimport, and `layout_dir`/`window_ports`/`members`. |
| **V2-U7** SwitchController + Admission + Watchdog | `src/cluster/{internal,admission,switcher,watchdog}.rs` | Full TP1↔TP4 state machine, `quiesce` before `tp4`/`join`, 3-tier `AdmissionRequest` hold/wake/cancel matrix, `tp4.*`/`switch.n`/`switch.pinned`, large-prompt TP1 gating, borrow step-down, and `ProgressWatchdog` stall/restart. |
| **V2-U8** integration + dashboard cluster strip + conformance + CI | `src/server.rs`, `mlx_router/dashboard/*` (safe DOM cluster strip), `tests/conformance/test_cluster_e2e.py`, `.github/workflows/test.yml` | `cargo test` + `cargo clippy -- -D warnings` green; `ROUTER_BIN=./target/release/mlx-router` passes `tests/test_e2e.py` + `tests/conformance/*`; `test_dashboard_static.py` green; `agent-browser` 0 console/page errors. |

---

## 8. Gates & cutover

- `cargo test` + `cargo clippy -- -D warnings` green on macOS (`aarch64-apple-darwin`) and Linux CI.
- Full black-box conformance suite (`tests/test_e2e.py` + `tests/conformance/*`) green against `./target/release/mlx-router` (including all 60 golden `.rgb` fixtures).
- Final Carbon security & concurrency review passes on HEAD (no secrets leaked, `/v1/cache/rdma/*` internal-key-only, RDMA offers strictly unpinned/quarantined on error/timeout, zero lock-across-await bugs).
- Shadow-run `./target/release/mlx-router` on `studio1` beside `ds41-router.py`, verify relay mode + direct TB5 RDMA once companion `mlx-serve` PR lands, then retire `ds41-router.py`.
