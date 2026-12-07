# PR #9 Hardening & Redesign Plan (`feat/standard-cache-transfer-api`)

This document consolidates every blocking finding from review rounds 1–4 (`pr-9`) by root-cause class, states the structural invariant that eliminates each class, and defines the verification failure matrix.

## 1. Findings Grouped by Root-Cause Class

### Group A — Transport Scheme & Credential Domain Isolation
- **R1 [P0] Send cache and router secrets over plaintext to HTTPS backends**: `post_json_http`, `RelayTransport::transfer`, `InternalClient::call`, and `SwitchController::quiesce_rdma_all` opened raw TCP connections without checking `backend.scheme == "http"`.
- **R1 [P1] Use the router credential as the backend serving credential**: `src/server.rs` wired router `api_key` into `RdmaTransport`/`RelayTransport` for `GET /props`.
- **R2 [P1] Use the backend credential for authenticated background moves**: `ClusterMoverHost::auth_headers` injected `router.api_key()`, and `extract_props_auth_header` preferred `auth_headers` ahead of `cluster.backend_api_key_file`.
- **R1 [P1] Correct the copyable default configuration**: `README.md` default schema listed active secret file paths (`~/.mlx-router/internal_key`, `~/.mlx-router/cache_transfer_key`) instead of `null`, causing `--check` to fail on a fresh copy.

**Design rule**:
1. Every outbound raw-TCP helper (`send_json_http_raw`, `RelayTransport::transfer`, `InternalClient::call`, `SwitchController::quiesce_rdma_all`, `ProgressWatchdog::fetch_metrics_http`) enforces `backend.scheme == "http"` before socket creation or header formatting. Non-`http` backends fail closed with `unsupported scheme`.
2. Three strictly separated credential domains:
   - Router admin/feed key (`api_key_file` / `api_key_env`): loopback/feed auth only; never sent to `/props` or `/v1/cache/*` (neither `ClusterMoverHost::auth_headers` nor `build_fetch_auth_headers` injects `router.api_key()`).
   - Backend serving key (`cluster.backend_api_key_file`, optional): takes precedence on `GET /props` and in `ClusterMoverHost::auth_headers()`; when unset, request-path `GET /props` falls back to client-supplied `Authorization` / `X-Api-Key` headers.
   - Cache transfer key (`cluster.cache_transfer_key_file`, optional): exclusively sent on `/v1/cache/*` and `/v1/cache/rdma/*`; never sent to `/props`, and client auth headers are never forwarded to `/v1/cache/*`.
3. Default schema docs set all optional secret paths to `null` to match `default_config()`.

### Group B — Paired Probe Error Propagation & Version Parsing
- **R1 [P1] Preserve backend failure handling when the destination probe cannot connect**: `check_fresh_props` only checked `src_err` for `connect: `, turning a dead destination into `mixed_build` instead of calling `mark_failed`.
- **R2 [P2] Mark both backends failed when both probes cannot connect**: returning early on `src_err` skipped marking `dst` failed when both `src` and `dst` refused connections.
- **R2/R1 [P2] Fall back when the preferred version field is unusable**: `.get("server_version").or_else(...)` short-circuited on `{"server_version": null}` or `""` without checking `settings.version`.
- **R1 [P1] Make the oversized-export test reach the export**: `hardening_adversarial.rs` returned an oversized response on `/props` instead of `/v1/cache/export`.

**Design rule**:
1. `check_fresh_props` collects both `src_conn` and `dst_conn` via `connect_error_reason()` (including TCP connect timeouts reported as `HttpCallErr::Connect("timed out")` from `send_json_http_raw`) and returns `PropsCheckError::Connect { src_reason, dst_reason }`. Every caller marks every failed side via `mark_failed`.
2. `extract_props_version` validates each candidate string (`trim`, non-empty, non-`"unknown"` when required) before deciding whether to fall back from `server_version` to `settings.version`.
3. The adversarial oversized-export test serves valid `/props` on both `src` and `dst`, serves `Content-Length: u64::MAX` on `POST /v1/cache/export`, and asserts `export_hit == true`.

### Group C — Snapshot Atomicity & Observation-Keyed Telemetry History
- **R1 [P2] Sample telemetry history once per observation**: `renderTelemetryStrip` pushed to `clusterHist` on every stats/backends/display render and canvas redraw.
- **R2 [P1] Key telemetry history to measurements rather than response time**: using `lastBackends.now` (generated per HTTP snapshot request) recorded duplicates when polling faster than the sampler interval.
- **R2 [P2] Continue display history after backend polling fails**: gating display history on `!(lastBackends && lastBackends.now != null)` froze display sparklines forever after a single backend poll succeeded and later failed.
- **R3 [P1] Record distinct display observations with unchanged values**: keying display observations by metric values suppressed steady identical readings, keeping sparklines blank.
- **R4 [P2] Capture display values and observation time atomically**: Python `DisplayService.state()` called `nodes_with_sources()` (releasing `board.lock`) and then read `node_seen_at()` under a separate lock acquisition, allowing a concurrent `ingest` to pair old values with a new `seen_at`.

**Design rule**:
1. Both Rust (`Board::nodes_snapshot`) and Python (`Board.nodes_snapshot`) capture `(views, sources, seen_at, rates_seen_at)` in a single critical section under the board mutex so every serialized node's own fields carry its own `seen_at`, while mirrored TP follower rates carry the leader's observation time in `rates_seen_at` without altering the follower's `seen_at`.
2. Dashboard `renderTelemetryStrip` never mutates history on redraws; `recordClusterHistory(source, vals, hosts, dispNodes)` scopes observation watermarks strictly to nodes contributing to the aggregate (`hosts` when backends exist, else `dispNodes`) and shares monotonic sampler watermarks per host between `/backends.json` and `/display/state.json`:
   - `source === "backends"`: records when `backendsPollOk` and a live (`b.ok === true`) backend's `fetched_at` advances past both its own watermark and any fresher display sampler watermark already recorded for that host; failed sampler polls never count as measurements.
   - `source === "display"`: considers only matched `h.dn` nodes (or `dispNodes` in display-only mode), recording when an agent's `seen_at` advances or when a display sampler's `seen_at` advances strictly past the host's highest recorded sampler timestamp.

### Group D — Dashboard Health, Aggregation, Topology & Interactive State
- **R1 [P1] Keep sampler failures separate from backend health**: `b.ok === false` marked serving backends `DOWN`, added them to `#header-anomaly`, and replaced decode rate with `OFF`.
- **R1 [P1] Aggregate memory only across matching measurements and capacities**: summing `memory_gb` across nodes without `mem_total_gb` (or capacity without measurement) skewed cluster memory %.
- **R1 [P1] Do not count one host's telemetry once per backend**: iterating per backend multiplied host watts, cores, capacity, and display telemetry when two backends shared a `box`.
- **R1 [P1] Keep expanded overview request details open during polling** and **R2 [P1] Preserve prompt selection during request polling**: replacing DOM nodes on 3s polls collapsed `<details>` and destroyed text selection inside `<pre>`.
- **R1 [P2] Draw the configured mesh instead of a complete graph**: `drawMeshCanvas` sliced to 4 nodes and connected all pairs regardless of `rdma_links`.

**Design rule**:
1. Backend availability (`isDown`, `#header-anomaly`, `OFF`) reads router health (`g.down || g.state === "down"`) exclusively; sampler failure (`b.ok === false`) surfaces as a non-fatal `metrics off` badge.
2. Cluster telemetry aggregates host-level quantities (`gpu`, `cpu`, `watts`, `temp`, `cpu_cores`, `gpu_cores`, `chip`, `mem_total_gb`) once per unique `hostKey = b.box || name`, and computes `avgMem` strictly over hosts with both a measured `memory_gb` and positive `mem_total_gb`.
3. `WiredCluster::stats()` emits `rdma_pairs` alongside `rdma_links`; `drawMeshCanvas` lays out all nodes (2×2 for ≤4, ellipse for ≥5) and draws only explicitly configured edges.
4. Overview request rendering indexes live completed rows by `(rowKey, rowSig)` and reconciles children incrementally (`insertBefore`/`removeChild`) so unchanged `<details>`/`<pre>` DOM nodes remain mounted and preserve both open state and text selection across polls.

## 2. Failure Matrix

| Failure Mode | Trigger | Expected Behavior | Verification |
|---|---|---|---|
| Plaintext credential leak to HTTPS backend | Backend configured as `https://...` with `backend_api_key` or `cache_transfer_key` | Refused before `TcpStream::connect`; 0 bytes sent; `unsupported scheme` error | `https_backend_refused_without_plaintext_tcp_or_secrets` |
| Router vs backend key separation | `router.api_key != backend_api_key` during background move or client request | `/props` receives `backend_api_key` (or client `auth_headers` when unset); `/v1/cache/*` receives only `cache_transfer_key` | `configured_backend_api_key_overrides_router_auth_headers_on_props`, `props_uses_client_auth_headers_and_falls_back_from_null_version` |
| Dual or destination `/props` connect failure | `dst` (or both `src` and `dst`) refuses TCP connection | `mark_failed` called for every unreachable side; never misclassified as `mixed_build` | `dst_props_connect_refused_marks_dst_failed` |
| Null/empty `server_version` in `/props` | `{"server_version": null, "settings": {"version": "v1"}}` | Falls back to `settings.version` | `props_uses_client_auth_headers_and_falls_back_from_null_version` |
| Oversized export `Content-Length` | `POST /v1/cache/export` returns `Content-Length: u64::MAX` | `/props` succeeds, export handler reached (`export_hit == true`), fails cleanly without panic | `peer_fetch_different_dst_does_not_false_import_and_huge_content_length_never_panics` |
| Concurrent display `ingest` during `state()` | `POST /ingest` updates node while `GET /display/state.json` runs | Single lock snapshots `(views, sources, seen_at)` atomically; no value/timestamp skew | `DisplayService` unit tests (Rust + Python) |
| Steady display readings while `/backends.json` fails | Backend polls error; display polls return identical values with advancing `seen_at` | History records 1 point per new `seen_at` (sparkline renders steady line); duplicate reads at same `seen_at` ignored | `test_dashboard_static.py` + `test_display_service.py` |
| Sampler 401/404 on healthy backend | `/health` 200, `/metrics.json` 401 (`b.ok == false`) | Card remains healthy with `metrics off` badge; excluded from `#header-anomaly` | `test_dashboard_static.py` |
| Selection inside expanded overview prompt | User expands `<details>` and selects text across 3s poll | Existing `<details>`/`<pre>` DOM node reused in place without detachment | `test_dashboard_static.py` (`ovReopened[0] === ovDetails[0]`) |
