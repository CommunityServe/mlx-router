# Stats Store Design (`src/stats/mod.rs`)

Design and invariants for `mlx-router`'s persistent SQLite analytics store (`/stats/history.json` and the dashboard `Stats` tab).

## 1. Goals & Non-Goals

- **Primary goal:** Provide trailing `5m | 15m | 1h | 8h | 1d | 7d | 30d | 90d | 365d | lifetime` token, cache hit, latency, throughput, model/swarm/member/session breakdown, and electricity (`Wh`/`kWh`, Active vs Idle) analytics backed by a single embedded SQLite database (`~/.mlx-router/stats.db`).
- **Non-goal (serving isolation):** Analytics persistence is strictly secondary to inference proxying. A full disk (`ENOSPC`), unwritable path, or external SQLite lock must **never** prevent router startup, stall active inference streams, or grow router RAM without bound.

## 2. Persistence & Memory Model (Single-Engine SQLite WAL)

We intentionally use **SQLite WAL alone** — no sidecar JSONL spool files, no custom replay state machines, no 15-second volatile power buffer, and no unbounded in-memory retry vectors:

1. **Startup degradation:** If `StatsStore::open` fails in `src/server.rs`, log `stats_db_open_failed` and continue starting the proxy with `stats_store = None`.
2. **SQLite configuration:** `busy_timeout(5s)` is configured *before* `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;`, with `0600` file permissions on Unix.
3. **Bounded memory & immediate 1 Hz power flush:**
   - The dedicated DB actor thread reads from a fixed-capacity `mpsc::sync_channel::<DbMsg>(2048)` — strictly O(1) memory (`<= 2048` queued messages).
   - The actor drains at most 64 messages per transaction and commits directly to SQLite. Failed batches are **never** hoarded in an unbounded in-memory retry vector.
   - `record_power_tick` sends each 1 Hz tick's per-node `PowerMinuteDelta` and cluster `CoverageMinuteDelta` directly to the actor (no 15s in-memory `pending_minutes` buffer).
   - `send_msg` clones the `SyncSender` and drops the `self.tx` mutex *before* calling `send`/`try_send`, so a blocked `:memory:` sender can never stall `shutdown_checked()`.
4. **Explicit backpressure and persistent outage accounting (no silent data loss):**
   - For `:memory:` databases (`db_path == None`), `send_msg` blocks on the bounded `sync_channel` (zero drops, strictly bounded RAM).
   - For file-backed databases (`db_path == Some(_)`), `send_msg` uses `try_send` so proxy tasks never stall on a full or locked disk.
   - Every dropped request, dropped `PowerMinuteDelta`, or failed write/backfill increments explicit atomic counters (`write_errors`, `unpersisted_gap_requests`, `unpersisted_gap_power_deltas`), updates `last_gap_ts` at drop time via `fetch_max`, records `last_write_error`, and emits a structured log event.
   - **Atomic gap persistence into SQLite `meta`:** Inside the single-threaded actor, whenever `unpersisted_gap_requests > 0 || unpersisted_gap_power_deltas > 0`, the actor snapshots both counts (`load(Acquire)`), upserts `meta` (`gap_requests`, `gap_power_deltas`, `last_gap_ts`) inside the SQLite transaction, and calls `fetch_sub(snap, AcqRel)` **strictly after `tx.commit()` succeeds**. This runs both alongside normal write batches and opportunistically (meta-only tx) before `DbMsg::Query` and during shutdown so recovered outages persist even if traffic goes idle.
   - `/stats/history.json` reports `coverage.gap_requests` (`meta + unpersisted`), `coverage.gap_power_deltas` (`meta + unpersisted`), `coverage.last_gap_ts`, `coverage.write_errors`, `coverage.last_write_error`, and `coverage.persistence_complete = (gap_requests == 0 && gap_power_deltas == 0 && write_errors == 0)`, surfaced in the dashboard coverage bar.
   - **Terminal outage boundary:** If the filesystem remains full/unwritable all the way through process exit, neither SQLite nor `meta` can accept new bytes; in that case `shutdown_checked()` returns `Err` and logs `stats_db_shutdown_error` with exact unpersisted gap counts rather than claiming a clean flush.
5. **Backfill retry & bounded-time shutdown:**
   - While backfill paths are pending or `unpersisted_backfill_incomplete` is set, the actor polls with `rx.recv_timeout(1s)` so failed backfills and incomplete markers retry automatically once a SQLite lock clears, even when traffic goes idle.
   - `StatsStore::shutdown_checked(&self) -> Result<(), String>` sets `shutting_down = true`, drops `tx`, and waits up to 5s on a `done_rx` completion channel before joining. If a hung blocking read syscall prevents exit within 5s, it detaches the worker handle, records `backfill_incomplete`, logs `stats_db_shutdown_timeout`, and returns `Err`.
   - When the actor sees `shutting_down`, it lowers `conn.busy_timeout` to `100ms`. On the first failed write batch during shutdown, it stops blocking on SQLite, tallies all remaining drained messages into `unpersisted_gap_requests` / `unpersisted_gap_power_deltas`, returns `Err`, and exits promptly (never hanging for minutes on a locked DB).
   - `src/server.rs` calls `st.shutdown_checked()` on server exit and emits a structured `stats_db_shutdown_error` log on `Err`.

## 3. Usage Normalization, Tri-State Provenance, and JSONL Backfill

1. **Live normalization:**
   - `UsageTail` tracks `stream_usage_is_anthropic` so streamed OpenAI Responses usage (`input_tokens_details.cached_tokens`) is never mislabeled as Anthropic `cache_read_input_tokens`.
   - `extract_normalized_usage_counts` normalizes Anthropic `/v1/messages` (`input_tokens + cache_read_input_tokens + cache_creation_input_tokens`) for analytics while preserving raw `prompt_tokens` on `/requests.json`.
   - Live `/v1/messages` log entries always persist `stats_prompt_tokens` (exact normalized total) and `cache_creation_tokens` (when present) into the request JSONL.
2. **Tri-state provenance (`requests.provenance TEXT NOT NULL DEFAULT 'unknown'`):**
   - `'live'`: inserted directly from a live proxied request (`prompt_tokens_incomplete = 0`).
   - `'backfill'`: inserted from `request_log` JSONL backfill.
   - `'unknown'`: pre-existing rows migrated from an older DB schema that predates `provenance`. On schema migration from an older DB that had `from_backfill`, rows with `from_backfill != 0` are migrated to `'backfill'` while `from_backfill = 0` remains `'unknown'`.
3. **Legacy `/v1/messages` JSONL rows:**
   - Pre-existing `/v1/messages` JSONL entries written before this feature did not log `stats_prompt_tokens` or `cache_creation_tokens`.
   - When `stats_prompt_tokens` is present, or `cache_creation_tokens` is explicitly present, backfill computes the exact prompt total with `prompt_tokens_incomplete = 0`.
   - When neither is present on a `/v1/messages` row (and `prompt_tokens` or `cached_tokens` is present), backfill records the known lower bound `prompt_tokens = input + cached` and flags `prompt_tokens_incomplete = 1`.
4. **Idempotent catch-up backfill (`backfill_v4_sig:<canon_path>`):**
   - Backfill keys its progress per canonical log file path by `<size>:<mtime_ns>`, so re-enabling stats, upgrading from v1–v3 schemas, or rotating/changing the log path catches up automatically while skipping unchanged files in O(1) `stat()`.
   - Conflict resolution on `requests(id)`:
     - Complete backfilled row (`excluded.prompt_tokens_incomplete = 0 AND excluded.prompt_tokens IS NOT NULL`): updates `prompt_tokens`, `cached_tokens = COALESCE(excluded.cached_tokens, requests.cached_tokens)`, and `prompt_tokens_incomplete = 0`, preserving `provenance = 'live'` if already `'live'`.
     - Incomplete backfilled row (`excluded.prompt_tokens_incomplete != 0`):
       - `requests.provenance = 'live'`: **never** modified (valid live counts and `prompt_tokens_incomplete = 0` are preserved).
       - `requests.provenance = 'backfill'`: updated to `excluded.prompt_tokens` (lower bound) and `prompt_tokens_incomplete = 1`.
       - `requests.provenance = 'unknown'`: upgraded to `excluded.prompt_tokens` + `prompt_tokens_incomplete = 1` + `provenance = 'backfill'` when `requests.prompt_tokens IS NULL` OR `requests.prompt_tokens < excluded.prompt_tokens` OR (`requests.prompt_tokens = excluded.prompt_tokens AND requests.active_wh IS NULL AND COALESCE(excluded.cached_tokens, 0) > 0`). Notice the irreducible boundary: an `'unknown'` row with `active_wh IS NULL`, `cached = 0`, and no `stats_prompt_tokens` is preserved as-is so a valid live turn-1 row from an earlier build is never downgraded.
     - Existing `active_wh` is always preserved via `COALESCE(requests.active_wh, excluded.active_wh)`.
5. **Single shared token-bucket SQL contract (all 6 queries):**
   - `execute_history_query`, `query_time_series`, `query_by_model`, `query_by_swarm` (both member and swarm queries), and `query_by_session` all share `TOKEN_BUCKETS_SQL` (`cached`, `uncached`, `unknown_cache`) and `KNOWN_CACHE_PROMPT_SQL` (`COALESCE(SUM(...), 0)`), so incomplete rows (`prompt_tokens_incomplete != 0`) are consistently classified into `unknown_cache_tokens` and excluded from `cache_hit_rate` and `prefill_tps` across summary, time-series chart, and every breakdown table.
   - `summary` exposes `incomplete_prompt_requests` and `prompt_tokens_complete: (incomplete_prompt_requests == 0)`, surfaced in the dashboard coverage bar.

## 4. Power Attribution & Cluster Watts

1. **Monotonic event-time request attribution:** `settle_node_attribution` and `record_power_tick` advance `last_attr_ts`, `last_power_tick_ts`, and `last_cluster_tick_ts` strictly monotonically (`now > prev`, ignoring out-of-order/earlier timestamps so a slightly delayed `finish_request_energy(rid, ts_end)` can never roll `last_attr_ts` backwards and double-count energy). Concurrent node energy is split `1/k`, and `StatsNodesGuard` detaches rejected/retried route picks automatically.
2. **Exact tick active/idle split:** `active_dt_since_tick` accumulates the exact sub-second union duration covered by routed requests during `[now - dt, now]`. `active_frac = routed_active_s / dt` when `routed_active_s > 0`, falling back to `sample.active` only when no routed request touched the node during that tick (e.g. non-routed host GPU load).
3. **Cluster wall-clock coverage (`power_minute_coverage`):** Every 1 Hz tick records cluster-level elapsed wall-clock seconds into `power_minute_coverage(minute_ts, measured_s)` inside the same SQLite transaction as `power_minutes`.
   - Staggered partial node samples (e.g. 30s node A @ 100W + 30s node B @ 100W) divide 6,000 Ws by `60s` -> `100W`.
   - Overlapping partial node samples (e.g. same 30s on node A @ 100W + node B @ 100W) divide 6,000 Ws by `30s` -> `200W`.
   - Legacy multi-node partial minutes lacking a `power_minute_coverage` row report `avg_watts = null` (while still reporting exact additive `cluster_active_wh` and `cluster_idle_wh`).

## 5. Filter Encoding

- SQL `NULL` models and members serialize as JSON `null` and are filtered via explicit `model_missing=1` and `member_missing=1` query params.
- The dashboard `<select id="stats-filter-model">` encodes options with a collision-free tagged prefix (`""`, `"missing"`, `"val:<name>"`) so no literal model name can collide with the unrecorded option.
