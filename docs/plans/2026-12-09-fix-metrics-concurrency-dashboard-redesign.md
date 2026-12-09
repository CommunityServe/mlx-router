# Redesign Plan: Telemetry, Live KV Rebalancing, and Dashboard Queue Accuracy

Branch: `fix-metrics-concurrency-dashboard` (PR #24)

## 1. All Blocking Findings Across Rounds 1-4

### Round 1
1. **[P1] First response bytes are treated as the first generated token** (`mlx_router/dashboard/app.js:305, 308, 334, 2237`) - `ttfb_ms` measures the first non-empty response frame (SSE metadata preamble or buffered JSON end), not the first generated token. Using it as TTFT or for prefill/decode rates produces wrong numbers.
2. **[P1] Request duration omits admission time** (`mlx_router/dashboard/app.js:333, 2230, 2231, 2234, 2236`) - `dur_ms` starts at `t0` after admission wait (`held_ms`), so displaying `dur_ms` as Total omits preceding admission waits.
3. **[P1] Unknown cache usage is displayed as a zero-percent hit rate** (`mlx_router/dashboard/app.js:300`) - Treating `cached_tokens: null` as `0` renders `0% cached` and feeds all prompt tokens into prefill tok/s.
4. **[P1] Live request sizes never appear** (`mlx_router/dashboard/app.js:2127`) - `state.feed.begin` omitted `bytes_in`, so inflight rows never populated request size.

### Round 2
5. **[P1] Tool-call metadata is counted as the first token** (`src/proxy/relay.rs:160`) - Accepting any non-empty `tool_calls` array treated index/id/type-only preamble frames as first-token arrival.

### Round 3
6. **[P1] Route selection can deadlock with the switcher** (`src/router/mod.rs:1225`) - Calling `cluster.fetch_enabled()` while holding `Router.core` mutex inverted the lock order against switcher paths holding the switcher mutex while calling `router.report()`.
7. **[P1] Router key overrides a valid client key during cache fetch** (`src/server.rs:553`) - Folding router `api_key` into `backend_api_key` gave the fallback router key higher precedence than a client-supplied `Authorization` header.
8. **[P1] Recovery waiters are counted twice in the queue total** (`mlx_router/dashboard/app.js:2161`) - Summing `adm.waiters + adm.recovery_waiters` double-counted `recovery_waiters`, which is already a subset of `waiters`.
9. **[P1] Missing queue measurements are displayed as zero** (`mlx_router/dashboard/app.js:2154, 2161, 2167`) - Substituting `0` when sampler `waiting` or admission stats were missing reported `0 queued` with no backing telemetry.

### Round 4
10. **[P1] Missing queue measurements are displayed as zero** (`mlx_router/dashboard/app.js:2191`) - When `/stats.json` had not loaded yet, `clusterObj` was null and treated as admission disabled, allowing `0 queued` when admission telemetry was unknown.
11. **[P1] Routing cooldown hides a live backend queue** (`mlx_router/dashboard/app.js:2159`) - Skipping backends with `g.down || g.state === "down"` discarded live sampler `waiting` counts during transient routing cooldowns.

## 2. Mistake Groups and Structural Design Changes

### Group A: Missing / Non-Measured Telemetry Substituted With Proxy or Zero Values (Findings 1, 3, 4, 5, 9, 10, 11)
- **Root mistake:** Frontend and parser heuristics guessed missing measurements (`ttfb_ms` -> TTFT, `cached_tokens: null` -> 0, missing `/stats.json` -> admission disabled, routing cooldown -> skip sampler, index-only `tool_calls` -> token).
- **Design rule:** Every telemetry field carries explicit presence (`Option<T>` in Rust, `null` when unknown in JS). Derived rates and zero-assertions require explicit completeness across every contributing source:
  - `UsageTail` sets `first_token_seen` strictly on non-empty generated token deltas (`text`/`thinking`/`partial_json`, `content`/`reasoning`/`reasoning_content`, `choices[].text`, Responses `*.delta`, or `tool_calls[].function.{name,arguments}` non-empty). Buffered JSON always emits `ttft_ms: null`.
  - `computeRequestSpeeds` tracks `cachedKnown = Number.isFinite(r.cached_tokens)`, `ttftMs`, and `ttfbMs` separately; prefill/decode tok/s require `ttftMs != null` (and `cachedKnown` for prefill); `ttfbMs` is always labeled `TTFB`.
  - `state.feed.begin` includes `bytes_in` at request entry.
  - Queue telemetry reads every backend's live sampler `waiting` BEFORE checking routing state (never discarding a live measurement because of `g.down`), tracks `statsLive` (`statsPollOk && lastStats`), re-renders on `/stats.json` and `/backends.json` poll transitions (including failures), exempts only borrowed backends (`layout[name].borrowed || g.state === "borrowed"`) and non-leader members of formed TP2/TP4 groups (`switcher.formed`) from `missingBackends` when their sampler is absent, and checks `admComplete = (statsLive && !cluster.enabled) || Number.isFinite(adm.waiters)`. The UI renders `"0 queued"` strictly when `allKnown && totalQueued === 0`, `"N+ queued"` when partial with `totalQueued > 0`, and `"queue —"` when unknown or partial-zero.
  - `Mover::consider_locked` checks `transfer_open` on both source and destination and skips `pair_block` targets to try subsequent ranked targets; `Mover::scan_rebalance` snapshots candidate keys before locking `Mover.state` and accounts for all in-flight `state.pending` keys homed on `src` so concurrent ticks never exceed the rebalance budget.

### Group B: Overlapping or Partial Intervals / Counts (Findings 2, 8)
- **Root mistake:** Adding or displaying overlapping/partial metrics (`dur_ms` excluding admission hold, `durMs + heldMs` double-counting legacy recovery holds, `adm.waiters + adm.recovery_waiters` double-counting a subset).
- **Design rule:**
  - `src/proxy/mod.rs` captures monotonic `t_req_start` at request entry and emits `total_ms` on every exit path, while resetting `t0` after recovery holds so `dur_ms`/`ttft_ms` measure post-hold upstream execution. Legacy rows without `total_ms` prefer wall-clock `(ts_end - ts_start) * 1000` when `held_ms > 0`.
  - Admission queue depth reads `adm.waiters` directly (already inclusive of `recovery_waiters`).

### Group C: Lock Ordering and Auth Precedence Across Subsystems (Findings 6, 7)
- **Root mistake:** Reading `ClusterApi` state while holding `Router.core`, and collapsing fallback credentials into explicit config credentials.
- **Design rule:**
  - `Router::pick_from_snapshot` snapshots all `ClusterApi` queries (`collect_drained_from`, `collect_non_admitting_from`, `switcher_active`, `fetch_enabled`) BEFORE acquiring `self.core`.
  - `RdmaTransport` and `RelayTransport` enforce strict 2-tier precedence in `extract_props_auth_header`: explicit `cluster.backend_api_key_file` > request `auth_headers` (no router-key injection inside transport). Foreground `build_fetch_auth_headers` injects `router.api_key` only for unauthenticated loopback clients (matching upstream forwarding in `src/proxy/mod.rs`), preventing unauthenticated remote requests from triggering `router.api_key`-authenticated KV transfers. Background `ClusterMoverHost` (no client request) sends `backend_api_key.or(fallback_api_key)`.

## 3. Failure Matrix

| Scenario | Previous Defect | Post-Redesign Invariant | Verified By |
|---|---|---|---|
| Buffered JSON (`ttfb_ms=10s`, `ttft_ms=null`) | Fake `TTFT` + `10 p/s` | Labels `TTFB 10.00s`, omits prefill/decode speed | `proxy_logs_inflight_bytes_in_ttft_vs_ttfb_and_admission_total_ms`, `test_dashboard_static.py` |
| OpenAI SSE `tool_calls` index/id-only preamble | Early `ttft_ms` on metadata | Waits for non-empty `function.name` or `function.arguments` | `sse_usage_tail_detects_first_token_past_metadata` |
| Admission-held request (`held_ms=60s`, `dur_ms=1s`) | Displayed `1s` / `Total 1s` | Emits monotonic `total_ms`; displays `61.00s`, `held 60.00s` | `proxy_logs_inflight_bytes_in_ttft_vs_ttfb_and_admission_total_ms`, `test_dashboard_static.py` |
| Legacy recovery-held row (`dur_ms=61s`, `held_ms=60s`, no `total_ms`) | Double-counted `121s` | Uses `ts_end - ts_start` (`61.00s`) | `test_dashboard_static.py` |
| `cached_tokens: null` with `prompt_tokens: 100` | Showed `0% cached` & fake prefill tok/s | Omits `% cached` & prefill tok/s | `test_dashboard_static.py` |
| Live inflight POST with body | Empty live size | `feed.begin` includes `bytes_in`, renders formatted size | `proxy_logs_inflight_bytes_in_ttft_vs_ttfb_and_admission_total_ms`, `test_dashboard_static.py` |
| Non-grouped switcher + `pick_route_for_request` | AB-BA deadlock (`core` -> `switcher`) | `cluster.fetch_enabled()` called before locking `self.core` | `live_sticky_spillover_balances_eight_sessions_off_s1_without_ping_pong` (calls `router.report()` inside `fetch_enabled()`) |
| Router key set, `backend_api_key_file` unset, client sends distinct backend key or unauthenticated remote request | Router key overwrote client key -> 401 or allowed unauthenticated remote KV fetch | `extract_props_auth_header` uses request `auth_headers`; loopback-only fallback in `build_fetch_auth_headers` | `configured_backend_api_key_overrides_router_auth_headers_on_props` |
| Background mover with `MLX_ROUTER_API_KEY` only | Missing auth on non-loopback `/props` -> 401 -> `mixed_build` | `ClusterMoverHost::auth_headers` falls back to `router.api_key`; 401/403 reported as `auth_error` | `props_enforces_serving_api_key_and_never_sends_cache_transfer_key`, live `studio1:11234` RDMA |
| Admission `waiters: 1, recovery_waiters: 1` | Showed `2 queued` | Counts `adm.waiters` once -> `1 queued` | `test_dashboard_static.py` |
| `/stats.json` failed while `/backends.json` says `waiting: 0` | Showed `0 queued` | `statsPollOk=false` -> `allKnown=false` -> `queue —` | `test_dashboard_static.py` (`statsHttpFail`) |
| TP4 formed group (`S2..S4` followers `state=drained`, `b.ok=false`, `S1` `waiting=0`) | Permanently showed `queue —` | Formed non-leader members exempt from `missingBackends` -> `0 queued` | `test_dashboard_static.py` |
| Backend in routing cooldown (`g.down=true`) with sampler `waiting: 1` | Skipped backend -> `0 queued` | Reads live sampler `waiting` regardless of `g.down` -> `1 queued (S1:1)` | `test_dashboard_static.py` |
