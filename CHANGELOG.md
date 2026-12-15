# Changelog

All notable changes to `mlx-router` are documented in this file.

## Unreleased (2026-12-15)

### Routing, Sidecar & Cluster
- **Per-port TB5 RDMA link health (`7904364`):** `mlx-router agent` polls `ibv_devinfo` and reports per-port RDMA states (`active`, `down`, `init`, `armed`) via `/ingest` -> `/display/state.json`; `/stats.json["cluster"]` exposes `rdma_link_specs`, and the TB5 mesh canvas colors healthy links subtly green, degraded links amber, and down links red (drawn on top with failing box/device tooltip and `up/total (N down)` count).
- **Balanced sticky spillover & faster idle sidecar reclaim (`eacf3d9`):** Spill colliding sticky requests off overloaded nodes (`home_inf >= 2 && home_inf > other_inf`) and onto empty idle peers (`home_inf >= 1 && other_inf == 0 && other_act == 0`) via RDMA without ping-ponging steady load; reclaim idle sidecar boxes under partial primary load (`any_primary >= 2` or `total_primary_inflight >= primary_count`).
- **Pre-flip KV evacuation & hot-box protection (`5c193c0`, `3cf3b75`):** Evacuate active KV caches before unloading a primary box for sidecar flip, rank cold boxes ahead of hot cached boxes on sidecar scale-out, and reconcile live sidecar ownership on router startup.
- **Intelligent per-box sidecar switching (`ecff20b`, `67085c7`, `d7d891a`):** Route non-primary models onto headless `mlx-serve` sidecars with fail-closed primary unload / idle reclaim, alias `"live"` to the active primary model, and keep `feed_guard` armed on sidecar `/v1/models` and dial errors.

### Dashboard & Telemetry
- **Live & Recent Requests table, live SSE preview & smart labels (`df46713`, `782c99e`, `8200b5c`, `61ee95d`, `86dbf2d`, `fc10114`):** Real-time active request rows with `Prefilling M/N` and fixed-width monospace `Generating N tok` pills, persistent expandable preview across live-to-recent transitions, `Follow` conversation toggle, swarm/repo/title/turn labels, and `DS41-1214` shorthand.
- **Overview layout & charts (`ab220a8`, `ecc9c10`, `ea6e0bc`, `bdd61e0`, `1da4bec`):** Integrated standalone `react-grid-layout@2.4.0/core` draggable/resizable Overview grid, full-width requests toggle, flex-clipped traffic charts, clean row borders for `LIVE`/`RECENT` headers, and neutral grey borders for idle/sleeping node cards.
- **Telemetry & chart accuracy (`c1dbfd1`, `346b7b5`, `eacf3d9`):** Capture sub-second prefill bursts in `BackendSampler`, eliminate false `Prefilling 0/N` states, align node host RAM %/GB breakdown with sidecar model chips, and dynamically scale amber prefill bars in per-node sparklines.

## 2026-12-09

- **SQLite stats, cluster power accounting & linked TP2/TP4 cards (`344783b`, #25):** Persistent request/power history in SQLite, `/stats/history.json`, and unified chassis rendering for formed TP2/TP4 groups.
- **Live RDMA rebalancing & auto TP switching (`2fa053e`, #24):** Live RDMA session rebalancing, KV auth fallback, concurrency-driven auto TP switching, and dashboard telemetry.
