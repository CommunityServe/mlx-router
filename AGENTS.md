# AGENTS.md

Repo-local rules and invariants for `mlx-router`.

## Build and test

```bash
cargo clippy --all-targets -- -D warnings -W clippy::await_holding_lock
cargo test
python3 -m unittest tests/test_dashboard_static.py -v
```

`src/config.rs` rejects unknown JSON keys with dotted paths. Validate any example or live config change with `mlx-router -c <path> --check`.

## Production deploy (`studio1:11234`)

Never overwrite `/Users/samuelreed/opt/mlx-router/mlx-router` in place (macOS code-signing / vnode cache kills running or newly spawned binaries on in-place overwrite). Always validate against the live config before stopping `:11234`:

```bash
set -euo pipefail

# 1. Build release locally and scp to a SHA-suffixed path on studio1
cargo build --release
scp target/release/mlx-router studio1:~/opt/mlx-router/mlx-router.<SHA>

# 2. On studio1: fail-fast sign, validate live router.json, stop :11234, fresh-inode swap, restart
ssh studio1 'set -euo pipefail
  bash ~/bench/signbin.sh ~/opt/mlx-router/mlx-router.<SHA>
  ~/opt/mlx-router/mlx-router.<SHA> --config ~/.mlx-router/router.json --check
  OLD_PIDS=$(lsof -tiTCP:11234 -sTCP:LISTEN || true)
  if [ -n "$OLD_PIDS" ]; then
    kill $OLD_PIDS
    for _ in $(seq 1 30); do
      lsof -tiTCP:11234 -sTCP:LISTEN >/dev/null 2>&1 || break
      sleep 0.2
    done
  fi
  cp -p ~/opt/mlx-router/mlx-router.<SHA> ~/opt/mlx-router/mlx-router.new
  mv -f ~/opt/mlx-router/mlx-router.new ~/opt/mlx-router/mlx-router
  bash ~/bench/ds41-tp2x2.sh router
'
```

`mlx-router` drains for up to 3 seconds on `SIGTERM` (`SHUTDOWN_DRAIN_TIMEOUT`), so always wait for `:11234` to clear before invoking `ds41-tp2x2.sh router` (otherwise startup fails with `EADDRINUSE`). `~/bench/ds41-tp2x2.sh` regenerates `~/.mlx-router/router.json` on router start; preserve per-backend hardware metadata (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), `cluster.idle_sleep`, and any live `display.ha_dim` settings there rather than hand-editing `~/.mlx-router/router.json` alone.

## Dashboard assets (`mlx_router/dashboard/`)

- `src/proxy/mod.rs` embeds `index.html`, `app.js`, `rgl-core.js`, and `style.css` via `include_bytes!`. `tests/test_dashboard_static.py` enforces zero external `http(s)://` URLs and zero raw `innerHTML` in `app.js`.
- `mlx_router/dashboard/rgl-core.js` is a standalone IIFE bundle of `react-grid-layout@2.4.0/core` (zero React/ReactDOM) exposing `window.RGLCore` / `globalThis.RGLCore` (`verticalCompactor`, `moveElement`, `calcGridItemPosition`, `calcXY`, `calcWH`, `bottom`, `correctBounds`, `cloneLayout`, `getLayoutItem`, `getBreakpointFromWidth`, `getColsFromBreakpoint`, `findOrGenerateResponsiveLayout`, `applyPositionConstraints`, `applySizeConstraints`, `defaultConstraints`, `validateLayoutInput`). To rebuild or upgrade it in a scratch directory:
  ```bash
  bun add react-grid-layout@2.4.0
  bun build entry.js --target=browser --format=iife --minify --outfile mlx_router/dashboard/rgl-core.js
  ```

## Branch demand accounting invariants (`src/router/mod.rs`, `src/proxy/mod.rs`)

- **Never mutate `convs` before admission**: read-only `peek_session` is the only lookup allowed before `wait_admission_for` and inside `barred_backends` pre-checks.
- **Claim -> re-check cap -> commit**: allocate or reuse a branch SID only after admission + route pick via `claim_branch_for_backend` (returns an RAII `InflightBranchGuard`), re-check `barred_backends` against the actual claimed SID under both the held route slot and branch guard, and commit via `commit_session_branch` strictly on non-refused 2xx completion.
- **Never rematch another SID on commit**: `commit_session_branch` commits under `candidate_sid` (the exact SID sent upstream) so prompt credit never attaches to a sibling or occupied ancestor SID.
- **Never evict active branches**: eviction above `CONV_PER_KEY` in `ConvEntry.sids` only removes expired checkpoints (`!active_inflight` and older than `ACTIVE_S`).
- **RAII route claim rollback**: `RouteClaimGuard` reverts provisional route picks (restoring `prev_confirmed_session` or removing unconfirmed entries) on every error, refusal, timeout, or client-disconnect drop path; always drop `InflightBranchGuard` before `RouteClaimGuard`.
- **Chat demand is independent of `sessions` LRU pruning**: `active_sessions_locked` counts chat keys from `convs` (committed within `ACTIVE_S`) union live `inflight_branches`, so long-running streams (>600 s) stay counted even if `sessions` prunes the sticky record.

## Sidecar switching (`src/sidecar.rs`)

- Each Studio runs a headless `mlx-serve` sidecar (`M1`–`M4` on `:11321`–`:11324`, `0 MB` GPU idle, launched via `~/bench/mlx-serve-sidecar.sh` and ensured by `~/bench/live-guard.sh`) alongside primary `sushi` (`S1`–`S4` on `:11311`–`:11314`).
- `SidecarPool` owns per-box transitions (`Primary` ↔ `Sidecar`): flipping to sidecar drains primary inflight, evacuates active KV caches, and calls `POST <primary>/v1/unload-model` fail-closed; reclaiming calls `POST <sidecar>/v1/unload-model {"model": m, "if_idle": true}` fail-closed. Sidecar-owned boxes are barred from Primary routing, `SwitchController`, and `Mover`.
- `reconcile_on_startup()` probes every sidecar's `/v1/models` before serving traffic so router restarts preserve live `Sidecar` ownership and never route Primary traffic onto a box holding sidecar models.
- `~/bench/model-lock.py` on all 4 Studios allows registered `ds41-group-M*.pid` sidecars only when `/v1/models` reports zero loaded models and `bytes_resident == 0` (fail-closed otherwise).
- Remember to keep the `sidecar` block in `~/bench/ds41-tp2x2.sh` / `~/.mlx-router/router.json` aligned with the live sidecar ports and model IDs (`Qwen4-35B-A3B-oQ4e-mtp`, `dust-research-v1-9b-mlx`).

## Idle sleep and DarkWake promotion (`src/cluster/sleep.rs`)

- `IdleSleepController` keeps the router host (`S1` / `studio1`) always awake in `tp1` while sleeping idle worker Studios (`S2`–`S4`) after `idle_timeout_s` via `sudo -n pmset sleepnow` over TB5 SSH (`10.254.12.2` / `10.254.13.3` / `10.254.14.4`, `StrictHostKeyChecking=yes`), guarded by strict fail-closed Latch idle checks (`display.enabled` + all target boxes in `display.nodes`) and a runtime last-serving-backend guard.
- **macOS `DarkWake` → `FullWake` invariant**: Wake-on-LAN (`E_RX_IP_PACKET`) wakes macOS into `DarkWake`, NOT `FullWake` — `pmset sleep 0` does not keep a `DarkWake` host awake, so `powerd` re-sleeps after ~10 s (`acwakelinger`) into a 15-minute maintenance-sleep loop even while `/health` answers 200. `SleepTransport::promote_wake` (`/usr/bin/caffeinate -u -t 2` over SSH, producing `DarkWake to FullWake from Deep Idle [CDNVA]`) MUST succeed fail-closed in `drive_wake`, `reconcile_on_startup`, and explicit `wake_targets` before marking a node `Awake`.
- Timestamped `sleep.<name>` markers under `cluster.layout_dir` persist across router restarts (including on `WakeFailed`) and enforce `SLEEP_SETTLE_GRACE_S = 20.0` so an early `/health` probe during the ~10–16 s sleep transition never prematurely clears a sleeping node.
