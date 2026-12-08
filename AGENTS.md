# AGENTS.md

Repo-local rules and invariants for `mlx-router`.

## Build and test

```bash
cargo clippy --all-targets -- -D warnings -W clippy::await_holding_lock
cargo test
python3 -m unittest tests/test_dashboard_static.py tests/test_display_service.py tests/test_sampler_backend.py -v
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
  if [ -n "$OLD_PIDS" ]; then kill $OLD_PIDS; fi
  cp -p ~/opt/mlx-router/mlx-router.<SHA> ~/opt/mlx-router/mlx-router.new
  mv -f ~/opt/mlx-router/mlx-router.new ~/opt/mlx-router/mlx-router
  bash ~/bench/ds41-tp2x2.sh router
'
```

`~/bench/ds41-tp2x2.sh` regenerates `~/.mlx-router/router.json` on router start; preserve per-backend hardware metadata (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`) and any live `display.ha_dim` settings there rather than hand-editing `~/.mlx-router/router.json` alone.

## Branch demand accounting invariants (`src/router/mod.rs`, `src/proxy/mod.rs`)

- **Never mutate `convs` before admission**: read-only `peek_session` is the only lookup allowed before `wait_admission_for` and inside `barred_backends` pre-checks.
- **Claim -> re-check cap -> commit**: allocate or reuse a branch SID only after admission + route pick via `claim_branch_for_backend` (returns an RAII `InflightBranchGuard`), re-check `barred_backends` against the actual claimed SID under both the held route slot and branch guard, and commit via `commit_session_branch` strictly on non-refused 2xx completion.
- **Never rematch another SID on commit**: `commit_session_branch` commits under `candidate_sid` (the exact SID sent upstream) so prompt credit never attaches to a sibling or occupied ancestor SID.
- **Never evict active branches**: eviction above `CONV_PER_KEY` in `ConvEntry.sids` only removes expired checkpoints (`!active_inflight` and older than `ACTIVE_S`).
- **RAII route claim rollback**: `RouteClaimGuard` reverts provisional route picks (restoring `prev_confirmed_session` or removing unconfirmed entries) on every error, refusal, timeout, or client-disconnect drop path; always drop `InflightBranchGuard` before `RouteClaimGuard`.
- **Chat demand is independent of `sessions` LRU pruning**: `active_sessions_locked` counts chat keys from `convs` (committed within `ACTIVE_S`) union live `inflight_branches`, so long-running streams (>600 s) stay counted even if `sessions` prunes the sticky record.
