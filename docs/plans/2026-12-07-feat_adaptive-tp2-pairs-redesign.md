# PR #10 Hardening & Redesign Plan (`feat/adaptive-tp2-pairs`)

This document consolidates every blocking finding from review rounds 1–4 (`pr-10`) by root-cause class, defines the structural invariants that eliminate each class without speculative rollbacks or split state, and specifies the verification failure matrix.

## 1. Findings Grouped by Root-Cause Class

### Group A — Poll Timeout Certification & Split-Lock Admission
- **R1 [P1] A timed-out poll can certify stale group reports** (`Cancelled verification retains success state`, `src/cluster/switcher.rs`): `poll_targets_until` discarded the `tokio::time::timeout` result while leaving prior `last_poll_ok == true` and old `reports` intact, allowing formation or release loops to certify stale reports after a member hung.
- **R1 [P2] A request can pass admission after its group starts draining** (`Reservation check is split across locks`, `src/cluster/switcher.rs`): `admits` checked `is_reserved` and `mode_open` under separate mutex acquisitions, allowing `run_release` to install a draining reservation between them.
- **R1 [P2] An accepted large hold budget silently disables formations** (`Invalid duration is converted to zero`, `src/cluster/switcher_groups.rs`): `Duration::try_from_secs_f64(self.config.hold_max_s).unwrap_or(Duration::ZERO)` converted finite positive values like `1e20` into `0s`, deferring formations indefinitely.

**Design rule**:
1. `poll_targets_before(group, limit) -> bool` snapshots per-backend `poll_seq` before polling and returns `false` on timeout; whenever a started poll times out (`Err(_)`), every target whose `poll_seq` did not advance has `last_poll_ok` cleared to `false`. Neither `run_form` nor `await_released_of` can certify completion on an incomplete poll (`!polled_all`), and `await_released_of` requires `last_poll_ok == true` in both grouped and two-state modes and never returns an empty missing list unless at least one full poll completed.
2. `admits` evaluates `!inner.reserved.contains_key(...) && self.mode_open_locked(...)` under a single `self.inner` mutex acquisition, and `recovery_open` evaluates `mode_open_locked` and `last_poll_ok` under a single `self.inner` mutex acquisition.
3. `hold_budget()` clamps finite positive `hold_max_s` to `86_400.0 * 365.0` (1 year, matching `src/cluster/admission.rs`), converting only non-finite or `<= 0.0` values to `Duration::ZERO`.

### Group B — Two-State Layout Coverage in Post-Slot Cap Check
- **R1 [P1] The route-slot cap check does nothing in two-state mode** (`Verification excludes a supported layout`, `src/cluster/switcher_groups.rs`): `barred_leaders` only consulted `self.formed_snapshot()`, which is always empty when `switcher.groups` is absent (legacy `TP1 <-> TP4` mode), letting requests whose cached credit was invalidated before the pick reach TP4 above `tp4.max_prompt_tokens`.

**Design rule**:
1. When `!self.grouped()`, `barred_leaders` checks `self.layout_mode_n().0 == "tp4"` and bars `self.leader_name` whenever `tp1_only` is set or `self.prompt_limit().is_some_and(|cap| cold > cap)`, using `uncached_tokens` for homed cluster backends and `prompt_tokens` otherwise.

### Group C — Branch Demand Accounting, Admission Isolation & Single-Source-of-Truth Identity
- **R1 [P1] Demand counts sticky keys instead of active sessions** (`Aggregation uses the wrong identity`, `src/router/mod.rs`): `active_session_total` counted entries in `core.sessions` (one per sticky key), collapsing multiple concurrent conversation branches sharing a sticky key into 1.
- **R2 [P1] A rejected branch still changes the demanded layout** (`Activity recorded before admission`, `src/router/mod.rs`): setting `last_seen: now` inside `assign_session` (which ran before `wait_admission_for`) caused branches that timed out or disconnected during admission to bump demand for 120 s.
- **R3 [P1] A refused request can erase concurrent successful activity** (`Rollback overwrites concurrent activity`, `src/router/mod.rs`): unconditionally restoring `prev` on all-refused erased concurrent successful activity from another request sharing the same `sid`.
- **R3 [P1] Rejected branches can evict active demand** (`Inactive entries displace active accounting`, `src/router/mod.rs`): `assign_session` inserted inactive branches into the 8-entry `ConvEntry.sids` map before admission, evicting active branches when > 8 divergent requests disconnected.
- **R4 [P1] Concurrent refusals can restore a rejected branch** (`Rollback restores uncommitted activity`, `src/router/mod.rs`): recording branch activity speculatively at dispatch (`tag_sent`) and rolling it back with a `BranchLease` let two concurrent failing requests A and B leave A's provisional write restored when B rolled back.
- **R4 [P1] An evicted conversation checkpoint can double-count its continuation** (`Activity outlives branch identity`, `src/router/mod.rs`): keeping a separate `active_branches` map outside `ConvEntry.sids` allowed pre-admission `assign_session` calls to evict a branch's checkpoint while leaving its old `sid` in `active_branches`, causing a continuation within 120 s to allocate a second `sid` and count one branch twice.

**Root-cause diagnosis**:
Every finding in Rounds 2–4 came from two coupled mistakes:
1. Mutating `ConvEntry.sids` **before admission** (`assign_session` called prior to `wait_admission_for`), allowing un-admitted or rejected requests to create entries and evict checkpoints.
2. Recording durable branch activity **speculatively at dispatch** and attempting to undo it via rollback (`BranchLease` + separate `active_branches` map), which created rollback races under concurrent refusals and identity divergence from `ConvEntry.sids`.

**Design rule (zero pre-admission mutation, zero rollback, single source of truth)**:
1. **Live read-only lookup (`Router::peek_session`)**: `uncached_now()` re-runs `peek_session(key, messages, variant)` live before admission AND inside `barred()` on every route pick (never caching a stale `pre_session_id` across `wait_admission_for`). `peek_session` checks `continued_session(&entry.sids, &chain)` read-only and returns `None` if that ancestor SID is already in-flight with a different tip.
2. **Tip-matched in-flight claiming + RAII guard (`Router::claim_inflight_branch` / `InflightBranchGuard`)**: only *after* `wait_admission_for` and `pick_route_for_request` succeed, `proxy/mod.rs` calls `claim_inflight_branch(key, messages, variant, &backend.name)` (or `acquire_inflight_branch(key, key, &backend.name)` when `messages.is_none()`):
   - First checks `core.inflight_branches[key]` for an exact `tip` match so concurrent identical requests share one `sid`.
   - Next checks `continued_session(&entry.sids, &chain)` and reuses that `sid` **only** if it is not already in-flight with a different `tip`; concurrent divergent continuations from the same committed ancestor get distinct `sid`s.
   - Otherwise uses `key` if both `entry.sids` and `inflight_branches[key]` are empty, or deterministically derives `format!("{key}.{}", &tip[..8])` (falling back to `uuid_hex_8()` on collision).
   - Stores `(count, tip, backend)` in `inflight_branches[key][sid]` and returns an RAII `InflightBranchGuard`.
3. **Commit checkpoint + durable activity in `on_finish` before `drop(tx)` (`Router::commit_session_branch`)**:
   - `UsageTail` tracks `stream_refused` stickily per SSE line (never lost if >8 KB of trailing SSE comments roll off the tail buffer), and `on_finish` detects `stream_refused` across all `2xx` statuses.
   - Inside `on_finish`, **only** when `(200..300).contains(&status_u16) && !stream_refused && !outcome.was_cut`, `commit_session_branch` stores `SessionEntry { count, tip, parent_tip, tips: chain, committed_at: Some(now), backend: Some(backend_name) }` and refreshes `table`/`sessions` (even if `sessions[key]` had been pruned). A slow earlier turn is only merged into an existing `candidate_sid` if `existing.tips.get(count) == Some(&tip)`; divergent collisions allocate a fresh `sid`.
   - Eviction above `CONV_PER_KEY` only removes expired/inactive checkpoints (`now - committed_at > ACTIVE_S` and not in-flight), retaining all currently active branches up to `sticky_size`.
   - In `src/proxy/relay.rs`, `on_finish(...)` runs **before** `drop(tx)`.
4. **Independent chat demand & generation-checked route revert (`RouteClaim`)**:
   - `active_sessions_locked(now)` and `active_session_total_locked(now)` count non-chat sticky keys from `sessions` (`rec.count_as_single == true && now - rec.ts <= ACTIVE_S`) and count chat keys directly from `convs` (committed within `ACTIVE_S`) union `inflight_branches` (count > 0), 100% independent of `sessions` pruning or first-request SSE refusals (`count_as_single: false` on chat picks). `prune_sessions_locked` also skips keys with live in-flight branches.
   - `pick_route_for_request` returns a generation-checked `RouteClaim` (saving only previously `confirmed` records); `revert_route_claim` is a no-op if any concurrent request claimed, committed, or holds an in-flight branch on `key`.
5. **Remove `BranchLease`, `rollback_branch_active`, `active_branches`, `restore_after_all_refused`, `assign_session`, and `tag_sent`** completely.

## 2. Failure Matrix

| Failure Mode | Trigger | Expected Behavior | Verification |
|---|---|---|---|
| Timed-out member poll during formation or release | S1 reported formed/released on poll 1, hangs on poll 2 while S2 completes | `poll_targets_before` returns `false`, clears `last_poll_ok["S1"] = false`; formation/release never certifies stale report | `timed_out_poll_never_certifies_stale_formed_report` |
| Final-tick deadline after partial release | S1 already verified released on poll 1, S2 ignores release, sleep crosses deadline | `S1` stays verified (`missing == ["S2"]`); only `studio2` gets restart ordered | `f15_failed_cleanup_quarantines_the_member_and_orders_a_restart` |
| Two-state TP4 credit invalidated before pick | `switcher.groups == None`, `mode == "tp4"`, prompt > `tp4.max_prompt_tokens` | `barred_leaders` returns `[leader_name]` on cold prompt or `tp1_only` | `barred_leaders_enforces_cap_in_two_state_tp4_mode` |
| Split lock in `admits` during drain start | Release installs draining reservation concurrently with `admits` | Single `inner` lock checks `!reserved && mode_open_locked` atomically | `admits` / `recovery_open` single-lock code & unit tests |
| Extreme finite `hold_max_s` (`1e20`) | Config sets `hold_max_s = 1e20`, `recover_hold_s = 0.0` | Clamped to 1 year; formation succeeds without panic or deferral | `large_finite_hold_max_s_does_not_disable_formations` |
| Divergent branch rejected at admission | Branch 2 fails `wait_admission_for` (`hold_timeout` / `client_gone`) | `peek_session` makes zero mutations; demand stays 1 | `admission_rejected_branch_does_not_raise_active_session_demand` |
| Concurrent dual refusals on same new branch | Requests A and B both dispatch on new branch, both get 400 refused on all backends | Both `InflightBranchGuard`s share 1 tip-matched `sid` and drop to 0; neither commits; demand immediately returns to 1 | `demand_counts_distinct_active_branches_under_one_sticky_key` |
| Concurrent refusal + success on same branch | Request A refused while Request B returns 200 on same branch | B commits `committed_at`; A's guard drop never touches committed state; demand stays 2 | `demand_counts_distinct_active_branches_under_one_sticky_key` |
| Flood of >8 admission-rejected branches | 12 divergent branches fail admission while 2 branches are active | `peek_session` never mutates `convs.sids`; active checkpoints never evicted; demand stays 2; continuing branch 1 reuses `sid1` (never double-counted) | `demand_counts_distinct_active_branches_under_one_sticky_key`, `admission_rejected_branch_does_not_raise_active_session_demand` |
| Concurrent identical & divergent first-turn requests | Two identical first-turn requests vs two divergent first-turn requests arrive before commit | Identical requests share 1 `sid` and count 1; divergent requests get distinct `sid`s and never overwrite each other on commit | `demand_counts_distinct_active_branches_under_one_sticky_key` |
| Long in-flight stream (>120 s) | Active request streams past `ACTIVE_S` | `has_inflight_branch_locked` keeps the key counted while in-flight | `demand_counts_distinct_active_branches_under_one_sticky_key` |
| In-band SSE `stream_refused` on HTTP 200 | Backend returns HTTP 200 SSE refusal | `on_finish` skips `commit_session_branch`, drops `InflightBranchGuard` before `drop(tx)`; demand does not stay bumped | `proxy::tests` |
