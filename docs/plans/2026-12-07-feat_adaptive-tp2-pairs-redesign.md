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
1. **Read-only pre-admission lookup (`Router::peek_session`)**: before `wait_admission_for`, `proxy/mod.rs` calls `peek_session(key, messages, variant) -> Option<String>`, which checks `continued_session(&entry.sids, &chain)` read-only without inserting or evicting anything in `core.convs`. Matched existing branches retain full `prompt_credit` lookup; brand-new branches return `None` (0 credit -> full `prompt_tokens`).
2. **Deterministic tip-matched in-flight preparation + RAII guard (`Router::prepare_session_branch` / `InflightBranchGuard`)**: only *after* `wait_admission_for` and `pick_route_with_cluster` succeed (inside the retry loop), `proxy/mod.rs` calls `prepare_session_branch(key, messages, variant)` (or `acquire_inflight_branch(key, key, None)` when `is_chat && messages.is_none()`):
   - First checks `continued_session(&entry.sids, &chain)` to reuse any already-committed branch `sid`.
   - Next checks `core.inflight_branches[key]` for an in-flight entry with the exact same `tip` hash, so concurrent identical requests A and B share one `sid` (matching `X-Mlx-Session-Id` header, zero prefill/streaming double-count).
   - Otherwise uses `key` if both `entry.sids` and `inflight_branches[key]` are empty, or deterministically derives `format!("{key}.{}", &tip[..8])` (falling back to `uuid_hex_8()` on collision) so concurrent *divergent* first-turn requests get distinct `sid`s and never overwrite each other.
   - Increments `core.inflight_branches[key][sid].count` and returns an RAII `InflightBranchGuard` that decrements/removes the entry on `Drop` across retries, 400 memory refusals, 502/504 errors, `client_gone`, and stream completion. No rollback code exists.
3. **Commit checkpoint + durable activity in `on_finish` before `drop(tx)` (`Router::commit_session_branch`)**:
   - Ownership of `InflightBranchGuard` moves into `on_finish` alongside `held_inflight`/`held_gen`/`held_key`.
   - Inside `on_finish`, **only** when `(200..300).contains(&status_u16) && !stream_refused && !outcome.was_cut` (matching `remember_prompt`), `commit_session_branch(key, candidate_sid, messages, variant)` (or `commit_non_msg_chat_tag(key, sid)` when `messages.is_none()`) runs **before** `remember_prompt`, `record_key_usage`, and `drop(held_branch_guard)`:
     - Matches `continued_session(&entry.sids, &chain)` first so concurrent identical branches converge onto one canonical `sid`.
     - If `candidate_sid` is already present with `existing.count > count` (slow duplicate earlier turn finishing after a later turn committed), refreshes `committed_at = Some(now)` without regressing `count`/`tip`.
     - If `candidate_sid` is already taken by an incompatible chain (`existing.count <= count`), allocates a fresh `sid` instead of overwriting the other branch.
     - Otherwise inserts/updates `entry.sids[canonical_sid] = SessionEntry { count, tip, parent_tip, committed_at: Some(now) }`, updates `entry.sent` / `entry.tagged`, and returns `canonical_sid` for `remember_prompt`.
   - In `src/proxy/relay.rs`, `on_finish(...)` runs **before** `drop(tx)` so committed checkpoints, prompt credit, and updated branch demand are visible with happens-before ordering before the client can observe EOF.
4. **Unified demand calculation**:
   - `active_sessions_locked(now)` and `active_session_total_locked(now)` include every key `k` in `core.sessions` where `(now - *ts <= ACTIVE_S || self.has_inflight_branch_locked(k)) && self.backend(name).is_some()`, so active streams running longer than `ACTIVE_S` (120 s) remain counted.
   - `active_key_sessions_locked(k, now)` computes the union of `sid`s in `core.convs[k].sids` with `committed_at.is_some_and(|ts| now - ts <= ACTIVE_S)` and `sid`s in `core.inflight_branches[k]` with `count > 0`.
   - For keys with branch checkpoints (`core.convs.get(k).is_some_and(|c| !c.sids.is_empty())`), returns that exact union count (so an expired chat key whose retry was refused by all backends cleanly counts `0`). For non-chat keys or `messages: None` keys (`sids` empty), returns `union_count.max(1)`.
5. **Remove `BranchLease`, `rollback_branch_active`, `active_branches`, `assign_session`, and `tag_sent`** completely so no pre-admission mutation or speculative rollback path remains in the codebase.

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
