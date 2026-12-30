//! Routing-faithful uncensored mean flow-time event simulator (`1..=32` streams, `< 500 us`).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::solver::model::UnitModel;
use crate::solver::signature::{
    BoundedLruMap, EdgeKey, EdgeTransferModel, EdgeTransport, TopologyClass, UnitSignature,
    MAX_CANDIDATES_PER_TICK,
};

pub const B_MEM_MAX: f64 = 10.0;
pub const MAX_FLOW_S: f64 = 600.0;
pub const MAX_SIM_JOBS: usize = 128;
pub const IDLE_SYNTH_PROMPT_TOKENS: f64 = 32_768.0;
pub const IDLE_SYNTH_DECODE_TOKENS: f64 = 256.0;
const EPS_TOK: f64 = 1.0e-6;
const EPS_T: f64 = 1.0e-6;
const MAX_SIM_EVENTS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingPolicy {
    ActualLegacyRouter,
    SolverAwareRouter,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimJob {
    pub id: u64,
    pub sticky_key: Option<String>,
    pub home_group: Option<String>,
    pub arrival_s: f64,
    pub prefill_remaining: f64,
    pub decode_remaining: f64,
    pub ctx_tokens: f64,
    pub kv_bytes: u64,
    pub is_active: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GroupSpec {
    pub name: String,
    pub members: Vec<String>,
    pub leader: String,
    pub signature: UnitSignature,
    pub width: u8,
    pub max_slots: usize,
    pub room_mib: u64,
    pub floor_mib: u64,
    pub transfer_open: bool,
    pub healthy: bool,
    pub leased_or_sidecar: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Partition {
    pub id: String,
    pub groups: Vec<GroupSpec>,
}

impl Partition {
    pub fn from_groups(mut groups: Vec<GroupSpec>) -> Self {
        groups.sort_by(|a, b| a.name.cmp(&b.name));
        let id = groups
            .iter()
            .map(|g| g.name.as_str())
            .collect::<Vec<_>>()
            .join("+");
        Self { id, groups }
    }

    pub fn leader_count(&self) -> usize {
        self.groups
            .iter()
            .filter(|g| g.healthy && !g.leased_or_sidecar && g.max_slots > 0)
            .count()
    }

    pub fn room_min_and_floor(&self) -> (u64, u64) {
        let mut room_min = u64::MAX;
        let mut floor_max = 0u64;
        for g in &self.groups {
            if !g.healthy || g.leased_or_sidecar {
                continue;
            }
            room_min = room_min.min(g.room_mib);
            floor_max = floor_max.max(g.floor_mib);
        }
        if room_min == u64::MAX {
            (0, 0)
        } else {
            (room_min, floor_max)
        }
    }

    pub fn is_symmetric(&self) -> bool {
        let mut widths = self.groups.iter().map(|g| g.width);
        let Some(first) = widths.next() else {
            return true;
        };
        widths.all(|w| w == first)
    }

    pub fn covers_same_nodes(&self, other: &Partition) -> bool {
        let a: BTreeSet<&str> = self
            .groups
            .iter()
            .flat_map(|g| g.members.iter().map(String::as_str))
            .collect();
        let b: BTreeSet<&str> = other
            .groups
            .iter()
            .flat_map(|g| g.members.iter().map(String::as_str))
            .collect();
        a == b
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TransitionParams {
    pub drain_s: f64,
    pub down_drain_s: f64,
    pub preimport_s: f64,
    pub quiesce_s: f64,
    /// Measured separately after preimport, quiesce, and drain.
    pub t1_t3_s: f64,
    /// Probability `[0, 1]` of partial multi-group release timeout outcome.
    pub p_timeout: f64,
    pub kv_miss_overhead_s: f64,
}

impl Default for TransitionParams {
    fn default() -> Self {
        Self {
            drain_s: 0.0,
            down_drain_s: 60.0,
            preimport_s: 0.0,
            quiesce_s: 0.0,
            t1_t3_s: 0.0,
            p_timeout: 0.0,
            kv_miss_overhead_s: 0.0,
        }
    }
}

impl TransitionParams {
    pub fn preamble_s(&self) -> f64 {
        let drain = self.drain_s.max(0.0).min(self.down_drain_s.max(0.0));
        let pre = self.preimport_s.max(0.0);
        let q = self.quiesce_s.max(0.0);
        let t13 = self.t1_t3_s.max(0.0);
        let total = drain + pre + q + t13;
        if total.is_finite() { total } else { 0.0 }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScoreBreakdown {
    pub decode_s: f64,
    pub prefill_s: f64,
    pub queue_s: f64,
    pub transition_s: f64,
    pub kv_miss_s: f64,
    pub mem_barrier_s: f64,
    pub total_s: f64,
    pub adv: f64,
    pub drained_jobs: usize,
    pub capped_jobs: usize,
    pub partial_timeout_simulated: bool,
    pub hit_event_cap: bool,
}

/// Finite bounded soft memory barrier (`0.0` for `P_cur` or when `floor_mib == 0`).
pub fn memory_barrier_s(is_current: bool, room_min_mib: u64, floor_mib: u64) -> f64 {
    if is_current || floor_mib == 0 {
        return 0.0;
    }
    let ratio = room_min_mib as f64 / floor_mib as f64;
    let deficit = (1.25 - ratio).max(0.0);
    (5.0 * deficit * deficit).min(B_MEM_MAX)
}

/// Signed normalized advantage in `(-inf, 1.0]` with strictly positive denominator.
fn signed_advantage(t_cur: f64, t_cand: f64) -> f64 {
    let denom = t_cur.max(1.0);
    let raw = (t_cur - t_cand) / denom;
    if raw.is_finite() {
        raw.min(1.0)
    } else {
        0.0
    }
}

/// Return whether a group spec is structurally and topologically valid for a **new** candidate.
fn is_valid_new_group(g: &GroupSpec) -> bool {
    let mut member_seen = BTreeSet::new();
    let unique_members = g.members.iter().all(|m| member_seen.insert(m.as_str()));
    g.healthy
        && !g.leased_or_sidecar
        && g.max_slots > 0
        && unique_members
        && g.members.len() == g.width as usize
        && g.signature.width == g.width
        && g.signature.validate().is_ok()
        && g.members.iter().any(|m| m == &g.leader)
        && (g.width < 2 || g.signature.topology == TopologyClass::FullMesh)
}

/// Return whether `g` is retained verbatim (`name`, `members`, `width`, `leader`, `signature`) from `p_cur`.
pub fn is_retained_group(p_cur: &Partition, g: &GroupSpec) -> bool {
    p_cur.groups.iter().any(|cg| {
        cg.name == g.name
            && cg.members == g.members
            && cg.width == g.width
            && cg.leader == g.leader
            && cg.signature == g.signature
    })
}

fn is_eligible_partition_group(p_cur: &Partition, g: &GroupSpec) -> bool {
    if !is_valid_new_group(g) {
        return false;
    }
    if is_retained_group(p_cur, g) {
        return true;
    }
    !p_cur.groups.iter().any(|cg| cg.name == g.name) && (g.width < 2 || g.room_mib >= g.floor_mib)
}

/// Validate a partial timeout outcome against `p_cur` and target `cand`:
/// every group must be retained verbatim from either `p_cur` or `cand`.
pub(crate) fn is_valid_partial_outcome(
    p_cur: &Partition,
    cand: &Partition,
    partial: &Partition,
) -> bool {
    is_valid_new_partition(p_cur, partial)
        && partial
            .groups
            .iter()
            .all(|g| is_retained_group(p_cur, g) || is_retained_group(cand, g))
}

/// Validate a non-current candidate partition: unique group names, unique disjoint members,
/// exact node coverage of `p_cur`, valid group specs, no same-name redefinition of `p_cur`
/// groups, and forming floor `room_mib >= floor_mib` for newly formed `width >= 2` groups.
pub fn is_valid_new_partition(p_cur: &Partition, cand: &Partition) -> bool {
    if cand.groups.is_empty() {
        return false;
    }
    let cur_nodes: BTreeSet<&str> = p_cur
        .groups
        .iter()
        .flat_map(|g| g.members.iter().map(String::as_str))
        .collect();
    let mut names: BTreeSet<&str> = BTreeSet::new();
    let mut covered: BTreeSet<&str> = BTreeSet::new();
    for g in &cand.groups {
        if !names.insert(g.name.as_str()) || !is_eligible_partition_group(p_cur, g) {
            return false;
        }
        for m in &g.members {
            if !covered.insert(m.as_str()) {
                return false;
            }
        }
    }
    covered == cur_nodes
}

/// Generate up to `MAX_CANDIDATES_PER_TICK` valid non-overlapping candidate partitions.
/// `p_cur` and retained groups (`name`, `members`, `width`, `leader`, `signature`) are exempt
/// from forming floor checks; same-name groups differing from `p_cur` are excluded.
pub fn generate_candidates(
    p_cur: &Partition,
    available_groups: &[GroupSpec],
    allow_asymmetric: bool,
) -> Vec<Partition> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    seen.insert(p_cur.id.clone());
    out.push(p_cur.clone());

    let usable: Vec<&GroupSpec> = available_groups
        .iter()
        .filter(|g| is_eligible_partition_group(p_cur, g))
        .collect();
    let target_nodes: BTreeSet<&str> = p_cur
        .groups
        .iter()
        .flat_map(|g| g.members.iter().map(String::as_str))
        .collect();
    if target_nodes.is_empty() {
        return out;
    }

    let mut chosen: Vec<GroupSpec> = Vec::new();
    let mut covered: BTreeSet<&str> = BTreeSet::new();
    backtrack_partitions(
        0,
        &usable,
        &target_nodes,
        &mut covered,
        &mut chosen,
        allow_asymmetric,
        &mut seen,
        &mut out,
    );
    out
}

#[allow(clippy::too_many_arguments)]
fn backtrack_partitions<'a>(
    start: usize,
    usable: &[&'a GroupSpec],
    target_nodes: &BTreeSet<&'a str>,
    covered: &mut BTreeSet<&'a str>,
    chosen: &mut Vec<GroupSpec>,
    allow_asymmetric: bool,
    seen: &mut BTreeSet<String>,
    out: &mut Vec<Partition>,
) {
    if out.len() >= MAX_CANDIDATES_PER_TICK {
        return;
    }
    if covered.len() == target_nodes.len() {
        let part = Partition::from_groups(chosen.clone());
        if (allow_asymmetric || part.is_symmetric()) && seen.insert(part.id.clone()) {
            out.push(part);
        }
        return;
    }
    for idx in start..usable.len() {
        if out.len() >= MAX_CANDIDATES_PER_TICK {
            return;
        }
        let g = usable[idx];
        if chosen.iter().any(|c| c.name == g.name)
            || g.members
                .iter()
                .any(|m| !target_nodes.contains(m.as_str()) || covered.contains(m.as_str()))
        {
            continue;
        }
        for m in &g.members {
            covered.insert(m.as_str());
        }
        chosen.push(g.clone());
        backtrack_partitions(
            idx + 1,
            usable,
            target_nodes,
            covered,
            chosen,
            allow_asymmetric,
            seen,
            out,
        );
        chosen.pop();
        for m in &g.members {
            covered.remove(m.as_str());
        }
    }
}

#[derive(Debug, Clone)]
struct RunningJob {
    group_idx: usize,
    arrival_s: f64,
    kv_transfer_s: f64,
    startup_s: f64,
    prefill_rem: f64,
    decode_rem: f64,
    ctx_tokens: f64,
    decode_acc_s: f64,
    prefill_acc_s: f64,
    queue_acc_s: f64,
    transition_acc_s: f64,
    kv_miss_acc_s: f64,
}

#[derive(Debug, Clone)]
struct QueuedJob {
    job: SimJob,
    eligible_s: f64,
    sticky_home_idx: Option<usize>,
    migrated: bool,
    old_leader: Option<String>,
}

/// Evaluate one candidate partition against `p_cur` using an exact uncensored event loop.
///
/// Accepts arrivals strictly inside `[0.0, horizon_s]`, then stops arrivals and drains `J` until
/// empty (capped at `MAX_FLOW_S`). When `jobs` is empty, injects one synthetic solo prompt
/// (`32k` uncached, `256` decode) so idle clusters consolidate gracefully.
#[allow(clippy::too_many_arguments)]
pub fn simulate_partition(
    p_cur: &Partition,
    candidate: &Partition,
    jobs: &[SimJob],
    horizon_s: f64,
    models: &BoundedLruMap<UnitSignature, UnitModel>,
    edges: &BoundedLruMap<EdgeKey, EdgeTransferModel>,
    routing: RoutingPolicy,
    transition: &TransitionParams,
    partial_timeout_partition: Option<&Partition>,
) -> ScoreBreakdown {
    let is_current = candidate.id == p_cur.id;
    let normal = simulate_once(
        p_cur,
        candidate,
        jobs,
        horizon_s,
        models,
        edges,
        routing,
        transition,
        is_current,
    );

    let p_to = transition.p_timeout.clamp(0.0, 1.0);
    if !is_current && p_to > 0.0 {
        if let Some(partial) = partial_timeout_partition {
            if !is_valid_partial_outcome(p_cur, candidate, partial) {
                return normal;
            }
            let partial_score = simulate_once(
                p_cur,
                partial,
                jobs,
                horizon_s,
                models,
                edges,
                routing,
                transition,
                false,
            );
            let w_n = 1.0 - p_to;
            let blend = |a: f64, b: f64| w_n * a + p_to * b;
            let (room_min, floor_mib) = candidate.room_min_and_floor();
            let mem_barrier = memory_barrier_s(false, room_min, floor_mib);
            let mean_flow = blend(
                normal.total_s - normal.mem_barrier_s,
                partial_score.total_s - partial_score.mem_barrier_s,
            );
            let capped = normal.capped_jobs.max(partial_score.capped_jobs).min(normal.drained_jobs + normal.capped_jobs);
            let total_jobs = normal.drained_jobs + normal.capped_jobs;
            return ScoreBreakdown {
                decode_s: blend(normal.decode_s, partial_score.decode_s),
                prefill_s: blend(normal.prefill_s, partial_score.prefill_s),
                queue_s: blend(normal.queue_s, partial_score.queue_s),
                transition_s: blend(normal.transition_s, partial_score.transition_s),
                kv_miss_s: blend(normal.kv_miss_s, partial_score.kv_miss_s),
                mem_barrier_s: mem_barrier,
                total_s: mean_flow + mem_barrier,
                adv: 0.0,
                drained_jobs: total_jobs.saturating_sub(capped),
                capped_jobs: capped,
                partial_timeout_simulated: true,
                hit_event_cap: normal.hit_event_cap || partial_score.hit_event_cap,
            };
        }
    }
    normal
}

#[allow(clippy::too_many_arguments)]
fn simulate_once(
    p_cur: &Partition,
    candidate: &Partition,
    raw_jobs: &[SimJob],
    horizon_s: f64,
    models: &BoundedLruMap<UnitSignature, UnitModel>,
    edges: &BoundedLruMap<EdgeKey, EdgeTransferModel>,
    routing: RoutingPolicy,
    transition: &TransitionParams,
    is_current: bool,
) -> ScoreBreakdown {
    let synth_idle = [SimJob {
        id: 0,
        sticky_key: None,
        home_group: None,
        arrival_s: 0.0,
        prefill_remaining: IDLE_SYNTH_PROMPT_TOKENS,
        decode_remaining: IDLE_SYNTH_DECODE_TOKENS,
        ctx_tokens: IDLE_SYNTH_PROMPT_TOKENS,
        kv_bytes: 0,
        is_active: false,
    }];
    let effective_jobs: &[SimJob] = if raw_jobs.is_empty() {
        &synth_idle
    } else {
        raw_jobs
    };

    let h = horizon_s.clamp(10.0, 120.0);
    let mut arrivals: Vec<SimJob> = effective_jobs
        .iter()
        .filter_map(|j| {
            if !j.arrival_s.is_finite() || j.arrival_s > h {
                return None;
            }
            if j.arrival_s < 0.0 {
                if j.is_active {
                    let mut active = j.clone();
                    active.arrival_s = 0.0;
                    return Some(active);
                }
                return None;
            }
            Some(j.clone())
        })
        .collect();
    if arrivals.is_empty() {
        arrivals.push(synth_idle[0].clone());
    }
    arrivals.sort_by(|a, b| a.arrival_s.total_cmp(&b.arrival_s).then_with(|| a.id.cmp(&b.id)));

    let admitting: Vec<usize> = candidate
        .groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.healthy && !g.leased_or_sidecar && g.max_slots > 0)
        .map(|(i, _)| i)
        .collect();

    let (room_min, floor_mib) = candidate.room_min_and_floor();
    let mem_barrier = memory_barrier_s(is_current, room_min, floor_mib);
    let n_jobs = arrivals.len();

    if admitting.is_empty() {
        return ScoreBreakdown {
            decode_s: 0.0,
            prefill_s: 0.0,
            queue_s: MAX_FLOW_S,
            transition_s: 0.0,
            kv_miss_s: 0.0,
            mem_barrier_s: mem_barrier,
            total_s: MAX_FLOW_S + mem_barrier,
            adv: 0.0,
            drained_jobs: 0,
            capped_jobs: n_jobs,
            partial_timeout_simulated: false,
            hit_event_cap: false,
        };
    }

    let max_arrival_s = arrivals.last().map(|j| j.arrival_s).unwrap_or(0.0);
    let sim_cap = max_arrival_s + MAX_FLOW_S;

    let preamble_s = if is_current {
        0.0
    } else {
        transition.preamble_s()
    };
    let retained_group_names: BTreeSet<&str> = candidate
        .groups
        .iter()
        .filter(|g| is_retained_group(p_cur, g))
        .map(|g| g.name.as_str())
        .collect();
    let group_ready_s: Vec<f64> = candidate
        .groups
        .iter()
        .map(|g| {
            if is_current || retained_group_names.contains(g.name.as_str()) {
                0.0
            } else {
                preamble_s
            }
        })
        .collect();

    let old_leader_by_group: BTreeMap<&str, &str> = p_cur
        .groups
        .iter()
        .map(|g| (g.name.as_str(), g.leader.as_str()))
        .collect();

    let group_models: Vec<UnitModel> = candidate
        .groups
        .iter()
        .map(|g| {
            models
                .get(&g.signature)
                .cloned()
                .unwrap_or_else(|| UnitModel::from_signature(&g.signature))
        })
        .collect();

    let mut sticky_home: BTreeMap<String, usize> = BTreeMap::new();
    let mut routed_counts: Vec<u64> = vec![0; candidate.groups.len()];
    let mut running: Vec<RunningJob> = Vec::new();
    let mut queued: Vec<QueuedJob> = Vec::new();
    let mut finished_flows: Vec<f64> = Vec::with_capacity(n_jobs);
    let mut sum_decode = 0.0;
    let mut sum_prefill = 0.0;
    let mut sum_queue = 0.0;
    let mut sum_transition = 0.0;
    let mut sum_kv_miss = 0.0;
    let mut capped_jobs = 0usize;

    let mut next_arr_idx = 0usize;
    let mut t = 0.0_f64;
    let n_groups = candidate.groups.len();
    let mut inflight_scratch = vec![0u64; n_groups];
    let mut substantial_scratch = vec![0usize; n_groups];
    let mut c_pre = vec![0u32; n_groups];
    let mut c_dec = vec![0u32; n_groups];
    let mut ctx_sum = vec![0.0; n_groups];
    let mut r_pre_each = vec![0.0; n_groups];
    let mut r_dec_each = vec![0.0; n_groups];

    let queue_push = |job: SimJob,
                          queued: &mut Vec<QueuedJob>,
                          sticky_home: &BTreeMap<String, usize>| {
        let on_retained = job
            .home_group
            .as_deref()
            .is_some_and(|hn| retained_group_names.contains(hn));
        let job_preamble = if on_retained { 0.0 } else { preamble_s };
        let eligible_s = if job_preamble > job.arrival_s {
            job_preamble
        } else {
            job.arrival_s
        };
        let old_leader = job
            .home_group
            .as_deref()
            .and_then(|hn| old_leader_by_group.get(hn).copied())
            .map(str::to_string);
        let mapped_home = job
            .home_group
            .as_deref()
            .and_then(|hn| candidate.groups.iter().position(|g| g.name == hn))
            .or_else(|| {
                job.sticky_key
                    .as_deref()
                    .and_then(|k| sticky_home.get(k).copied())
            })
            .or_else(|| {
                old_leader.as_deref().and_then(|ld| {
                    candidate
                        .groups
                        .iter()
                        .position(|g| g.healthy && g.members.iter().any(|m| m == ld))
                })
            });
        let migrated = !is_current
            && job.is_active
            && mapped_home
                .and_then(|gi| candidate.groups.get(gi))
                .is_none_or(|g| {
                    old_leader
                        .as_deref()
                        .is_none_or(|ld| !g.members.iter().any(|m| m == ld))
                });
        queued.push(QueuedJob {
            job,
            eligible_s,
            sticky_home_idx: mapped_home,
            migrated,
            old_leader,
        });
    };

    // Seat already-active jobs on P_cur onto their existing home groups before routing arrivals.
    if is_current {
        let mut deferred = Vec::new();
        for job in arrivals.iter().filter(|j| j.arrival_s <= EPS_T && j.is_active) {
            let home_idx = job
                .home_group
                .as_deref()
                .and_then(|hn| candidate.groups.iter().position(|g| g.name == hn))
                .filter(|&gi| admitting.contains(&gi));
            if let Some(gi) = home_idx {
                let occ = running.iter().filter(|r| r.group_idx == gi).count();
                if occ < candidate.groups[gi].max_slots {
                    routed_counts[gi] = routed_counts[gi].saturating_add(1);
                    if let Some(sk) = &job.sticky_key {
                        sticky_home.insert(sk.clone(), gi);
                    }
                    let prefill_rem = job.prefill_remaining.max(0.0);
                    let startup_s = if prefill_rem > EPS_TOK {
                        group_models[gi].t_p0_s.max(0.0)
                    } else {
                        0.0
                    };
                    running.push(RunningJob {
                        group_idx: gi,
                        arrival_s: job.arrival_s,
                        kv_transfer_s: 0.0,
                        startup_s,
                        prefill_rem,
                        decode_rem: job.decode_remaining.max(0.0),
                        ctx_tokens: job.ctx_tokens.max(0.0),
                        decode_acc_s: 0.0,
                        prefill_acc_s: 0.0,
                        queue_acc_s: 0.0,
                        transition_acc_s: 0.0,
                        kv_miss_acc_s: 0.0,
                    });
                    continue;
                }
            }
            deferred.push(job.clone());
        }
        for job in deferred {
            queue_push(job, &mut queued, &sticky_home);
        }
    }

    let mut hit_event_cap = false;
    let mut ev = 0usize;
    while ev < MAX_SIM_EVENTS {
        ev += 1;
        while next_arr_idx < arrivals.len() && arrivals[next_arr_idx].arrival_s <= t + EPS_T {
            let job = arrivals[next_arr_idx].clone();
            next_arr_idx += 1;
            if is_current && job.arrival_s <= EPS_T && job.is_active {
                continue;
            }
            queue_push(job, &mut queued, &sticky_home);
        }

        // Retire completed and per-job MAX_FLOW_S-capped jobs before admitting queued jobs at `t`.
        loop {
            let before_run = running.len();
            let mut idx = 0usize;
            while idx < running.len() {
                let done = running[idx].kv_transfer_s <= EPS_T
                    && running[idx].startup_s <= EPS_T
                    && running[idx].prefill_rem <= EPS_TOK
                    && running[idx].decode_rem <= EPS_TOK;
                let timed_out = t - running[idx].arrival_s >= MAX_FLOW_S - EPS_T;
                if done || timed_out {
                    let rj = running.swap_remove(idx);
                    let flow = (t - rj.arrival_s).clamp(0.0, MAX_FLOW_S);
                    finished_flows.push(flow);
                    sum_decode += rj.decode_acc_s;
                    sum_prefill += rj.prefill_acc_s;
                    sum_queue += rj.queue_acc_s;
                    sum_transition += rj.transition_acc_s;
                    sum_kv_miss += rj.kv_miss_acc_s;
                    if !done {
                        capped_jobs += 1;
                    }
                } else {
                    idx += 1;
                }
            }

            let admitting_now: Vec<usize> = admitting
                .iter()
                .copied()
                .filter(|&i| t + EPS_T >= group_ready_s[i])
                .collect();
            let mut admitted_any = false;
            let mut qi = 0usize;
            while qi < queued.len() {
                if t - queued[qi].job.arrival_s >= MAX_FLOW_S - EPS_T {
                    let qj = queued.remove(qi);
                    let flow = MAX_FLOW_S;
                    finished_flows.push(flow);
                    sum_queue += (t - qj.eligible_s).max(0.0);
                    sum_transition += (qj.eligible_s - qj.job.arrival_s).max(0.0);
                    capped_jobs += 1;
                    continue;
                }
                if queued[qi].eligible_s > t + EPS_T {
                    qi += 1;
                    continue;
                }
                let Some(chosen_idx) = pick_group(
                    candidate,
                    &admitting_now,
                    &running,
                    &mut inflight_scratch,
                    &mut substantial_scratch,
                    &routed_counts,
                    &group_models,
                    &queued[qi],
                    routing,
                ) else {
                    qi += 1;
                    continue;
                };
                let qj = queued.remove(qi);
                admitted_any = true;
                routed_counts[chosen_idx] = routed_counts[chosen_idx].saturating_add(1);
                if let Some(sk) = &qj.job.sticky_key {
                    sticky_home.insert(sk.clone(), chosen_idx);
                }
                let dst = &candidate.groups[chosen_idx];
                let home_leader = qj.old_leader.as_deref();
                let spilled_or_moved = qj.migrated
                    || home_leader.is_some_and(|ld| !dst.members.iter().any(|m| m == ld));

                let mut kv_transfer_s = 0.0;
                let mut prefill_rem = qj.job.prefill_remaining.max(0.0);
                if spilled_or_moved && qj.job.ctx_tokens > 0.0 {
                    if let Some(src_leader) = home_leader {
                        let src_open = p_cur
                            .groups
                            .iter()
                            .find(|g| g.leader == src_leader)
                            .is_some_and(|g| g.transfer_open);
                        if src_open && dst.transfer_open && qj.job.kv_bytes > 0 {
                            let ekey = EdgeKey::new(src_leader, &dst.leader, EdgeTransport::Rdma);
                            let emodel = edges
                                .get(&ekey)
                                .cloned()
                                .unwrap_or_else(|| EdgeTransferModel::cold_prior(EdgeTransport::Rdma, t));
                            kv_transfer_s = emodel.predict_transfer_s(qj.job.kv_bytes)
                                + transition.kv_miss_overhead_s.max(0.0);
                        } else if qj.job.prefill_remaining <= EPS_TOK {
                            // Cold spill / closed transfer forces KV re-prefill once.
                            prefill_rem = qj.job.ctx_tokens.max(prefill_rem);
                        }
                    }
                }

                let ready_at = qj.eligible_s.max(group_ready_s[chosen_idx]);
                let transition_wait = (ready_at - qj.job.arrival_s).max(0.0);
                let queue_wait = (t - ready_at).max(0.0);
                let startup_s = if prefill_rem > EPS_TOK {
                    group_models[chosen_idx].t_p0_s.max(0.0)
                } else {
                    0.0
                };

                running.push(RunningJob {
                    group_idx: chosen_idx,
                    arrival_s: qj.job.arrival_s,
                    kv_transfer_s,
                    startup_s,
                    prefill_rem,
                    decode_rem: qj.job.decode_remaining.max(0.0),
                    ctx_tokens: qj.job.ctx_tokens.max(0.0),
                    decode_acc_s: 0.0,
                    prefill_acc_s: 0.0,
                    queue_acc_s: queue_wait,
                    transition_acc_s: transition_wait,
                    kv_miss_acc_s: 0.0,
                });
            }
            if !admitted_any && running.len() == before_run {
                break;
            }
        }

        if next_arr_idx >= arrivals.len() && queued.is_empty() && running.is_empty() {
            break;
        }
        if t >= sim_cap - EPS_T {
            break;
        }

        c_pre.fill(0);
        c_dec.fill(0);
        ctx_sum.fill(0.0);
        for rj in &running {
            if rj.kv_transfer_s > EPS_T || rj.startup_s > EPS_T {
                continue;
            }
            if rj.prefill_rem > EPS_TOK {
                c_pre[rj.group_idx] += 1;
                ctx_sum[rj.group_idx] += rj.ctx_tokens;
            } else if rj.decode_rem > EPS_TOK {
                c_dec[rj.group_idx] += 1;
            }
        }

        r_pre_each.fill(0.0);
        r_dec_each.fill(0.0);
        for gi in 0..n_groups {
            let mixed = c_pre[gi] >= 1 && c_dec[gi] >= 1;
            let leader = Some(candidate.groups[gi].leader.as_str());
            if c_pre[gi] >= 1 {
                let mean_ctx = ctx_sum[gi] / c_pre[gi] as f64;
                let agg = group_models[gi].predict_prefill_tps(mean_ctx, mixed, leader);
                r_pre_each[gi] = (agg / c_pre[gi] as f64).max(1.0e-6);
            }
            if c_dec[gi] >= 1 {
                let agg = group_models[gi].predict_decode_tps(c_dec[gi], mixed, leader);
                r_dec_each[gi] = (agg / c_dec[gi] as f64).max(1.0e-6);
            }
        }

        let mut dt = sim_cap - t;
        if next_arr_idx < arrivals.len() {
            dt = dt.min((arrivals[next_arr_idx].arrival_s - t).max(0.0));
        }
        for qj in &queued {
            let cap_dt = (qj.job.arrival_s + MAX_FLOW_S - t).max(0.0);
            dt = dt.min(cap_dt);
            if qj.eligible_s > t + EPS_T {
                dt = dt.min(qj.eligible_s - t);
            }
        }
        if !queued.is_empty() && t + EPS_T < preamble_s {
            dt = dt.min(preamble_s - t);
        }
        for rj in &running {
            let cap_dt = (rj.arrival_s + MAX_FLOW_S - t).max(0.0);
            dt = dt.min(cap_dt);
            let j_dt = if rj.kv_transfer_s > EPS_T {
                rj.kv_transfer_s
            } else if rj.startup_s > EPS_T {
                rj.startup_s
            } else if rj.prefill_rem > EPS_TOK {
                rj.prefill_rem / r_pre_each[rj.group_idx]
            } else {
                rj.decode_rem / r_dec_each[rj.group_idx]
            };
            if j_dt.is_finite() && j_dt > 0.0 {
                dt = dt.min(j_dt);
            }
        }
        if !dt.is_finite() || dt <= 0.0 {
            dt = 1.0e-3;
        }
        dt = dt.min(sim_cap - t);

        t += dt;
        for rj in &mut running {
            if rj.kv_transfer_s > EPS_T {
                let step = dt.min(rj.kv_transfer_s);
                rj.kv_transfer_s = (rj.kv_transfer_s - step).max(0.0);
                rj.kv_miss_acc_s += step;
            } else if rj.startup_s > EPS_T {
                let step = dt.min(rj.startup_s);
                rj.startup_s = (rj.startup_s - step).max(0.0);
                rj.prefill_acc_s += step;
            } else if rj.prefill_rem > EPS_TOK {
                rj.prefill_rem = (rj.prefill_rem - r_pre_each[rj.group_idx] * dt).max(0.0);
                rj.prefill_acc_s += dt;
            } else if rj.decode_rem > EPS_TOK {
                rj.decode_rem = (rj.decode_rem - r_dec_each[rj.group_idx] * dt).max(0.0);
                rj.decode_acc_s += dt;
            }
        }
    }

    if ev >= MAX_SIM_EVENTS
        && (next_arr_idx < arrivals.len() || !queued.is_empty() || !running.is_empty())
        && t < sim_cap - EPS_T
    {
        hit_event_cap = true;
    }

    // Cap any unfinished jobs at MAX_FLOW_S per arrival (never censor completed jobs at H).
    for rj in running {
        let flow = (t - rj.arrival_s).clamp(0.0, MAX_FLOW_S);
        finished_flows.push(flow);
        sum_decode += rj.decode_acc_s;
        sum_prefill += rj.prefill_acc_s;
        sum_queue += rj.queue_acc_s;
        sum_transition += rj.transition_acc_s;
        sum_kv_miss += rj.kv_miss_acc_s;
        capped_jobs += 1;
    }
    for qj in queued {
        let flow = (t - qj.job.arrival_s).clamp(0.0, MAX_FLOW_S);
        finished_flows.push(flow);
        sum_queue += (t - qj.eligible_s).max(0.0);
        sum_transition += (qj.eligible_s - qj.job.arrival_s).max(0.0);
        capped_jobs += 1;
    }
    for job in &arrivals[next_arr_idx..] {
        let flow = (sim_cap - job.arrival_s).clamp(0.0, MAX_FLOW_S);
        finished_flows.push(flow);
        sum_queue += flow;
        capped_jobs += 1;
    }

    let denom = finished_flows.len().max(1) as f64;
    let mean_flow = finished_flows.iter().sum::<f64>() / denom;
    let total_s = mean_flow + mem_barrier;

    ScoreBreakdown {
        decode_s: sum_decode / denom,
        prefill_s: sum_prefill / denom,
        queue_s: sum_queue / denom,
        transition_s: sum_transition / denom,
        kv_miss_s: sum_kv_miss / denom,
        mem_barrier_s: mem_barrier,
        total_s: if total_s.is_finite() { total_s } else { MAX_FLOW_S + mem_barrier },
        adv: 0.0,
        drained_jobs: n_jobs.saturating_sub(capped_jobs),
        capped_jobs,
        partial_timeout_simulated: false,
        hit_event_cap,
    }
}

#[allow(clippy::too_many_arguments)]
fn pick_group(
    candidate: &Partition,
    admitting: &[usize],
    running: &[RunningJob],
    inflight: &mut [u64],
    substantial: &mut [usize],
    routed: &[u64],
    models: &[UnitModel],
    qj: &QueuedJob,
    policy: RoutingPolicy,
) -> Option<usize> {
    inflight.fill(0);
    substantial.fill(0);
    for rj in running {
        inflight[rj.group_idx] += 1;
        if rj.prefill_rem > EPS_TOK || rj.decode_rem > EPS_TOK {
            substantial[rj.group_idx] += 1;
        }
    }
    let free: Vec<usize> = admitting
        .iter()
        .copied()
        .filter(|&i| (inflight[i] as usize) < candidate.groups[i].max_slots)
        .collect();
    if free.is_empty() {
        return None;
    }

    match policy {
        RoutingPolicy::ActualLegacyRouter => {
            let load_key = |idx: usize| {
                let width = candidate.groups[idx].width.max(1) as u32;
                (
                    inflight[idx],
                    substantial[idx],
                    Reverse(width),
                    routed[idx],
                )
            };

            if let Some(home_idx) = qj
                .sticky_home_idx
                .filter(|h| free.contains(h))
            {
                let home = &candidate.groups[home_idx];
                if free.len() > 1 && home.transfer_open {
                    let best_other = free
                        .iter()
                        .copied()
                        .filter(|&i| i != home_idx && candidate.groups[i].transfer_open)
                        .min_by_key(|&i| load_key(i));
                    if let Some(other_idx) = best_other {
                        let home_inf = inflight[home_idx];
                        let other_inf = inflight[other_idx];
                        let home_act = substantial[home_idx];
                        let other_act = substantial[other_idx];
                        let spill = (home_inf >= 2 && home_inf > other_inf)
                            || (home_inf >= 1 && other_inf == 0 && other_act == 0)
                            || (home_inf >= 1
                                && home_inf > other_inf
                                && home_act >= other_act + 2);
                        if spill {
                            return Some(other_idx);
                        }
                    }
                }
                return Some(home_idx);
            }
            free.into_iter().min_by_key(|&i| load_key(i))
        }
        RoutingPolicy::SolverAwareRouter => {
            // Phase 3 preview: choose the free group minimizing marginal job completion estimate.
            free.into_iter().min_by(|&a, &b| {
                let est = |i: usize| {
                    let c_next = (inflight[i] as u32).saturating_add(1);
                    let leader = Some(candidate.groups[i].leader.as_str());
                    let r_pre = models[i].predict_prefill_tps(qj.job.ctx_tokens, c_next > 1, leader);
                    let r_dec = models[i].predict_decode_tps(c_next, false, leader) / c_next as f64;
                    qj.job.prefill_remaining / r_pre.max(1.0e-6)
                        + qj.job.decode_remaining / r_dec.max(1.0e-6)
                };
                est(a)
                    .total_cmp(&est(b))
                    .then_with(|| routed[a].cmp(&routed[b]))
            })
        }
    }
}

/// Score all candidate partitions relative to `p_cur`, populating signed `adv`.
#[allow(clippy::too_many_arguments)]
pub fn score_candidates(
    p_cur: &Partition,
    candidates: &[Partition],
    jobs: &[SimJob],
    horizon_s: f64,
    models: &BoundedLruMap<UnitSignature, UnitModel>,
    edges: &BoundedLruMap<EdgeKey, EdgeTransferModel>,
    routing: RoutingPolicy,
    transition: &TransitionParams,
    partial_timeout_partition: Option<&Partition>,
) -> Vec<(Partition, ScoreBreakdown)> {
    let mut cur_score = simulate_partition(
        p_cur,
        p_cur,
        jobs,
        horizon_s,
        models,
        edges,
        routing,
        transition,
        None,
    );
    cur_score.adv = 0.0;
    let t_cur = cur_score.total_s;

    let mut results = Vec::with_capacity(candidates.len());
    for cand in candidates.iter().take(MAX_CANDIDATES_PER_TICK) {
        if cand.id == p_cur.id {
            results.push((cand.clone(), cur_score.clone()));
        } else {
            let mut sc = simulate_partition(
                p_cur,
                cand,
                jobs,
                horizon_s,
                models,
                edges,
                routing,
                transition,
                partial_timeout_partition,
            );
            sc.adv = signed_advantage(t_cur, sc.total_s);
            results.push((cand.clone(), sc));
        }
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solver::signature::{DEFAULT_TTL_S, NodeHwProfile, TopologyClass};

    fn sig_for(nodes: &[(&str, &str, u32, u32)], k_edge: u8) -> UnitSignature {
        let profs: Vec<NodeHwProfile> = nodes
            .iter()
            .map(|(n, c, cores, mem)| NodeHwProfile::from_raw(n, Some(c), Some(*cores), Some(*mem)).unwrap())
            .collect();
        let n = profs.len();
        let mut mat = vec![vec![0u8; n]; n];
        for (i, row) in mat.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                if i != j {
                    *cell = k_edge;
                }
            }
        }
        let topo = if n == 1 { TopologyClass::SingleNode } else { TopologyClass::FullMesh };
        UnitSignature::canonicalize("m", "b1", 0, profs, topo, &mat).unwrap()
    }

    fn mk_group(name: &str, members: Vec<&str>, sig: UnitSignature, max_slots: usize, room_mib: u64, floor_mib: u64) -> GroupSpec {
        let leader = members[0].to_string();
        let width = members.len() as u8;
        GroupSpec {
            name: name.to_string(),
            members: members.into_iter().map(str::to_string).collect(),
            leader,
            signature: sig,
            width,
            max_slots,
            room_mib,
            floor_mib,
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        }
    }

    fn four_tp1(room_mib: u64, floor_mib: u64) -> (Partition, UnitSignature) {
        let s = sig_for(&[("s1", "M5 Ultra", 80, 512)], 0);
        let p = Partition::from_groups(vec![
            mk_group("T1", vec!["s1"], s.clone(), 8, room_mib, floor_mib),
            mk_group("T2", vec!["s2"], s.clone(), 8, room_mib, floor_mib),
            mk_group("T3", vec!["s3"], s.clone(), 8, room_mib, floor_mib),
            mk_group("T4n", vec!["s4"], s.clone(), 8, room_mib, floor_mib),
        ]);
        (p, s)
    }

    fn two_tp2(room_mib: u64, floor_mib: u64) -> (Partition, UnitSignature) {
        let s = sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2);
        let p = Partition::from_groups(vec![
            mk_group("P12", vec!["s1", "s2"], s.clone(), 8, room_mib, floor_mib),
            mk_group("P34", vec!["s3", "s4"], s.clone(), 8, room_mib, floor_mib),
        ]);
        (p, s)
    }

    fn one_tp4(room_mib: u64, floor_mib: u64) -> (Partition, UnitSignature) {
        let s = sig_for(
            &[
                ("s1", "M5 Ultra", 80, 512),
                ("s2", "M5 Ultra", 80, 512),
                ("s3", "M5 Ultra", 80, 512),
                ("s4", "M5 Ultra", 80, 512),
            ],
            2,
        );
        let p = Partition::from_groups(vec![mk_group("T4", vec!["s1", "s2", "s3", "s4"], s.clone(), 8, room_mib, floor_mib)]);
        (p, s)
    }

    #[test]
    fn four_decodes_4000_tok_uncensored_ranks_4xtp1_over_2xtp2() {
        let (p_tp1, s1) = four_tp1(200_000, 100_000);
        let (p_tp2, s2) = two_tp2(200_000, 100_000);
        let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
        // 4xTP1: 1 stream per node at 121.2 tok/s => ~33.0 s
        models.insert(s1, UnitModel::from_params(121.2, 0.1, 0.01, 1500.0, 0.25, 0.3, 0.7, 0.05), 0.0);
        // 2xTP2: 2 streams per pair at aggregate 150.9 tok/s => ~53.0 s per stream
        models.insert(s2, UnitModel::from_params(150.9, 1.0, 0.0, 2600.0, 0.25, 0.3, 0.7, 0.05), 0.0);

        let jobs: Vec<SimJob> = (0..4)
            .map(|i| SimJob {
                id: i,
                sticky_key: None,
                home_group: None,
                arrival_s: 0.0,
                prefill_remaining: 0.0,
                decode_remaining: 4_000.0,
                ctx_tokens: 4_096.0,
                kv_bytes: 0,
                is_active: false,
            })
            .collect();
        let edges = BoundedLruMap::new(8, DEFAULT_TTL_S);
        let tr = TransitionParams::default();

        let sc_tp1 = simulate_partition(&p_tp2, &p_tp1, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &tr, None);
        let sc_tp2 = simulate_partition(&p_tp2, &p_tp2, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &tr, None);
        assert!((sc_tp1.total_s - 33.0).abs() < 0.2, "tp1={}", sc_tp1.total_s);
        assert!((sc_tp2.total_s - 53.0).abs() < 0.2, "tp2={}", sc_tp2.total_s);
        assert_eq!(sc_tp1.capped_jobs, 0);
        assert_eq!(sc_tp2.capped_jobs, 0);
        assert!(signed_advantage(sc_tp2.total_s, sc_tp1.total_s) > 0.3);
    }

    #[test]
    fn deep_queue_16_to_32_drains_slot_by_slot_without_censoring() {
        let (p_tp1, s1) = four_tp1(200_000, 100_000);
        let p_tight = Partition::from_groups(
            p_tp1.groups.into_iter().map(|mut g| { g.max_slots = 2; g }).collect(),
        );
        let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
        models.insert(s1, UnitModel::from_params(100.0, 0.1, 0.01, 2000.0, 0.2, 0.4, 0.7, 0.05), 0.0);
        let edges = BoundedLruMap::new(8, DEFAULT_TTL_S);

        let jobs: Vec<SimJob> = (0..24)
            .map(|i| SimJob {
                id: i,
                sticky_key: None,
                home_group: None,
                arrival_s: (i as f64) * 0.5,
                prefill_remaining: 512.0,
                decode_remaining: 500.0,
                ctx_tokens: 2048.0,
                kv_bytes: 0,
                is_active: false,
            })
            .collect();
        let sc = simulate_partition(&p_tight, &p_tight, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert_eq!(sc.drained_jobs, 24);
        assert_eq!(sc.capped_jobs, 0);
        assert!(sc.queue_s > 0.0);
        assert!(sc.total_s.is_finite());
    }

    #[test]
    fn equal_flow_with_p_cur_at_half_floor_keeps_b_mem_zero() {
        assert_eq!(memory_barrier_s(true, 50_000, 100_000), 0.0);
        assert_eq!(memory_barrier_s(false, 50_000, 0), 0.0);
        assert!(memory_barrier_s(false, 0, 100_000) <= B_MEM_MAX);
        assert!(memory_barrier_s(false, 50_000, 100_000) > 0.0);

        let (p_cur, s1) = four_tp1(50_000, 100_000);
        let (p_alt, _) = four_tp1(200_000, 100_000);
        let p_alt = Partition::from_groups(
            p_alt.groups.into_iter().enumerate().map(|(i, mut g)| { g.name = format!("A{i}"); g }).collect(),
        );
        let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
        models.insert(s1, UnitModel::from_params(80.0, 0.1, 0.01, 1500.0, 0.25, 0.3, 0.7, 0.05), 0.0);
        let jobs = vec![SimJob { id: 1, sticky_key: None, home_group: None, arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 800.0, ctx_tokens: 4096.0, kv_bytes: 0, is_active: false }];
        let scores = score_candidates(&p_cur, &[p_cur.clone(), p_alt], &jobs, 30.0, &models, &BoundedLruMap::new(4, DEFAULT_TTL_S), RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert_eq!(scores[0].1.mem_barrier_s, 0.0);
        assert!(scores[1].1.adv < 0.08, "adv={} must stay below margin_down", scores[1].1.adv);
    }

    #[test]
    fn idle_zero_stream_consolidates_to_widest_healthy_group() {
        let (p_tp1, s1) = four_tp1(200_000, 100_000);
        let (p_tp2, s2) = two_tp2(200_000, 100_000);
        let (p_tp4, s4) = one_tp4(200_000, 100_000);
        let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
        models.insert(s1, UnitModel::from_params(40.0, 0.1, 0.01, 1200.0, 0.25, 0.3, 0.7, 0.05), 0.0);
        models.insert(s2, UnitModel::from_params(70.0, 0.15, 0.02, 2200.0, 0.25, 0.3, 0.7, 0.05), 0.0);
        models.insert(s4, UnitModel::from_params(110.0, 0.2, 0.03, 3800.0, 0.25, 0.3, 0.7, 0.05), 0.0);

        let scored = score_candidates(
            &p_tp1,
            &[p_tp1.clone(), p_tp2, p_tp4],
            &[],
            30.0,
            &models,
            &BoundedLruMap::new(4, DEFAULT_TTL_S),
            RoutingPolicy::ActualLegacyRouter,
            &TransitionParams::default(),
            None,
        );
        let best = scored.iter().min_by(|a, b| a.1.total_s.total_cmp(&b.1.total_s)).unwrap();
        assert_eq!(best.0.id, "T4");
        assert!(best.1.adv > 0.0);
    }

    #[test]
    fn partial_timeout_branch_blends_p12_held_and_p34_released() {
        let (p_cur, s2) = two_tp2(200_000, 100_000);
        let (p_target, s1) = four_tp1(200_000, 100_000);
        // Partial outcome: P12 stays formed while P34 releases to T3 + T4n
        let partial = Partition::from_groups(vec![
            p_cur.groups[0].clone(),
            p_target.groups[2].clone(),
            p_target.groups[3].clone(),
        ]);
        let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
        models.insert(s1, UnitModel::from_params(100.0, 0.1, 0.01, 1500.0, 0.2, 0.3, 0.7, 0.05), 0.0);
        models.insert(s2, UnitModel::from_params(130.0, 0.8, 0.05, 2200.0, 0.2, 0.3, 0.7, 0.05), 0.0);
        let jobs: Vec<SimJob> = (0..4)
            .map(|i| SimJob { id: i, sticky_key: None, home_group: None, arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 2000.0, ctx_tokens: 4096.0, kv_bytes: 0, is_active: false })
            .collect();
        let edges = BoundedLruMap::new(4, DEFAULT_TTL_S);
        let no_to = simulate_partition(&p_cur, &p_target, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams { p_timeout: 0.0, ..Default::default() }, Some(&partial));
        let with_to = simulate_partition(&p_cur, &p_target, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams { p_timeout: 0.5, ..Default::default() }, Some(&partial));
        assert!(with_to.partial_timeout_simulated);
        assert!(!no_to.partial_timeout_simulated);
        assert!(with_to.total_s > no_to.total_s);
    }

    #[test]
    fn synthetic_sweep_matrix_1_to_32_stays_finite_and_bounded() {
        let edges = BoundedLruMap::new(4, DEFAULT_TTL_S);
        for k_e in [1u8, 2, 4] {
            // Heterogeneous M5U + M4Max + M2
            let s_m5 = sig_for(&[("s1", "M5 Ultra", 80, 512)], k_e);
            let s_m4 = sig_for(&[("s2", "M4 Max", 40, 128)], k_e);
            let s_m2 = sig_for(&[("s3", "M2", 10, 32)], k_e);
            let part = Partition::from_groups(vec![
                mk_group("T1", vec!["s1"], s_m5.clone(), 8, 200_000, 100_000),
                mk_group("T2", vec!["s2"], s_m4.clone(), 8, 80_000, 40_000),
                mk_group("T3", vec!["s3"], s_m2.clone(), 8, 20_000, 10_000),
            ]);
            let mut models = BoundedLruMap::new(16, DEFAULT_TTL_S);
            models.insert(s_m5, UnitModel::from_signature(&sig_for(&[("s1", "M5 Ultra", 80, 512)], k_e)), 0.0);
            models.insert(s_m4, UnitModel::from_signature(&sig_for(&[("s2", "M4 Max", 40, 128)], k_e)), 0.0);
            models.insert(s_m2, UnitModel::from_signature(&sig_for(&[("s3", "M2", 10, 32)], k_e)), 0.0);

            for c in [1usize, 2, 3, 4, 6, 8, 12, 16, 24, 32] {
                for mode in ["decode", "prefill", "mixed"] {
                    let jobs: Vec<SimJob> = (0..c)
                        .map(|i| SimJob {
                            id: i as u64,
                            sticky_key: None,
                            home_group: None,
                            arrival_s: (i as f64 * 0.4).min(29.0),
                            prefill_remaining: if mode == "decode" { 0.0 } else { 4096.0 },
                            decode_remaining: if mode == "prefill" { 0.0 } else { 256.0 },
                            ctx_tokens: 4096.0 + (i as f64) * 2048.0,
                            kv_bytes: 0,
                            is_active: false,
                        })
                        .collect();
                    let sc = simulate_partition(&part, &part, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
                    assert!(sc.total_s.is_finite() && sc.total_s > 0.0 && sc.total_s <= MAX_FLOW_S + B_MEM_MAX);
                    assert!(sc.adv.is_finite() && sc.adv <= 1.0);
                }
            }
        }
    }

    #[test]
    fn slot_refill_per_arrival_flow_cap_and_inclusive_horizon() {
        let s = sig_for(&[("s1", "M5 Ultra", 80, 512)], 0);
        let p = Partition::from_groups(vec![mk_group("T1", vec!["s1"], s.clone(), 1, 200_000, 100_000)]);
        let mut models = BoundedLruMap::new(8, DEFAULT_TTL_S);
        models.insert(s, UnitModel::from_params(100.0, 0.1, 0.01, 2000.0, 0.2, 0.4, 0.7, 0.05), 0.0);
        let edges = BoundedLruMap::new(4, DEFAULT_TTL_S);

        let jobs = vec![
            SimJob { id: 0, sticky_key: None, home_group: None, arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 100.0, ctx_tokens: 4096.0, kv_bytes: 0, is_active: false },
            SimJob { id: 1, sticky_key: None, home_group: None, arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 100.0, ctx_tokens: 4096.0, kv_bytes: 0, is_active: false },
        ];
        let sc = simulate_partition(&p, &p, &jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert!((sc.total_s - 1.5).abs() < 1e-3, "sc={sc:?}");
        assert!(!sc.hit_event_cap);

        let late = vec![SimJob { id: 2, sticky_key: None, home_group: None, arrival_s: 30.0, prefill_remaining: 0.0, decode_remaining: 59_000.0, ctx_tokens: 4096.0, kv_bytes: 0, is_active: false }];
        let sc_late = simulate_partition(&p, &p, &late, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert!((sc_late.total_s - 590.0).abs() < 0.5, "sc_late={sc_late:?}");
        assert_eq!(sc_late.capped_jobs, 0);
        assert_eq!(sc_late.drained_jobs, 1);
    }

    #[test]
    fn active_jobs_stay_on_home_without_kv_miss_and_dst_transfer_open_gates_spill() {
        let (p_tp1, s1) = four_tp1(200_000, 100_000);
        let mut g2 = p_tp1.groups[..2].to_vec();
        let p_two = Partition::from_groups(g2.clone());
        let mut models = BoundedLruMap::new(8, DEFAULT_TTL_S);
        models.insert(s1, UnitModel::from_params(100.0, 0.1, 0.01, 2000.0, 0.2, 0.4, 0.7, 0.05), 0.0);
        let edges = BoundedLruMap::new(4, DEFAULT_TTL_S);
        let active_jobs: Vec<SimJob> = (0..2)
            .map(|i| SimJob { id: i, sticky_key: None, home_group: Some("T1".into()), arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 200.0, ctx_tokens: 4096.0, kv_bytes: 1_000_000_000, is_active: true })
            .collect();
        let out = simulate_partition(&p_two, &p_two, &active_jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert_eq!(out.kv_miss_s, 0.0);

        g2[1].transfer_open = false;
        let p_closed_dst = Partition::from_groups(g2);
        let out_closed = simulate_partition(&p_closed_dst, &p_closed_dst, &active_jobs, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        let spill_job = vec![
            SimJob { id: 0, sticky_key: None, home_group: Some("T1".into()), arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 4000.0, ctx_tokens: 4096.0, kv_bytes: 1_000_000_000, is_active: true },
            SimJob { id: 1, sticky_key: Some("k".into()), home_group: Some("T1".into()), arrival_s: 0.0, prefill_remaining: 0.0, decode_remaining: 4000.0, ctx_tokens: 4096.0, kv_bytes: 1_000_000_000, is_active: false },
        ];
        let out_spill_blocked = simulate_partition(&p_closed_dst, &p_closed_dst, &spill_job, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        let out_spill_open = simulate_partition(&p_two, &p_two, &spill_job, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert!(out_closed.total_s > 0.0);
        assert_eq!(out_spill_blocked.kv_miss_s, 0.0, "closed dst must block spill");
        assert_eq!(out_spill_blocked.prefill_s, 0.0, "closed dst must not trigger cold re-prefill");
        assert!(out_spill_open.kv_miss_s > 0.0, "open dst must spill with RDMA transfer");
        assert!(out_spill_blocked.total_s > out_spill_open.total_s, "closed dst must block spill");
    }

    #[test]
    fn unknown_multi_node_group_excluded_from_new_candidates() {
        let (p_cur, _) = four_tp1(200_000, 100_000);
        let s2 = sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2);
        let mut merged_unknown = mk_group("P12", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000);
        merged_unknown.signature = UnitSignature::adopted_unknown("m", "b1", 0, merged_unknown.signature.member_profiles.clone()).unwrap();
        let valid_p34 = mk_group("P34", vec!["s3", "s4"], s2.clone(), 8, 200_000, 100_000);
        let mut mismatched_width = mk_group("P12m", vec!["s1", "s2"], s2, 8, 200_000, 100_000);
        mismatched_width.width = 1;
        let cands = generate_candidates(&p_cur, &[merged_unknown, mismatched_width, valid_p34], true);
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0].id, p_cur.id);

        let mut zero_slot = mk_group("Z1", vec!["s1"], s_z(), 0, 200_000, 100_000);
        let p_zero = Partition::from_groups(vec![zero_slot.clone()]);
        assert_eq!(p_zero.leader_count(), 0);
        zero_slot.max_slots = 1;
        assert_eq!(Partition::from_groups(vec![zero_slot]).leader_count(), 1);

        let models = BoundedLruMap::new(4, DEFAULT_TTL_S);
        let edges = BoundedLruMap::new(4, DEFAULT_TTL_S);
        let late_only = vec![SimJob { id: 9, sticky_key: None, home_group: None, arrival_s: 45.0, prefill_remaining: 100.0, decode_remaining: 100.0, ctx_tokens: 1024.0, kv_bytes: 0, is_active: false }];
        let sc_late_idle = simulate_partition(&p_cur, &p_cur, &late_only, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        let sc_empty_idle = simulate_partition(&p_cur, &p_cur, &[], 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert_eq!(sc_late_idle, sc_empty_idle);

        let mut bad_edge = mk_group("P12e", vec!["s1", "s2"], sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2), 8, 200_000, 100_000);
        bad_edge.signature.canonical_edge_k[0] = 0;
        assert!(!is_valid_new_group(&bad_edge));

        let mut bad_leader = mk_group("P12l", vec!["s1", "s2"], sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2), 8, 200_000, 100_000);
        bad_leader.leader = "absent".into();
        assert!(!is_valid_new_group(&bad_leader));

        let s2 = sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2);
        let overlap = Partition::from_groups(vec![
            mk_group("P12o", vec!["s1", "s3"], s2.clone(), 8, 200_000, 100_000),
            mk_group("P34o", vec!["s3", "s4"], s2.clone(), 8, 200_000, 100_000),
            p_cur.groups[1].clone(),
        ]);
        assert!(!is_valid_new_partition(&p_cur, &overlap));

        let dup_name = Partition::from_groups(vec![
            mk_group("P12", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000),
            mk_group("P12", vec!["s3", "s4"], s2.clone(), 8, 200_000, 100_000),
        ]);
        assert!(!is_valid_new_partition(&p_cur, &dup_name));
        let gen_dup_name = generate_candidates(&p_cur, &dup_name.groups, false);
        assert_eq!(gen_dup_name.len(), 1);
        assert_eq!(gen_dup_name[0].id, p_cur.id);

        let dup_member = mk_group("P12d", vec!["s1", "s1"], s2.clone(), 8, 200_000, 100_000);
        assert!(!is_valid_new_group(&dup_member));

        let incomplete = Partition::from_groups(vec![
            mk_group("P12i", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000),
        ]);
        assert!(!is_valid_new_partition(&p_cur, &incomplete));

        let extra = Partition::from_groups(vec![
            mk_group("P12x", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000),
            mk_group("P34x", vec!["s3", "s4"], s2.clone(), 8, 200_000, 100_000),
            p_cur.groups[0].clone(),
        ]);
        assert!(!is_valid_new_partition(&p_cur, &extra));

        let below_floor = Partition::from_groups(vec![
            mk_group("P12f", vec!["s1", "s2"], s2.clone(), 8, 0, 100_000),
            mk_group("P34f", vec!["s3", "s4"], s2, 8, 200_000, 100_000),
        ]);
        assert!(!is_valid_new_partition(&p_cur, &below_floor));

        let (p_tp2_low, _) = two_tp2(99_999, 100_000);
        let retained_cands = generate_candidates(
            &p_tp2_low,
            &[p_tp2_low.groups[0].clone(), p_cur.groups[2].clone(), p_cur.groups[3].clone()],
            true,
        );
        assert_eq!(retained_cands.len(), 2);

        let mut changed_edge = p_tp2_low.groups[0].clone();
        changed_edge.signature.canonical_edge_k[0] = 4;
        assert!(!is_retained_group(&p_tp2_low, &changed_edge));
        let mut changed_leader = p_tp2_low.groups[0].clone();
        changed_leader.leader = "s2".into();
        assert!(!is_retained_group(&p_tp2_low, &changed_leader));
        let mut changed_build = p_tp2_low.groups[0].clone();
        changed_build.signature.engine_build = "b2".into();
        assert!(!is_retained_group(&p_tp2_low, &changed_build));

        let neg_active = vec![SimJob { id: 10, sticky_key: None, home_group: Some("T1".into()), arrival_s: -5.0, prefill_remaining: 0.0, decode_remaining: 100.0, ctx_tokens: 1024.0, kv_bytes: 0, is_active: true }];
        let sc_neg = simulate_partition(&p_cur, &p_cur, &neg_active, 30.0, &models, &edges, RoutingPolicy::ActualLegacyRouter, &TransitionParams::default(), None);
        assert_eq!(sc_neg.drained_jobs, 1);
        assert!(sc_neg.total_s > 0.0);
    }

    fn s_z() -> UnitSignature {
        sig_for(&[("s1", "M5 Ultra", 80, 512)], 0)
    }

    #[test]
    fn retained_group_runs_at_t0_while_spilled_jobs_wait_for_preamble() {
        let s1 = sig_for(&[("s1", "M5 Ultra", 80, 512)], 1);
        let s2 = sig_for(&[("s1", "M5 Ultra", 80, 512), ("s2", "M5 Ultra", 80, 512)], 2);
        let g_p12 = mk_group("P12", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000);
        let g_s1 = mk_group("S1", vec!["s1"], s1.clone(), 8, 200_000, 100_000);
        let g_s2 = mk_group("S2", vec!["s2"], s1.clone(), 8, 200_000, 100_000);
        let mut g_s3 = mk_group("S3", vec!["s3"], s1.clone(), 1, 200_000, 100_000);
        g_s3.max_slots = 1;
        let g_s4 = mk_group("S4", vec!["s4"], s1.clone(), 8, 200_000, 100_000);

        let p_cur = Partition::from_groups(vec![g_p12, g_s3.clone(), g_s4.clone()]);
        let p_split = Partition::from_groups(vec![g_s1, g_s2, g_s3, g_s4]);
        let mut models: BoundedLruMap<UnitSignature, UnitModel> =
            BoundedLruMap::new(16, DEFAULT_TTL_S);
        models.insert(s1.clone(), UnitModel::from_signature(&s1), 0.0);
        models.insert(s2.clone(), UnitModel::from_signature(&s2), 0.0);
        let edges: BoundedLruMap<EdgeKey, EdgeTransferModel> = BoundedLruMap::new(16, DEFAULT_TTL_S);
        let tr = TransitionParams {
            drain_s: 12.0,
            down_drain_s: 60.0,
            preimport_s: 0.0,
            quiesce_s: 0.25,
            t1_t3_s: 0.25,
            kv_miss_overhead_s: 0.0,
            p_timeout: 0.0,
        };
        assert!((tr.preamble_s() - 12.5).abs() < 1e-6);

        // Single job on retained S3 runs immediately with zero transition wait.
        let one_retained = vec![SimJob {
            id: 1,
            sticky_key: Some("k1".into()),
            home_group: Some("S3".into()),
            arrival_s: 0.0,
            prefill_remaining: 0.0,
            decode_remaining: 200.0,
            ctx_tokens: 1024.0,
            kv_bytes: 0,
            is_active: true,
        }];
        let sc_one = simulate_partition(
            &p_cur,
            &p_split,
            &one_retained,
            30.0,
            &models,
            &edges,
            RoutingPolicy::ActualLegacyRouter,
            &tr,
            None,
        );
        assert!(
            sc_one.transition_s < 1e-6,
            "retained-home job on retained S3 must pay zero transition preamble, got {}",
            sc_one.transition_s
        );

        // Three jobs homed on S3 (max_slots=1): overflow onto S1/S2 must wait 12.5s
        // instead of executing on splitting S1/S2 at t=0.
        let overflow_jobs = vec![
            SimJob {
                id: 1,
                sticky_key: Some("k1".into()),
                home_group: Some("S3".into()),
                arrival_s: 0.0,
                prefill_remaining: 0.0,
                decode_remaining: 5000.0,
                ctx_tokens: 1024.0,
                kv_bytes: 0,
                is_active: true,
            },
            SimJob {
                id: 2,
                sticky_key: Some("k2".into()),
                home_group: Some("S3".into()),
                arrival_s: 0.0,
                prefill_remaining: 0.0,
                decode_remaining: 5000.0,
                ctx_tokens: 1024.0,
                kv_bytes: 0,
                is_active: true,
            },
            SimJob {
                id: 3,
                sticky_key: Some("k3".into()),
                home_group: Some("S3".into()),
                arrival_s: 0.0,
                prefill_remaining: 0.0,
                decode_remaining: 5000.0,
                ctx_tokens: 1024.0,
                kv_bytes: 0,
                is_active: true,
            },
        ];
        // With only S3 retained (drop S4 so overflow must target non-retained S1/S2):
        let g_p34_only = mk_group("P34", vec!["s1", "s2"], s2.clone(), 8, 200_000, 100_000);
        let g_s3_only = mk_group("S3", vec!["s3"], s1.clone(), 1, 200_000, 100_000);
        let p_cur3 = Partition::from_groups(vec![g_p34_only, g_s3_only.clone()]);
        let p_split3 = Partition::from_groups(vec![
            mk_group("S1", vec!["s1"], s1.clone(), 8, 200_000, 100_000),
            mk_group("S2", vec!["s2"], s1.clone(), 8, 200_000, 100_000),
            g_s3_only,
        ]);
        let sc_cur3 = simulate_partition(
            &p_cur3,
            &p_cur3,
            &overflow_jobs,
            30.0,
            &models,
            &edges,
            RoutingPolicy::ActualLegacyRouter,
            &tr,
            None,
        );
        let sc_spill = simulate_partition(
            &p_cur3,
            &p_split3,
            &overflow_jobs,
            30.0,
            &models,
            &edges,
            RoutingPolicy::ActualLegacyRouter,
            &tr,
            None,
        );
        assert!(
            sc_spill.transition_s >= 12.5 * (2.0 / 3.0) - 0.1,
            "2 of 3 jobs spilling onto non-retained S1/S2 must pay 12.5s preamble, got {}",
            sc_spill.transition_s
        );
        // If spilled jobs illegally executed on S1/S2 at t=0, sc_spill.total_s would be ~12.5*2/3s
        // shorter than a zero-preamble split; verify the full 12.5s delay appears in total_s too.
        let sc_zero = simulate_partition(
            &p_cur3,
            &p_split3,
            &overflow_jobs,
            30.0,
            &models,
            &edges,
            RoutingPolicy::ActualLegacyRouter,
            &TransitionParams::default(),
            None,
        );
        assert!(
            sc_spill.total_s >= sc_zero.total_s + 12.5 * (2.0 / 3.0) - 0.5,
            "spilled jobs must actually wait 12.5s in total_s (cur={}, spill={}, zero={})",
            sc_cur3.total_s,
            sc_spill.total_s,
            sc_zero.total_s
        );
    }
}
