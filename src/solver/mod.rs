//! Pure, bounded, fail-closed live-calibrated throughput solver (Phase 0 core).
//!
//! Zero I/O, zero async calls, zero external dependencies beyond existing crate dependencies.

pub mod audit;
pub mod model;
pub mod policy;
pub mod prior;
pub mod signature;
pub mod sim;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::solver::audit::{
    AuditLedger, CalibrationBucketKey, ObsPhase, PredictionMissEvent, SwitchAuditRecord,
};
use crate::solver::model::{
    derive_interval_obs, validate_completion_obs, validate_single_poll, CompletionObs, IntervalObs,
    LinearWindowBuffer, ObsRejectReason, PollSample, UnitModel, WindowKey, WindowPhase,
    DEFAULT_MIN_COVERAGE, DEFAULT_WINDOW_S, MAX_INTERVAL_DT_S,
};
use crate::solver::policy::{
    classify_direction, LeakyBucket, ReleaseBackoffState, SolverAction, SwitchDirection,
    WaiterSnapshot, DEMAND_SWITCH_WINDOW_S, MAX_DEMAND_SWITCHES_PER_HOUR,
};
use crate::solver::signature::{
    BoundedLruMap, EdgeKey, EdgeTransferModel, UnitSignature, DEFAULT_TTL_S,
    MAX_CANDIDATES_PER_TICK, MAX_EDGE_MODELS, MAX_UNIT_SIGNATURES,
};
use crate::solver::sim::{
    is_retained_group, is_valid_new_partition, is_valid_partial_outcome, score_candidates,
    Partition, RoutingPolicy,
    ScoreBreakdown, SimJob, TransitionParams, MAX_SIM_JOBS,
};
use crate::util::lock_unpoisoned;

pub const MAX_SNAPSHOT_SKEW_S: f64 = 1.0;
pub const MAX_VALID_TS_S: f64 = 4_102_444_800.0;
pub const MAX_TICK_GAP_S: f64 = 5.0;
pub const MAX_SINGLE_TICK_CREDIT_S: f64 = 2.0;
pub const POSTERIOR_SCHEMA_VERSION: u32 = 1;
pub const MAX_RESTORED_JSON_BYTES: usize = 65_536;
const MAX_RESTORE_FUTURE_SKEW_S: f64 = 60.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedAudit {
    buckets: Vec<(CalibrationBucketKey, crate::solver::audit::CalibrationSketch)>,
    miss_limits: BoundedLruMap<String, f64>,
    last_global_miss_s: Option<f64>,
    misses_suppressed: u64,
    recent_misses: VecDeque<PredictionMissEvent>,
    recent_audits: VecDeque<SwitchAuditRecord>,
    switches_right: u64,
    switches_wrong: u64,
    switches_cancelled: u64,
    switches_inconclusive: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedSolverState {
    schema_version: u32,
    saved_at_s: f64,
    models: Vec<(UnitSignature, UnitModel)>,
    edges: Vec<(EdgeKey, EdgeTransferModel)>,
    audit: PersistedAudit,
    drift_events: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SolverPolicy {
    #[default]
    Legacy,
    Shadow,
    Solver,
}

impl SolverPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Shadow => "shadow",
            Self::Solver => "solver",
        }
    }
}

fn default_horizon_s() -> f64 {
    30.0
}
fn default_margin_down() -> f64 {
    0.08
}
fn default_margin_up() -> f64 {
    0.15
}
fn default_confirm_down_s() -> f64 {
    6.0
}
fn default_confirm_up_s() -> f64 {
    15.0
}
fn default_min_dwell_s() -> f64 {
    30.0
}

/// Strict validated config for `cluster.switcher.solver`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SolverConfig {
    #[serde(default)]
    pub policy: SolverPolicy,
    #[serde(default = "default_horizon_s")]
    pub horizon_s: f64,
    #[serde(default = "default_margin_down")]
    pub margin_down: f64,
    #[serde(default = "default_margin_up")]
    pub margin_up: f64,
    #[serde(default = "default_confirm_down_s")]
    pub confirm_down_s: f64,
    #[serde(default = "default_confirm_up_s")]
    pub confirm_up_s: f64,
    #[serde(default = "default_min_dwell_s")]
    pub min_dwell_s: f64,
    #[serde(default)]
    pub allow_asymmetric: bool,
    #[serde(default)]
    pub probe_enabled: bool,
}

impl Default for SolverConfig {
    fn default() -> Self {
        Self {
            policy: SolverPolicy::Legacy,
            horizon_s: default_horizon_s(),
            margin_down: default_margin_down(),
            margin_up: default_margin_up(),
            confirm_down_s: default_confirm_down_s(),
            confirm_up_s: default_confirm_up_s(),
            min_dwell_s: default_min_dwell_s(),
            allow_asymmetric: false,
            probe_enabled: false,
        }
    }
}

impl SolverConfig {
    pub fn validate(&self) -> Result<(), String> {
        let check_range = |name: &str, v: f64, lo: f64, hi: f64| -> Result<(), String> {
            if !v.is_finite() || v < lo || v > hi {
                return Err(format!("solver.{name} must be finite in [{lo}, {hi}], got {v}"));
            }
            Ok(())
        };
        check_range("horizon_s", self.horizon_s, 10.0, 120.0)?;
        check_range("margin_down", self.margin_down, 0.01, 0.5)?;
        check_range("margin_up", self.margin_up, 0.01, 0.8)?;
        if self.margin_up < self.margin_down {
            return Err(format!(
                "solver.margin_up ({}) must be >= solver.margin_down ({})",
                self.margin_up, self.margin_down
            ));
        }
        check_range("confirm_down_s", self.confirm_down_s, 1.0, 60.0)?;
        check_range("confirm_up_s", self.confirm_up_s, 2.0, 120.0)?;
        check_range("min_dwell_s", self.min_dwell_s, 5.0, 300.0)?;
        Ok(())
    }
}

/// Public unauthenticated summary attached to `cluster.cluster_stats()` (`/router.json`).
/// Must expose ONLY `{policy, mode, healthy}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SolverPublicSummary {
    pub policy: SolverPolicy,
    pub mode: String,
    pub healthy: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateScoreSummary {
    pub partition_id: String,
    pub leader_count: usize,
    pub score: ScoreBreakdown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BucketCoverageSummary {
    pub key: String,
    pub count: u64,
    pub mape: f64,
    pub z_cov_1sig: f64,
    pub z_cov_2sig: f64,
}

/// Full diagnostics snapshot exposed ONLY on authenticated `/stats.json` (`feed_allowed()`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SolverStatsSnapshot {
    pub policy: SolverPolicy,
    pub mode: String,
    pub healthy: bool,
    pub fallback_reason: Option<String>,
    pub tombstone_pending: bool,
    pub pending_tombstone_gen: Option<u64>,
    pub last_tick_s: Option<f64>,
    pub obs_ingested: u64,
    pub obs_dropped: u64,
    pub sim_overflow_drops: u64,
    pub model_count: usize,
    pub edge_count: usize,
    pub drift_events: u64,
    pub solver_rev: u64,
    pub reject_counts: BTreeMap<ObsRejectReason, u64>,
    pub buckets: Vec<BucketCoverageSummary>,
    pub last_candidates: Vec<CandidateScoreSummary>,
    pub recent_misses: Vec<PredictionMissEvent>,
    pub recent_audits: Vec<SwitchAuditRecord>,
    pub last_action: Option<SolverAction>,
}

impl SolverStatsSnapshot {
    /// Emit strictly `{policy, mode, healthy}` for unauthenticated `/router.json`.
    pub fn public_summary(&self) -> SolverPublicSummary {
        SolverPublicSummary {
            policy: self.policy,
            mode: self.mode.clone(),
            healthy: self.healthy,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SolverObs {
    Poll(PollSample),
    Completion(CompletionObs),
    EdgeTransfer {
        key: EdgeKey,
        bytes: u64,
        duration_s: f64,
        now_s: f64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkloadSnapshot {
    pub now_s: f64,
    pub snapshot_skew_s: f64,
    pub current_partition: Partition,
    pub candidates: Vec<Partition>,
    pub jobs: Vec<SimJob>,
    pub transition: TransitionParams,
    pub partial_timeout_partition: Option<Partition>,
    pub manual_mode_auto: bool,
    pub manual_epoch: u64,
    pub current_tenure: u64,
    pub calm_s: f64,
    pub down_drain_s: f64,
    pub hold_s: f64,
    pub waiters: WaiterSnapshot,
    pub has_active_lease_or_sidecar: bool,
    pub routing_policy: RoutingPolicy,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TickDecision {
    NoOp,
    KeepCurrent,
    Proposed(SolverAction),
    FallbackLegacy,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TickOutcome {
    pub decision: TickDecision,
    pub scores: Vec<(String, ScoreBreakdown)>,
    pub tombstone_required: bool,
}

#[derive(Debug, Clone)]
struct PendingProposalPrev {
    action_id: u64,
    pushed_ts: f64,
    prev_last_switch_s: Option<f64>,
    prev_calm_until_s: Option<f64>,
    prev_last_action: Option<SolverAction>,
}

#[derive(Debug, Clone)]
struct ScoredWorkload {
    model_gen: (u64, u64),
    edge_gen: (u64, u64),
    candidates: Vec<Partition>,
    jobs: Vec<SimJob>,
    horizon_s: f64,
    routing: RoutingPolicy,
    transition: TransitionParams,
    partial_timeout: Option<Partition>,
    summaries: Vec<CandidateScoreSummary>,
}

#[derive(Debug, Clone)]
pub struct SolverState {
    pub config: SolverConfig,
    pub fallback_latched: bool,
    pub fallback_reason: Option<String>,
    pub tombstone_gen: u64,
    pub acked_tombstone_gen: u64,
    pub dirty_gen: u64,
    pub acked_dirty_gen: u64,
    pub solver_rev: u64,
    pub next_action_id: u64,
    pub engine_clock_s: Option<f64>,
    pub last_tick_s: Option<f64>,
    pub last_switch_s: Option<f64>,
    pub calm_until_s: Option<f64>,
    pub demand_switch_times: VecDeque<f64>,
    pub allowed_signatures: BTreeSet<UnitSignature>,
    models: BoundedLruMap<UnitSignature, UnitModel>,
    edges: BoundedLruMap<EdgeKey, EdgeTransferModel>,
    pub last_polls: BoundedLruMap<String, PollSample>,
    pub windows: BoundedLruMap<String, (WindowKey, LinearWindowBuffer)>,
    pub bucket: LeakyBucket,
    pub backoff: ReleaseBackoffState,
    pub audit: AuditLedger,
    pub obs_ingested: u64,
    pub obs_dropped: u64,
    pub sim_overflow_drops: u64,
    pub drift_events: u64,
    pub reject_counts: BTreeMap<ObsRejectReason, u64>,
    scored_workload: Option<ScoredWorkload>,
    #[cfg(test)]
    score_runs: usize,
    pub last_action: Option<SolverAction>,
    pending_proposal_prev: Option<PendingProposalPrev>,
}

impl SolverState {
    pub fn new(config: SolverConfig) -> Result<Self, String> {
        config.validate()?;
        let bucket = LeakyBucket::new(
            config.margin_down,
            config.confirm_down_s,
            config.margin_up,
            config.confirm_up_s,
        );
        Ok(Self {
            config,
            fallback_latched: false,
            fallback_reason: None,
            tombstone_gen: 0,
            acked_tombstone_gen: 0,
            dirty_gen: 0,
            acked_dirty_gen: 0,
            solver_rev: 0,
            next_action_id: 1,
            engine_clock_s: None,
            last_tick_s: None,
            last_switch_s: None,
            calm_until_s: None,
            demand_switch_times: VecDeque::new(),
            allowed_signatures: BTreeSet::new(),
            models: BoundedLruMap::new(MAX_UNIT_SIGNATURES, DEFAULT_TTL_S),
            edges: BoundedLruMap::new(MAX_EDGE_MODELS, DEFAULT_TTL_S),
            last_polls: BoundedLruMap::new(MAX_UNIT_SIGNATURES, 60.0),
            windows: BoundedLruMap::new(MAX_UNIT_SIGNATURES, 60.0),
            bucket,
            backoff: ReleaseBackoffState::default(),
            audit: AuditLedger::new(),
            obs_ingested: 0,
            obs_dropped: 0,
            sim_overflow_drops: 0,
            drift_events: 0,
            reject_counts: BTreeMap::new(),
            scored_workload: None,
            #[cfg(test)]
            score_runs: 0,
            last_action: None,
            pending_proposal_prev: None,
        })
    }

    pub fn validate_restored(&mut self, now_s: f64) -> Result<(), String> {
        self.config.validate()?;
        if !now_s.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&now_s) {
            return Err("invalid restore timestamp".to_string());
        }
        self.models.enforce_limits(MAX_UNIT_SIGNATURES, DEFAULT_TTL_S, now_s);
        if self
            .models
            .iter()
            .any(|(sig, m)| !m.validate_against_prior(sig))
        {
            return Err("restored model failed prior/bounds validation".to_string());
        }
        self.edges.enforce_limits(MAX_EDGE_MODELS, DEFAULT_TTL_S, now_s);
        if self.edges.iter().any(|(_, e)| {
            !e.ln_bytes_per_s.is_finite()
                || !e.overhead_ms.is_finite()
                || e.overhead_ms < 0.0
                || !e.last_used_s.is_finite()
        }) {
            return Err("restored edge model contains non-finite values".to_string());
        }
        self.last_polls.enforce_limits(MAX_UNIT_SIGNATURES, 60.0, now_s);
        if self
            .last_polls
            .iter()
            .any(|(_, p)| p.signature.validate().is_err() || validate_single_poll(p, DEFAULT_MIN_COVERAGE).is_err())
        {
            return Err("restored last_polls contains invalid sample".to_string());
        }
        self.windows.enforce_limits(MAX_UNIT_SIGNATURES, 60.0, now_s);
        if self
            .windows
            .iter()
            .any(|(_, (wk, buf))| wk.signature.validate().is_err() || !buf.is_valid())
        {
            return Err("restored window buffer failed validation".to_string());
        }
        self.audit.validate_and_prune(now_s);
        let approx_eq = |a: f64, b: f64| (a - b).abs() <= 1.0e-12;
        if !self.bucket.is_valid()
            || !approx_eq(self.bucket.margin_down, self.config.margin_down)
            || !approx_eq(self.bucket.confirm_down_s, self.config.confirm_down_s)
            || !approx_eq(self.bucket.margin_up, self.config.margin_up)
            || !approx_eq(self.bucket.confirm_up_s, self.config.confirm_up_s)
        {
            return Err("restored leaky bucket failed validation or config match".to_string());
        }
        if self.engine_clock_s.is_some_and(|t| !t.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&t))
            || self.last_tick_s.is_some_and(|t| !t.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&t))
            || self.last_switch_s.is_some_and(|t| !t.is_finite())
            || self.calm_until_s.is_some_and(|t| !t.is_finite())
        {
            return Err("non-finite or out-of-range timer state in restored solver".to_string());
        }
        if self.demand_switch_times.len() > MAX_DEMAND_SWITCHES_PER_HOUR
            || self.demand_switch_times.iter().any(|t| !t.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(t))
        {
            return Err("invalid demand_switch_times in restored solver".to_string());
        }
        Ok(())
    }

    fn mark_dirty(&mut self) {
        self.dirty_gen = self.dirty_gen.saturating_add(1);
    }

    pub fn is_dirty(&self) -> bool {
        !self.fallback_latched && !self.tombstone_pending() && self.dirty_gen > self.acked_dirty_gen
    }

    fn export_posterior_json(&self, max_bytes: usize) -> Option<(u64, String)> {
        if !self.is_dirty() {
            return None;
        }
        let saved_at_s = self.engine_clock_s.or(self.last_tick_s)?;
        if !saved_at_s.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&saved_at_s) {
            return None;
        }
        let models: Vec<(UnitSignature, UnitModel)> = self
            .models
            .entries_mru_ordered()
            .into_iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let edges: Vec<(EdgeKey, EdgeTransferModel)> = self
            .edges
            .entries_mru_ordered()
            .into_iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let buckets: Vec<(CalibrationBucketKey, crate::solver::audit::CalibrationSketch)> = self
            .audit
            .buckets
            .entries_mru_ordered()
            .into_iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut persisted = PersistedSolverState {
            schema_version: POSTERIOR_SCHEMA_VERSION,
            saved_at_s,
            models,
            edges,
            audit: PersistedAudit {
                buckets,
                miss_limits: self.audit.miss_limits.clone(),
                last_global_miss_s: self.audit.last_global_miss_s,
                misses_suppressed: self.audit.misses_suppressed,
                recent_misses: self.audit.recent_misses.clone(),
                recent_audits: self.audit.recent_audits.clone(),
                switches_right: self.audit.switches_right,
                switches_wrong: self.audit.switches_wrong,
                switches_cancelled: self.audit.switches_cancelled,
                switches_inconclusive: self.audit.switches_inconclusive,
            },
            drift_events: self.drift_events,
        };
        let encoded = serde_json::to_string(&persisted).ok()?;
        if encoded.len() <= max_bytes {
            return Some((self.dirty_gen, encoded));
        }
        persisted.audit.recent_misses.clear();
        persisted.audit.recent_audits.clear();
        loop {
            let compact = serde_json::to_string(&persisted).ok()?;
            if compact.len() <= max_bytes {
                return Some((self.dirty_gen, compact));
            }
            if persisted.audit.buckets.pop().is_some() {
                continue;
            }
            if persisted.edges.pop().is_some() {
                continue;
            }
            if persisted.models.pop().is_some() {
                continue;
            }
            if !persisted.audit.miss_limits.is_empty() {
                persisted.audit.miss_limits.clear();
                continue;
            }
            return None;
        }
    }

    fn from_restored_json(cfg: SolverConfig, raw: &str, now_s: f64) -> Result<Self, String> {
        if raw.len() > MAX_RESTORED_JSON_BYTES {
            return Err(format!(
                "restored solver posterior exceeds {MAX_RESTORED_JSON_BYTES} bytes ({})",
                raw.len()
            ));
        }
        if !now_s.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&now_s) {
            return Err("invalid restore timestamp".to_string());
        }
        let persisted: PersistedSolverState =
            serde_json::from_str(raw).map_err(|e| format!("invalid solver posterior JSON: {e}"))?;
        if persisted.schema_version != POSTERIOR_SCHEMA_VERSION {
            return Err(format!(
                "unsupported solver posterior schema version {}",
                persisted.schema_version
            ));
        }
        if !persisted.saved_at_s.is_finite()
            || !(0.0..=MAX_VALID_TS_S).contains(&persisted.saved_at_s)
        {
            return Err("non-finite or out-of-range saved_at_s".to_string());
        }
        if persisted.saved_at_s > now_s + MAX_RESTORE_FUTURE_SKEW_S {
            return Err("restored solver posterior timestamp is in the future".to_string());
        }
        if now_s - persisted.saved_at_s > DEFAULT_TTL_S {
            return Err("restored solver posterior is stale (older than TTL)".to_string());
        }
        let mut state = Self::new(cfg)?;
        let snap_bounds = |actual: &mut [f64], expected: &[f64]| {
            for (a, e) in actual.iter_mut().zip(expected.iter()) {
                if a.is_finite() && (*a - *e).abs() <= 1.0e-9 {
                    *a = *e;
                }
            }
        };
        for (sig, mut model) in persisted.models {
            sig.validate().map_err(|e| format!("invalid restored signature: {e}"))?;
            // `serde_json` without `float_roundtrip` can shift 17-digit constants by 1 ULP.
            let expected = UnitModel::from_signature(&sig);
            snap_bounds(&mut model.decode.low, &expected.decode.low);
            snap_bounds(&mut model.decode.high, &expected.decode.high);
            snap_bounds(&mut model.prefill.low, &expected.prefill.low);
            snap_bounds(&mut model.prefill.high, &expected.prefill.high);
            snap_bounds(&mut model.mixed.low, &expected.mixed.low);
            snap_bounds(&mut model.mixed.high, &expected.mixed.high);
            state.models.insert(sig, model, persisted.saved_at_s);
        }
        for (key, edge) in persisted.edges {
            state.edges.insert(key, edge, persisted.saved_at_s);
        }
        let mut audit = AuditLedger::new();
        for (bkey, sketch) in persisted.audit.buckets {
            bkey.signature
                .validate()
                .map_err(|e| format!("invalid restored audit signature: {e}"))?;
            audit.buckets.insert(bkey, sketch, persisted.saved_at_s);
        }
        audit.miss_limits = persisted.audit.miss_limits;
        audit.last_global_miss_s = persisted.audit.last_global_miss_s;
        audit.misses_suppressed = persisted.audit.misses_suppressed;
        audit.recent_misses = persisted.audit.recent_misses;
        audit.recent_audits = persisted.audit.recent_audits;
        audit.switches_right = persisted.audit.switches_right;
        audit.switches_wrong = persisted.audit.switches_wrong;
        audit.switches_cancelled = persisted.audit.switches_cancelled;
        audit.switches_inconclusive = persisted.audit.switches_inconclusive;
        state.audit = audit;
        state.drift_events = persisted.drift_events;
        state.validate_restored(now_s)?;
        Ok(state)
    }

    pub fn pending_tombstone_gen(&self) -> Option<u64> {
        (self.tombstone_gen > self.acked_tombstone_gen).then_some(self.tombstone_gen)
    }

    pub fn tombstone_pending(&self) -> bool {
        self.tombstone_gen > self.acked_tombstone_gen
    }

    pub fn latch_fallback(&mut self, reason: String) {
        if !self.fallback_latched {
            self.fallback_latched = true;
            self.fallback_reason = Some(reason);
            self.tombstone_gen = self.tombstone_gen.saturating_add(1);
            self.solver_rev = self.solver_rev.saturating_add(1);
            self.bucket.reset();
        }
    }

    pub fn effective_mode(&self) -> &'static str {
        if self.fallback_latched {
            "legacy"
        } else {
            self.config.policy.as_str()
        }
    }

    fn record_reject(&mut self, reason: ObsRejectReason) {
        self.obs_dropped = self.obs_dropped.saturating_add(1);
        let c = self.reject_counts.entry(reason).or_insert(0);
        *c = c.saturating_add(1);
    }

    fn reset_tick_accumulator(&mut self) {
        self.last_tick_s = None;
        self.bucket.reset();
    }

    fn prune_expired(&mut self, clock_s: f64) {
        if !clock_s.is_finite() {
            return;
        }
        self.models.evict_expired(clock_s);
        self.edges.evict_expired(clock_s);
        self.last_polls.evict_expired(clock_s);
        self.windows.evict_expired(clock_s);
        self.audit.buckets.evict_expired(clock_s);
        self.audit.miss_limits.evict_expired(clock_s);
    }

    /// Validate observation timestamp against the authoritative `tick`-owned `engine_clock_s`.
    /// Never advances `engine_clock_s` and rejects all obs while `engine_clock_s` is `None`.
    fn check_obs_clock(&self, ts: f64) -> Result<f64, ObsRejectReason> {
        let Some(clk) = self.engine_clock_s else {
            return Err(ObsRejectReason::StaleTimestamp);
        };
        if !ts.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&ts) {
            return Err(ObsRejectReason::StaleTimestamp);
        }
        if ts < clk - MAX_INTERVAL_DT_S || ts > clk + MAX_INTERVAL_DT_S {
            return Err(ObsRejectReason::StaleTimestamp);
        }
        Ok(clk)
    }

    fn signature_allowed(&self, sig: &UnitSignature) -> bool {
        self.allowed_signatures.contains(sig)
    }

    fn model_for_mut(&mut self, sig: &UnitSignature, clock_s: f64) -> Option<&mut UnitModel> {
        if !self.signature_allowed(sig) {
            return None;
        }
        if self.models.get_live(sig, clock_s).is_none() {
            let fresh = UnitModel::from_signature(sig);
            self.models.insert(sig.clone(), fresh, clock_s);
        }
        self.models.get_mut(sig, clock_s)
    }

    pub fn ingest(&mut self, obs: SolverObs) {
        if self.fallback_latched {
            return;
        }
        match obs {
            SolverObs::Poll(cur) => self.ingest_poll(cur),
            SolverObs::Completion(comp) => self.ingest_completion(comp),
            SolverObs::EdgeTransfer {
                key,
                bytes,
                duration_s,
                now_s,
            } => {
                let Ok(clk) = self.check_obs_clock(now_s) else {
                    self.record_reject(ObsRejectReason::StaleTimestamp);
                    return;
                };
                if self.edges.get_live(&key, clk).is_none() {
                    self.edges.insert(
                        key.clone(),
                        EdgeTransferModel::cold_prior(key.transport, clk),
                        clk,
                    );
                }
                let updated = self
                    .edges
                    .get_mut(&key, clk)
                    .is_some_and(|m| m.update(bytes, duration_s, clk));
                if updated {
                    self.obs_ingested = self.obs_ingested.saturating_add(1);
                    self.mark_dirty();
                } else {
                    self.obs_dropped = self.obs_dropped.saturating_add(1);
                }
            }
        }
    }

    fn ingest_poll(&mut self, cur: PollSample) {
        let Ok(clk) = self.check_obs_clock(cur.ts) else {
            self.record_reject(ObsRejectReason::StaleTimestamp);
            return;
        };
        let id = cur.instance_id.clone();
        if cur.signature.validate().is_err() {
            self.windows.remove(&id);
            self.last_polls.remove(&id);
            self.record_reject(ObsRejectReason::InvalidSignature);
            return;
        }
        if !self.signature_allowed(&cur.signature) {
            self.windows.remove(&id);
            self.last_polls.remove(&id);
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        }

        if let Err(reason) = validate_single_poll(&cur, DEFAULT_MIN_COVERAGE) {
            self.windows.remove(&id);
            self.last_polls.remove(&id);
            self.record_reject(reason);
            return;
        }

        let Some(prev) = self.last_polls.get_live(&id, clk).cloned() else {
            self.last_polls.insert(id, cur, clk);
            return;
        };

        if cur.ts <= prev.ts {
            self.record_reject(ObsRejectReason::StaleTimestamp);
            return;
        }

        let interval = match derive_interval_obs(&prev, &cur, DEFAULT_MIN_COVERAGE) {
            Ok(iv) => iv,
            Err(reason) => {
                self.windows.remove(&id);
                if matches!(
                    reason,
                    ObsRejectReason::MissingPrefillCounter | ObsRejectReason::MissingPrefillDone
                ) {
                    self.last_polls.remove(&id);
                } else {
                    // Clean current poll: rebase so one spike or cohort change cannot wedge training.
                    self.last_polls.insert(id, cur, clk);
                }
                self.record_reject(reason);
                return;
            }
        };

        self.last_polls.insert(id.clone(), cur.clone(), clk);
        let process_start_bits = cur.process_start_s.unwrap_or(0.0).to_bits();

        let (key, ts, dt_s, d_gen, d_pre, ctx_mean, sig) = match interval {
            IntervalObs::PureDecode {
                ts,
                instance_id,
                signature,
                dt_s,
                d_gen_tok,
                c_dec,
                ctx_mean,
            } => (
                WindowKey {
                    instance_id,
                    signature: signature.clone(),
                    tenure: cur.tenure,
                    process_start_bits,
                    is_mixed: false,
                    is_decode: true,
                    c_dec,
                    c_pre: 0,
                },
                ts,
                dt_s,
                d_gen_tok,
                0,
                ctx_mean,
                signature,
            ),
            IntervalObs::PurePrefill {
                ts,
                instance_id,
                signature,
                dt_s,
                d_pre_tok,
                c_pre,
                ctx_mean,
            } => (
                WindowKey {
                    instance_id,
                    signature: signature.clone(),
                    tenure: cur.tenure,
                    process_start_bits,
                    is_mixed: false,
                    is_decode: false,
                    c_dec: 0,
                    c_pre,
                },
                ts,
                dt_s,
                0,
                d_pre_tok,
                ctx_mean,
                signature,
            ),
            IntervalObs::Mixed {
                ts,
                instance_id,
                signature,
                dt_s,
                d_gen_tok,
                d_pre_tok,
                c_dec,
                c_pre,
                ctx_mean,
            } => (
                WindowKey {
                    instance_id,
                    signature: signature.clone(),
                    tenure: cur.tenure,
                    process_start_bits,
                    is_mixed: true,
                    is_decode: true,
                    c_dec,
                    c_pre,
                },
                ts,
                dt_s,
                d_gen_tok,
                d_pre_tok,
                ctx_mean,
                signature,
            ),
        };

        let reset_needed = self
            .windows
            .get_live(&id, clk)
            .is_none_or(|(existing_key, _)| existing_key != &key);
        if reset_needed {
            self.windows
                .insert(id.clone(), (key.clone(), LinearWindowBuffer::new(sig, ts)), clk);
        }
        let flush_res = self
            .windows
            .get_mut(&id, clk)
            .map(|(_, buf)| buf.push_and_flush_if_ready(DEFAULT_WINDOW_S, &key, ts, dt_s, d_gen, d_pre, ctx_mean));
        match flush_res {
            Some(Ok(Some(win))) => {
                self.obs_ingested = self.obs_ingested.saturating_add(1);
                self.apply_windowed_sample(win, clk);
            }
            Some(Ok(None)) => {
                self.obs_ingested = self.obs_ingested.saturating_add(1);
            }
            Some(Err(reason)) => {
                self.windows.remove(&id);
                self.record_reject(reason);
            }
            None => {}
        }
    }

    fn apply_windowed_sample(&mut self, win: model::WindowedSample, clock_s: f64) {
        let (checks, valid) = {
            let Some(model) = self.model_for_mut(&win.signature, clock_s) else {
                self.record_reject(ObsRejectReason::UnknownSignature);
                return;
            };
            let mut out = Vec::with_capacity(2);
            match win.phase {
                WindowPhase::PureDecode => {
                    if let Some(rate) = win.dec_rate_tps {
                        out.push(model.update_pure_decode(
                            clock_s,
                            &win.instance_id,
                            win.c_dec,
                            win.ctx_mean,
                            rate,
                        ));
                    }
                }
                WindowPhase::PurePrefill => {
                    if let Some(rate) = win.pre_rate_tps {
                        out.push(model.update_pure_prefill(
                            clock_s,
                            &win.instance_id,
                            win.ctx_mean,
                            rate,
                        ));
                    }
                }
                WindowPhase::Mixed => {
                    if let (Some(dr), Some(pr)) = (win.dec_rate_tps, win.pre_rate_tps) {
                        let (dc, pc) =
                            model.update_mixed(clock_s, win.c_dec, win.ctx_mean, dr, pr);
                        out.push(dc);
                        out.push(pc);
                    }
                }
            }
            (out, model.is_valid())
        };
        if !valid {
            self.latch_fallback("model invariant violated after update".to_string());
            return;
        }
        for chk in checks {
            if !chk.committed {
                continue;
            }
            self.mark_dirty();
            if chk.drift_triggered {
                self.drift_events = self.drift_events.saturating_add(1);
            }
            let c = match chk.phase {
                ObsPhase::PureDecode | ObsPhase::MixedDecode => win.c_dec,
                ObsPhase::PurePrefill | ObsPhase::MixedPrefill => win.c_pre,
            };
            let bkey = CalibrationBucketKey::from_obs(win.signature.clone(), chk.phase, c, win.ctx_mean);
            self.audit.record_pre_update(
                clock_s,
                bkey,
                "",
                chk.y_pred,
                chk.sigma_pred,
                chk.y_actual,
                chk.ctx_extrapolation,
            );
        }
    }

    fn ingest_completion(&mut self, comp: CompletionObs) {
        let Ok(clk) = self.check_obs_clock(comp.ts) else {
            self.record_reject(ObsRejectReason::StaleTimestamp);
            return;
        };
        if comp.signature.validate().is_err() {
            self.record_reject(ObsRejectReason::InvalidSignature);
            return;
        }
        if !self.signature_allowed(&comp.signature) {
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        }
        let (uncached, t_pre_obs_s) = match validate_completion_obs(&comp) {
            Ok(v) => v,
            Err(reason) => {
                self.record_reject(reason);
                return;
            }
        };
        let Some((updated, valid)) = self
            .model_for_mut(&comp.signature, clk)
            .map(|m| (m.update_t_p0(uncached, t_pre_obs_s, comp.ctx_tokens), m.is_valid()))
        else {
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        };
        if updated {
            self.obs_ingested = self.obs_ingested.saturating_add(1);
            self.mark_dirty();
        } else {
            self.obs_dropped = self.obs_dropped.saturating_add(1);
        }
        if !valid {
            self.latch_fallback("model invariant violated after t_p0 update".to_string());
        }
    }

    fn set_allowed_signatures_vec(&mut self, sigs: Vec<UnitSignature>) {
        self.allowed_signatures.clear();
        for sig in sigs {
            if self.allowed_signatures.len() >= MAX_UNIT_SIGNATURES {
                break;
            }
            if sig.validate().is_ok() {
                self.allowed_signatures.insert(sig);
            }
        }
    }

    fn eligible_candidates(current: &Partition, raw: &[Partition]) -> Vec<Partition> {
        let mut out = Vec::with_capacity(raw.len().saturating_add(1).min(MAX_CANDIDATES_PER_TICK));
        out.push(current.clone());
        for cand in raw {
            if out.len() >= MAX_CANDIDATES_PER_TICK {
                break;
            }
            if cand.id == current.id {
                continue;
            }
            if is_valid_new_partition(current, cand) {
                out.push(cand.clone());
            }
        }
        out
    }

    fn register_partition_signatures(&mut self, eligible: &[Partition]) {
        let sigs: Vec<UnitSignature> = eligible
            .iter()
            .flat_map(|part| part.groups.iter().map(|g| g.signature.clone()))
            .take(MAX_UNIT_SIGNATURES * 4)
            .collect();
        self.set_allowed_signatures_vec(sigs);
    }

    fn union_partition_signatures(&mut self, eligible: &[Partition]) {
        let mut next: BTreeSet<UnitSignature> = BTreeSet::new();
        for sig in eligible
            .iter()
            .flat_map(|part| part.groups.iter().map(|g| g.signature.clone()))
            .take(MAX_UNIT_SIGNATURES * 4)
        {
            if next.len() >= MAX_UNIT_SIGNATURES {
                break;
            }
            if sig.validate().is_ok() {
                next.insert(sig);
            }
        }
        let prev = std::mem::take(&mut self.allowed_signatures);
        for sig in prev {
            if next.len() >= MAX_UNIT_SIGNATURES {
                break;
            }
            next.insert(sig);
        }
        self.allowed_signatures = next;
    }

    pub fn prepare_drain(&mut self, workload: &WorkloadSnapshot) {
        if self.fallback_latched {
            return;
        }
        if !workload.now_s.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&workload.now_s) {
            return;
        }
        if self.engine_clock_s.is_some_and(|clk| workload.now_s < clk) {
            return;
        }
        self.engine_clock_s = Some(workload.now_s);
        self.prune_expired(workload.now_s);
        let candidates = Self::eligible_candidates(&workload.current_partition, &workload.candidates);
        self.union_partition_signatures(&candidates);
    }

    fn prune_switch_history(&mut self, now_s: f64) {
        while let Some(&oldest) = self.demand_switch_times.front() {
            if !oldest.is_finite() || now_s - oldest >= DEMAND_SWITCH_WINDOW_S {
                self.demand_switch_times.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn tick(&mut self, workload: &WorkloadSnapshot) -> TickOutcome {
        if self.fallback_latched {
            return TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }
        if !workload.now_s.is_finite()
            || !workload.snapshot_skew_s.is_finite()
            || !workload.calm_s.is_finite()
            || !workload.down_drain_s.is_finite()
            || !workload.hold_s.is_finite()
            || workload.calm_s < 0.0
            || workload.down_drain_s < 0.0
            || workload.hold_s < 0.0
            || !(0.0..=MAX_VALID_TS_S).contains(&workload.now_s)
            || !(workload.now_s + workload.calm_s).is_finite()
            || !(workload.down_drain_s + workload.hold_s).is_finite()
        {
            self.latch_fallback("non-finite or overflowing tick timing/config".to_string());
            return TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        if self.engine_clock_s.is_some_and(|clk| workload.now_s < clk) {
            self.reset_tick_accumulator();
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        // `tick` is the sole writer of `engine_clock_s` and always registers active signatures.
        self.engine_clock_s = Some(workload.now_s);
        self.prune_expired(workload.now_s);
        self.prune_switch_history(workload.now_s);
        let candidates = Self::eligible_candidates(&workload.current_partition, &workload.candidates);
        self.register_partition_signatures(&candidates);

        if workload.snapshot_skew_s < 0.0 || workload.snapshot_skew_s > MAX_SNAPSHOT_SKEW_S {
            self.reset_tick_accumulator();
            return TickOutcome {
                decision: TickDecision::NoOp,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }
        if self.config.policy == SolverPolicy::Legacy
            || !workload.manual_mode_auto
            || workload.has_active_lease_or_sidecar
        {
            self.reset_tick_accumulator();
            return TickOutcome {
                decision: TickDecision::NoOp,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        if workload.jobs.len() > MAX_SIM_JOBS {
            self.reset_tick_accumulator();
            self.sim_overflow_drops = self.sim_overflow_drops.saturating_add(1);
            self.obs_dropped = self.obs_dropped.saturating_add(1);
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        let dt_s = match self.last_tick_s {
            Some(prev) if workload.now_s <= prev => {
                return TickOutcome {
                    decision: TickDecision::KeepCurrent,
                    scores: Vec::new(),
                    tombstone_required: self.tombstone_pending(),
                };
            }
            Some(prev) => {
                let raw_dt = workload.now_s - prev;
                if raw_dt > MAX_TICK_GAP_S {
                    self.bucket.reset();
                    1.0_f64.min(MAX_SINGLE_TICK_CREDIT_S)
                } else {
                    raw_dt.min(MAX_SINGLE_TICK_CREDIT_S)
                }
            }
            None => 1.0_f64.min(MAX_SINGLE_TICK_CREDIT_S),
        };
        self.last_tick_s = Some(workload.now_s);

        let partial_timeout = match workload.partial_timeout_partition.as_ref() {
            Some(partial) if workload.transition.p_timeout.clamp(0.0, 1.0) > 0.0 => {
                let valid = is_valid_new_partition(&workload.current_partition, partial)
                    && candidates
                        .iter()
                        .filter(|c| c.id != workload.current_partition.id)
                        .all(|c| is_valid_partial_outcome(&workload.current_partition, c, partial));
                if !valid {
                    self.reset_tick_accumulator();
                    return TickOutcome {
                        decision: TickDecision::KeepCurrent,
                        scores: Vec::new(),
                        tombstone_required: self.tombstone_pending(),
                    };
                }
                Some(partial)
            }
            _ => None,
        };

        let model_gen = self.models.write_and_eviction_counts();
        let edge_gen = self.edges.write_and_eviction_counts();
        let cache_hit = self.scored_workload.as_ref().is_some_and(|cached| {
            cached.model_gen == model_gen
                && cached.edge_gen == edge_gen
                // The first eligible candidate is the full current partition.
                && cached.candidates == candidates
                && cached.horizon_s == self.config.horizon_s
                && cached.routing == workload.routing_policy
                && cached.transition == workload.transition
                && cached.partial_timeout.as_ref() == partial_timeout
                && cached.jobs == workload.jobs
                // The simulator sorts arrivals with total_cmp, which distinguishes signed zero.
                && cached.jobs.iter().zip(&workload.jobs).all(|(a, b)| {
                    a.arrival_s.to_bits() == b.arrival_s.to_bits()
                })
        });
        if !cache_hit {
            #[cfg(test)]
            {
                self.score_runs += 1;
            }
            let scored = score_candidates(
                &workload.current_partition,
                &candidates,
                &workload.jobs,
                self.config.horizon_s,
                &self.models,
                &self.edges,
                workload.routing_policy,
                &workload.transition,
                partial_timeout,
            );

            for (_, sc) in &scored {
                if !sc.total_s.is_finite() || !sc.adv.is_finite() || sc.adv > 1.0 + 1.0e-9 {
                    self.latch_fallback("non-finite or out-of-range simulator score".to_string());
                    return TickOutcome {
                        decision: TickDecision::FallbackLegacy,
                        scores: Vec::new(),
                        tombstone_required: self.tombstone_pending(),
                    };
                }
                if sc.hit_event_cap {
                    self.reset_tick_accumulator();
                    return TickOutcome {
                        decision: TickDecision::KeepCurrent,
                        scores: Vec::new(),
                        tombstone_required: self.tombstone_pending(),
                    };
                }
            }
            let summaries = scored
                .into_iter()
                .map(|(p, score)| CandidateScoreSummary {
                    leader_count: p.leader_count(),
                    partition_id: p.id,
                    score,
                })
                .collect();
            self.scored_workload = Some(ScoredWorkload {
                model_gen,
                edge_gen,
                candidates,
                jobs: workload.jobs.clone(),
                horizon_s: self.config.horizon_s,
                routing: workload.routing_policy,
                transition: workload.transition.clone(),
                partial_timeout: partial_timeout.cloned(),
                summaries,
            });
        }
        let scored = self
            .scored_workload
            .as_ref()
            .expect("scores were reused or computed");
        let out_scores: Vec<_> = scored
            .summaries
            .iter()
            .map(|c| (c.partition_id.clone(), c.score.clone()))
            .collect();

        if self.config.policy == SolverPolicy::Shadow {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: out_scores,
                tombstone_required: self.tombstone_pending(),
            };
        }

        let cur_leaders = workload.current_partition.leader_count();
        let best = scored
            .candidates
            .iter()
            .zip(scored.summaries.iter().map(|c| &c.score))
            .filter(|(p, _)| {
                if p.id == workload.current_partition.id {
                    return true;
                }
                !workload.current_partition.groups.iter().any(|cur_g| {
                    !is_retained_group(p, cur_g)
                        && self.backoff.is_backed_off(&cur_g.name, workload.now_s)
                })
            })
            .min_by(|a, b| {
                a.1.total_s
                    .total_cmp(&b.1.total_s)
                    .then_with(|| {
                        (a.0.id != workload.current_partition.id)
                            .cmp(&(b.0.id != workload.current_partition.id))
                    })
                    .then_with(|| a.0.id.cmp(&b.0.id))
            });

        let Some((best_part, best_score)) = best else {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: out_scores,
                tombstone_required: self.tombstone_pending(),
            };
        };

        let dir = if best_part.id == workload.current_partition.id {
            SwitchDirection::Hold
        } else {
            classify_direction(cur_leaders, best_part.leader_count())
        };
        let target_id = (dir != SwitchDirection::Hold).then_some(best_part.id.as_str());
        let confirmed = self.bucket.observe(dt_s, target_id, best_score.adv, dir);

        let dwell_ok = self
            .last_switch_s
            .is_none_or(|last| last.is_finite() && workload.now_s - last >= self.config.min_dwell_s);
        let calm_ok = dir != SwitchDirection::StepUp
            || self
                .calm_until_s
                .is_none_or(|until| until.is_finite() && workload.now_s >= until);
        let rate_ok = self.demand_switch_times.len() < MAX_DEMAND_SWITCHES_PER_HOUR;

        let Some(confirmed_dir) = confirmed.filter(|_| dwell_ok && calm_ok && rate_ok) else {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: out_scores,
                tombstone_required: self.tombstone_pending(),
            };
        };

        let id = self.next_action_id;
        self.next_action_id = self.next_action_id.saturating_add(1);
        self.solver_rev = self.solver_rev.saturating_add(1);
        let prev_last_switch_s = self.last_switch_s;
        let prev_calm_until_s = self.calm_until_s;
        let prev_last_action = self.last_action.clone();
        self.last_switch_s = Some(workload.now_s);
        self.demand_switch_times.push_back(workload.now_s);
        if confirmed_dir == SwitchDirection::StepDown {
            self.calm_until_s = Some(workload.now_s + workload.calm_s);
        }
        self.bucket.reset();

        let action = SolverAction {
            id,
            target_groups: best_part.groups.iter().map(|g| g.name.clone()).collect(),
            manual_epoch: workload.manual_epoch,
            base_tenure: workload.current_tenure,
            expected_tenure: workload.current_tenure,
            base_jobs: workload.jobs.len(),
            solver_rev: self.solver_rev,
            created_at_s: workload.now_s,
            drain_ceiling_s: workload.down_drain_s + workload.hold_s,
        };
        self.last_action = Some(action.clone());
        self.pending_proposal_prev = Some(PendingProposalPrev {
            action_id: id,
            pushed_ts: workload.now_s,
            prev_last_switch_s,
            prev_calm_until_s,
            prev_last_action,
        });

        TickOutcome {
            decision: TickDecision::Proposed(action),
            scores: out_scores,
            tombstone_required: self.tombstone_pending(),
        }
    }

    pub fn rollback_rejected_action(&mut self, action_id: u64) -> bool {
        let Some(prev) = self.pending_proposal_prev.take() else {
            return false;
        };
        if prev.action_id != action_id {
            self.pending_proposal_prev = Some(prev);
            return false;
        }
        if self.demand_switch_times.back() == Some(&prev.pushed_ts) {
            self.demand_switch_times.pop_back();
        }
        self.last_switch_s = prev.prev_last_switch_s;
        self.calm_until_s = prev.prev_calm_until_s;
        self.last_action = prev.prev_last_action;
        true
    }

    pub fn build_snapshot(&self) -> SolverStatsSnapshot {
        let buckets = self
            .audit
            .buckets
            .iter()
            .map(|(k, sk)| BucketCoverageSummary {
                key: k.rate_limit_key(),
                count: sk.count,
                mape: sk.mape(),
                z_cov_1sig: sk.z_cov_1sig(),
                z_cov_2sig: sk.z_cov_2sig(),
            })
            .collect();
        SolverStatsSnapshot {
            policy: self.config.policy,
            mode: self.effective_mode().to_string(),
            healthy: !self.fallback_latched,
            fallback_reason: self.fallback_reason.clone(),
            tombstone_pending: self.tombstone_pending(),
            pending_tombstone_gen: self.pending_tombstone_gen(),
            last_tick_s: self.last_tick_s,
            obs_ingested: self.obs_ingested,
            obs_dropped: self.obs_dropped,
            sim_overflow_drops: self.sim_overflow_drops,
            model_count: self.models.len(),
            edge_count: self.edges.len(),
            drift_events: self.drift_events,
            solver_rev: self.solver_rev,
            reject_counts: self.reject_counts.clone(),
            buckets,
            last_candidates: self
                .scored_workload
                .as_ref()
                .map_or_else(Vec::new, |scored| scored.summaries.clone()),
            recent_misses: self.audit.recent_misses.iter().cloned().collect(),
            recent_audits: self.audit.recent_audits.iter().cloned().collect(),
            last_action: self.last_action.clone(),
        }
    }
}

/// Thread-safe, pure-CPU facade owning `SolverState` (`std::sync::Mutex`) and an auth-gated
/// diagnostic snapshot (`std::sync::RwLock<Arc<SolverStatsSnapshot>>`).
pub struct SolverEngine {
    state: Mutex<SolverState>,
    snapshot: RwLock<Arc<SolverStatsSnapshot>>,
    external_obs_dropped: AtomicU64,
}

impl SolverEngine {
    pub fn new(config: SolverConfig) -> Result<Self, String> {
        let state = SolverState::new(config)?;
        let snap = Arc::new(state.build_snapshot());
        Ok(Self {
            state: Mutex::new(state),
            snapshot: RwLock::new(snap),
            external_obs_dropped: AtomicU64::new(0),
        })
    }

    pub fn from_restored_json(config: SolverConfig, raw: &str, now_s: f64) -> Result<Self, String> {
        let state = SolverState::from_restored_json(config, raw, now_s)?;
        let snap = Arc::new(state.build_snapshot());
        Ok(Self {
            state: Mutex::new(state),
            snapshot: RwLock::new(snap),
            external_obs_dropped: AtomicU64::new(0),
        })
    }

    pub fn note_obs_dropped(&self) {
        self.external_obs_dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_reject(&self, reason: ObsRejectReason) {
        let _ = self.run_guarded("note_reject", |state| state.record_reject(reason));
    }

    pub fn reject_poll(&self, instance_id: &str, reason: ObsRejectReason) {
        let key = instance_id.to_string();
        let _ = self.run_guarded("reject_poll", |state| {
            state.windows.remove(&key);
            state.last_polls.remove(&key);
            state.record_reject(reason);
        });
    }

    pub fn prepare_drain(&self, workload: &WorkloadSnapshot) {
        let _ = self.run_guarded("prepare_drain", |state| state.prepare_drain(workload));
    }

    pub fn export_posterior_json(&self, max_bytes: usize) -> Option<(u64, String)> {
        lock_unpoisoned(&self.state).export_posterior_json(max_bytes)
    }

    pub fn is_dirty(&self) -> bool {
        lock_unpoisoned(&self.state).is_dirty()
    }

    pub fn ack_dirty(&self, acked_gen: u64) {
        let mut state = lock_unpoisoned(&self.state);
        state.acked_dirty_gen = state.acked_dirty_gen.max(acked_gen.min(state.dirty_gen));
    }

    fn publish_snapshot_locked(&self, mut snap: SolverStatsSnapshot) {
        let ext = self.external_obs_dropped.load(Ordering::Relaxed);
        snap.obs_dropped = snap.obs_dropped.saturating_add(ext);
        let arc = Arc::new(snap);
        match self.snapshot.write() {
            Ok(mut guard) => *guard = arc,
            Err(poisoned) => *poisoned.into_inner() = arc,
        }
    }

    fn run_guarded<R, F>(&self, op: &'static str, f: F) -> Result<R, ()>
    where
        F: FnOnce(&mut SolverState) -> R,
    {
        let res = catch_unwind(AssertUnwindSafe(|| {
            let mut state = lock_unpoisoned(&self.state);
            let out = f(&mut state);
            let snap = state.build_snapshot();
            self.publish_snapshot_locked(snap);
            out
        }));
        match res {
            Ok(out) => Ok(out),
            Err(_) => {
                let mut state = lock_unpoisoned(&self.state);
                state.latch_fallback(format!("panic inside SolverEngine::{op}"));
                let snap = state.build_snapshot();
                self.publish_snapshot_locked(snap);
                Err(())
            }
        }
    }

    pub fn ingest(&self, obs: SolverObs) {
        let _ = self.run_guarded("ingest", |state| state.ingest(obs));
    }

    pub fn rollback_rejected_action(&self, action_id: u64) -> bool {
        self.run_guarded("rollback_rejected_action", |state| {
            state.rollback_rejected_action(action_id)
        })
        .unwrap_or(false)
    }

    pub fn tick(&self, workload: &WorkloadSnapshot) -> TickOutcome {
        self.run_guarded("tick", |state| state.tick(workload))
            .unwrap_or(TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: true,
            })
    }

    /// Collect bounded signatures BEFORE acquiring `self.state` so caller iterators can
    /// safely inspect `SolverEngine` without self-deadlocking, and latch fallback if the
    /// iterator panics instead of unwinding.
    pub fn set_allowed_signatures(&self, sigs: impl IntoIterator<Item = UnitSignature>) {
        let collected = catch_unwind(AssertUnwindSafe(|| {
            let mut out = Vec::with_capacity(MAX_UNIT_SIGNATURES);
            let mut iter = sigs.into_iter();
            let mut seen = 0usize;
            while out.len() < MAX_UNIT_SIGNATURES && seen < MAX_UNIT_SIGNATURES * 4 {
                let Some(sig) = iter.next() else {
                    break;
                };
                seen += 1;
                if sig.validate().is_ok() {
                    out.push(sig);
                }
            }
            out
        }));
        match collected {
            Ok(sigs) => {
                let _ = self.run_guarded("set_allowed_signatures", |state| {
                    state.set_allowed_signatures_vec(sigs);
                });
            }
            Err(_) => {
                let mut state = lock_unpoisoned(&self.state);
                state.latch_fallback("panic inside SolverEngine::set_allowed_signatures iterator".to_string());
                let snap = state.build_snapshot();
                self.publish_snapshot_locked(snap);
            }
        }
    }

    pub fn record_drain_timeout(&self, group: &str, now_s: f64, calm_s: f64) -> Option<f64> {
        self.run_guarded("record_drain_timeout", |state| {
            state
                .backoff
                .on_drain_timeout(group, now_s, calm_s, &mut state.bucket)
        })
        .ok()
    }

    pub fn record_release_success(&self, group: &str) {
        let _ = self.run_guarded("record_release_success", |state| {
            state.backoff.on_release_success(group);
        });
    }

    pub fn pending_tombstone_gen(&self) -> Option<u64> {
        lock_unpoisoned(&self.state).pending_tombstone_gen()
    }

    pub fn ack_tombstone(&self, acked_gen: u64) {
        let mut state = lock_unpoisoned(&self.state);
        state.acked_tombstone_gen = state
            .acked_tombstone_gen
            .max(acked_gen.min(state.tombstone_gen));
        let snap = state.build_snapshot();
        self.publish_snapshot_locked(snap);
    }

    pub fn is_fallback_latched(&self) -> bool {
        lock_unpoisoned(&self.state).fallback_latched
    }

    pub fn snapshot(&self) -> Arc<SolverStatsSnapshot> {
        match self.snapshot.read() {
            Ok(guard) => Arc::clone(&guard),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    pub fn public_summary(&self) -> SolverPublicSummary {
        self.snapshot().public_summary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solver::signature::{EdgeTransport, NodeHwProfile, TopologyClass};
    use crate::solver::sim::GroupSpec;

    #[test]
    fn identical_ticks_reuse_scores_until_scoring_inputs_change() {
        let slow = NodeHwProfile::from_raw("s1", Some("M2"), Some(10), Some(32)).unwrap();
        let fast = NodeHwProfile::from_raw("s2", Some("M5 Ultra"), Some(80), Some(512)).unwrap();
        let group =
            |name: &str, members: &[&str], profiles, topology, links: &[Vec<u8>]| GroupSpec {
                name: name.into(),
                members: members.iter().map(|member| (*member).into()).collect(),
                leader: members[0].into(),
                signature: UnitSignature::canonicalize(
                    "model", "build", 0, profiles, topology, links,
                )
                .unwrap(),
                width: members.len() as u8,
                max_slots: 1,
                room_mib: 200_000,
                floor_mib: 100_000,
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            };
        let s1 = group(
            "s1",
            &["s1"],
            vec![slow.clone()],
            TopologyClass::SingleNode,
            &[vec![0]],
        );
        let s2 = group(
            "s2",
            &["s2"],
            vec![fast.clone()],
            TopologyClass::SingleNode,
            &[vec![0]],
        );
        let pair = group(
            "s1+s2-tp2",
            &["s1", "s2"],
            vec![slow, fast],
            TopologyClass::FullMesh,
            &[vec![0, 1], vec![1, 0]],
        );
        let signature = s1.signature.clone();
        let mut workload = WorkloadSnapshot {
            now_s: 100.0,
            snapshot_skew_s: 0.0,
            current_partition: Partition::from_groups(vec![s1, s2]),
            candidates: vec![Partition::from_groups(vec![pair])],
            jobs: Vec::new(),
            transition: TransitionParams {
                p_timeout: 0.5,
                ..TransitionParams::default()
            },
            partial_timeout_partition: None,
            manual_mode_auto: true,
            manual_epoch: 1,
            current_tenure: 1,
            calm_s: 120.0,
            down_drain_s: 60.0,
            hold_s: 30.0,
            waiters: WaiterSnapshot {
                total_waiters: 0,
                own_action_hold_waiters: 0,
            },
            has_active_lease_or_sidecar: false,
            routing_policy: RoutingPolicy::ActualLegacyRouter,
        };
        let mut state = SolverState::new(SolverConfig {
            policy: SolverPolicy::Shadow,
            ..Default::default()
        })
        .unwrap();
        let first = state.tick(&workload);
        assert_eq!(first.scores.len(), 2);
        workload.now_s += 1.0;
        assert_eq!(state.tick(&workload), first);
        assert_eq!(state.score_runs, 1);

        workload.jobs.push(SimJob {
            id: 1,
            sticky_key: None,
            home_group: None,
            arrival_s: 0.0,
            prefill_remaining: 100.0,
            decode_remaining: 100.0,
            ctx_tokens: 512.0,
            kv_bytes: 0,
            is_active: false,
        });
        workload.now_s += 1.0;
        assert_ne!(state.tick(&workload).scores, first.scores);
        assert_eq!(state.score_runs, 2);

        state.ingest(SolverObs::Completion(CompletionObs {
            ts: workload.now_s,
            instance_id: "s1".into(),
            tenure: 1,
            signature,
            prompt_tokens: 512,
            cached_tokens: 0,
            prompt_tokens_incomplete: false,
            finish_ok: true,
            client_gone: false,
            ttft_ms: 400.0,
            fetch_ms: 0.0,
            admission_hold_ms: 0.0,
            ctx_tokens: 512.0,
        }));
        workload.now_s += 1.0;
        let with_model = state.tick(&workload);
        assert_eq!(state.models.len(), 1);
        assert_eq!(state.score_runs, 3);

        state.ingest(SolverObs::EdgeTransfer {
            key: EdgeKey::new("s1", "s2", EdgeTransport::Relay),
            bytes: 1_000_000,
            duration_s: 0.01,
            now_s: workload.now_s,
        });
        workload.now_s += 1.0;
        assert_eq!(state.tick(&workload), with_model);
        assert_eq!(state.edges.len(), 1);
        assert_eq!(state.score_runs, 4);

        workload.now_s += DEFAULT_TTL_S + 1.0;
        assert_eq!(state.tick(&workload).scores.len(), 2);
        assert!(state.models.is_empty() && state.edges.is_empty());
        assert_eq!(state.score_runs, 5);

        workload.current_partition.groups[0].max_slots = 2;
        workload.now_s += 1.0;
        state.tick(&workload);
        assert_eq!(state.score_runs, 6);

        workload.current_partition.groups[0].max_slots = 1;
        workload.jobs.push(SimJob {
            id: 2,
            arrival_s: 45.0,
            decode_remaining: 1000.0,
            ..workload.jobs[0].clone()
        });
        workload.now_s += 1.0;
        let mut previous = state.tick(&workload);
        let mut assert_rescored =
            |state: &mut SolverState, workload: &mut WorkloadSnapshot, input: &str| {
                workload.now_s += 1.0;
                let runs = state.score_runs;
                let outcome = state.tick(workload);
                assert_eq!(state.score_runs, runs + 1, "{input}");
                assert_eq!(outcome.scores.len(), 2, "{input}");
                assert_ne!(outcome.scores, previous.scores, "{input}");
                previous = outcome;
            };

        state.config.horizon_s = 60.0;
        assert_rescored(&mut state, &mut workload, "simulation horizon");
        workload.routing_policy = RoutingPolicy::SolverAwareRouter;
        assert_rescored(&mut state, &mut workload, "routing policy");
        workload.transition.quiesce_s = 3.0;
        assert_rescored(&mut state, &mut workload, "transition quiesce");
        workload.partial_timeout_partition = Some(workload.current_partition.clone());
        assert_rescored(&mut state, &mut workload, "partial timeout partition");

        // Equal arrivals compete for the faster slot. Negative zero sorts ahead of positive zero.
        workload.jobs[1].arrival_s = 0.0;
        assert_rescored(&mut state, &mut workload, "second arrival at positive zero");
        workload.jobs[1].arrival_s = -0.0;
        assert_rescored(&mut state, &mut workload, "second arrival at negative zero");
    }

    #[test]
    fn config_rejects_unknown_keys_non_finite_and_out_of_range() {
        let bad_key: Result<SolverConfig, _> = serde_json::from_str(r#"{"bogus": 1}"#);
        assert!(bad_key.is_err());

        let mut cfg = SolverConfig::default();
        assert!(cfg.validate().is_ok());

        cfg.horizon_s = f64::NAN;
        assert!(cfg.validate().is_err());

        cfg.horizon_s = 30.0;
        cfg.margin_down = 0.25;
        cfg.margin_up = 0.10;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn catch_unwind_latches_permanent_fallback_and_gen_acked_tombstone() {
        let engine = SolverEngine::new(SolverConfig {
            policy: SolverPolicy::Solver,
            ..Default::default()
        })
        .unwrap();
        assert!(!engine.is_fallback_latched());
        assert!(engine.public_summary().healthy);

        let res: Result<(), ()> = engine.run_guarded("fault_test", |_state| {
            panic!("boom");
        });
        assert!(res.is_err());
        assert!(engine.is_fallback_latched());
        let pub_sum = engine.public_summary();
        assert_eq!(pub_sum.mode, "legacy");
        assert!(!pub_sum.healthy);
        let gen = engine.pending_tombstone_gen().expect("tombstone gen pending");
        assert_eq!(engine.pending_tombstone_gen(), Some(gen));
        engine.ack_tombstone(gen);
        assert_eq!(engine.pending_tombstone_gen(), None);
    }

    #[test]
    fn public_summary_serializes_only_policy_mode_and_healthy() {
        let engine = SolverEngine::new(SolverConfig::default()).unwrap();
        let val = serde_json::to_value(engine.public_summary()).unwrap();
        let obj = val.as_object().unwrap();
        assert_eq!(obj.len(), 3);
        assert!(obj.contains_key("policy"));
        assert!(obj.contains_key("mode"));
        assert!(obj.contains_key("healthy"));
    }

    #[test]
    fn validate_restored_rejects_corrupt_bucket_and_switch_history() {
        let mut st = SolverState::new(SolverConfig::default()).unwrap();
        assert!(st.validate_restored(100.0).is_ok());
        st.bucket.adv_ema = f64::NAN;
        assert!(st.validate_restored(100.0).is_err());
        st.bucket.adv_ema = 0.0;
        st.bucket.confirm_up_s = 0.0;
        assert!(st.validate_restored(100.0).is_err());
        st.bucket.confirm_up_s = st.config.confirm_up_s;
        st.demand_switch_times.push_back(f64::INFINITY);
        assert!(st.validate_restored(100.0).is_err());
    }
}
