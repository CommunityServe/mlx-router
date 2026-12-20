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
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::solver::audit::{AuditLedger, CalibrationBucketKey, ObsPhase, PredictionMissEvent, SwitchAuditRecord};
use crate::solver::model::{
    derive_interval_obs, validate_completion_obs, CompletionObs, IntervalObs, LinearWindowBuffer,
    ObsRejectReason, PollSample, UnitModel, WindowKey, WindowPhase, DEFAULT_MIN_COVERAGE,
    DEFAULT_WINDOW_S, MAX_INTERVAL_DT_S,
};
use crate::solver::policy::{
    classify_direction, LeakyBucket, ReleaseBackoffState, SolverAction, SwitchDirection,
    WaiterSnapshot, DEMAND_SWITCH_WINDOW_S, MAX_DEMAND_SWITCHES_PER_HOUR,
};
use crate::solver::signature::{
    BoundedLruMap, EdgeKey, EdgeTransferModel, TopologyClass, UnitSignature, DEFAULT_TTL_S,
    MAX_CANDIDATES_PER_TICK, MAX_EDGE_MODELS, MAX_UNIT_SIGNATURES,
};
use crate::solver::sim::{
    score_candidates, Partition, RoutingPolicy, ScoreBreakdown, SimJob, TransitionParams,
    MAX_SIM_JOBS,
};
use crate::util::lock_unpoisoned;

pub const MAX_SNAPSHOT_SKEW_S: f64 = 1.0;
pub const MAX_VALID_TS_S: f64 = 4_102_444_800.0;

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
pub struct SolverState {
    pub config: SolverConfig,
    pub fallback_latched: bool,
    pub fallback_reason: Option<String>,
    pub tombstone_gen: u64,
    pub acked_tombstone_gen: u64,
    pub solver_rev: u64,
    pub next_action_id: u64,
    pub engine_clock_s: Option<f64>,
    pub last_tick_s: Option<f64>,
    pub last_switch_s: Option<f64>,
    pub calm_until_s: Option<f64>,
    pub demand_switch_times: VecDeque<f64>,
    pub allowed_signatures: BTreeSet<UnitSignature>,
    pub models: BoundedLruMap<UnitSignature, UnitModel>,
    pub edges: BoundedLruMap<EdgeKey, EdgeTransferModel>,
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
    pub last_candidates: Vec<CandidateScoreSummary>,
    pub last_action: Option<SolverAction>,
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
            last_candidates: Vec::new(),
            last_action: None,
        })
    }

    pub fn validate_restored(&mut self, now_s: f64) -> Result<(), String> {
        self.config.validate()?;
        if !now_s.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&now_s) {
            return Err("invalid restore timestamp".to_string());
        }
        self.models.enforce_limits(MAX_UNIT_SIGNATURES, DEFAULT_TTL_S, now_s);
        let bad_model = self
            .models
            .iter()
            .any(|(sig, m)| !m.validate_against_prior(sig));
        if bad_model {
            return Err("restored model failed prior/bounds validation".to_string());
        }
        self.edges.enforce_limits(MAX_EDGE_MODELS, DEFAULT_TTL_S, now_s);
        self.last_polls.enforce_limits(MAX_UNIT_SIGNATURES, 60.0, now_s);
        self.windows.enforce_limits(MAX_UNIT_SIGNATURES, 60.0, now_s);
        self.audit.validate_and_prune(now_s);
        if self.last_switch_s.is_some_and(|t| !t.is_finite())
            || self.calm_until_s.is_some_and(|t| !t.is_finite())
        {
            return Err("non-finite timer state in restored solver".to_string());
        }
        Ok(())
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

    fn prune_expired(&mut self, now_s: f64) {
        if !now_s.is_finite() {
            return;
        }
        self.models.evict_expired(now_s);
        self.edges.evict_expired(now_s);
        self.last_polls.evict_expired(now_s);
        self.windows.evict_expired(now_s);
        self.audit.buckets.evict_expired(now_s);
        self.audit.miss_limits.evict_expired(now_s);
    }

    fn check_obs_timestamp(&self, ts: f64) -> Result<(), ObsRejectReason> {
        if !ts.is_finite() || !(0.0..=MAX_VALID_TS_S).contains(&ts) {
            return Err(ObsRejectReason::StaleTimestamp);
        }
        if let Some(clk) = self.engine_clock_s {
            if ts < clk - MAX_INTERVAL_DT_S || ts > clk + MAX_INTERVAL_DT_S {
                return Err(ObsRejectReason::StaleTimestamp);
            }
        }
        Ok(())
    }

    fn advance_obs_clock(&mut self, ts: f64) {
        if self.engine_clock_s.is_none_or(|clk| ts > clk) {
            self.engine_clock_s = Some(ts);
        }
    }

    fn signature_allowed(&self, sig: &UnitSignature) -> bool {
        self.allowed_signatures.is_empty() || self.allowed_signatures.contains(sig)
    }

    fn model_for_mut(&mut self, sig: &UnitSignature, now_s: f64) -> Option<&mut UnitModel> {
        if !self.signature_allowed(sig) {
            return None;
        }
        if self.models.get_live(sig, now_s).is_none() {
            let fresh = UnitModel::from_signature(sig);
            self.models.insert(sig.clone(), fresh, now_s);
        }
        self.models.get_mut(sig, now_s)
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
                if let Err(reason) = self.check_obs_timestamp(now_s) {
                    self.record_reject(reason);
                    return;
                }
                self.prune_expired(now_s);
                if self.edges.get_live(&key, now_s).is_none() {
                    self.edges.insert(
                        key.clone(),
                        EdgeTransferModel::cold_prior(key.transport, now_s),
                        now_s,
                    );
                }
                let updated = self
                    .edges
                    .get_mut(&key, now_s)
                    .is_some_and(|m| m.update(bytes, duration_s, now_s));
                if updated {
                    self.advance_obs_clock(now_s);
                    self.obs_ingested = self.obs_ingested.saturating_add(1);
                } else {
                    self.obs_dropped = self.obs_dropped.saturating_add(1);
                }
            }
        }
    }

    fn ingest_poll(&mut self, cur: PollSample) {
        if let Err(reason) = self.check_obs_timestamp(cur.ts) {
            self.record_reject(reason);
            return;
        }
        if cur.signature.validate().is_err() {
            self.record_reject(ObsRejectReason::InvalidSignature);
            return;
        }
        if !self.signature_allowed(&cur.signature) {
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        }
        if !cur.is_leader {
            self.record_reject(ObsRejectReason::NotLeader);
            return;
        }
        if cur.is_reserved
            || cur.is_draining
            || cur.is_borrowed
            || cur.is_sidecar
            || cur.boundary_straddling
        {
            self.windows.remove(&cur.instance_id);
            self.record_reject(ObsRejectReason::AttributionUnsafe);
            return;
        }

        let now_s = cur.ts;
        self.prune_expired(now_s);
        let id = cur.instance_id.clone();
        let Some(prev) = self.last_polls.get_live(&id, now_s).cloned() else {
            self.advance_obs_clock(now_s);
            self.last_polls.insert(id, cur, now_s);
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
                    ObsRejectReason::TenureChanged
                        | ObsRejectReason::ProcessRestart
                        | ObsRejectReason::SignatureChanged
                ) {
                    self.advance_obs_clock(now_s);
                    self.last_polls.insert(id, cur, now_s);
                }
                self.record_reject(reason);
                return;
            }
        };

        self.advance_obs_clock(now_s);
        self.last_polls.insert(id.clone(), cur.clone(), now_s);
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
            .get_live(&id, ts)
            .is_none_or(|(existing_key, _)| existing_key != &key);
        if reset_needed {
            self.windows
                .insert(id.clone(), (key.clone(), LinearWindowBuffer::new(sig, ts)), ts);
        }
        let flush_res = self
            .windows
            .get_mut(&id, ts)
            .map(|(_, buf)| buf.push_and_flush_if_ready(DEFAULT_WINDOW_S, &key, ts, dt_s, d_gen, d_pre, ctx_mean));
        match flush_res {
            Some(Ok(Some(win))) => {
                self.obs_ingested = self.obs_ingested.saturating_add(1);
                self.apply_windowed_sample(win);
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

    fn apply_windowed_sample(&mut self, win: model::WindowedSample) {
        let (checks, valid) = {
            let Some(model) = self.model_for_mut(&win.signature, win.ts) else {
                self.record_reject(ObsRejectReason::UnknownSignature);
                return;
            };
            let mut out = Vec::with_capacity(2);
            match win.phase {
                WindowPhase::PureDecode => {
                    if let Some(rate) = win.dec_rate_tps {
                        out.push(model.update_pure_decode(
                            win.ts,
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
                            win.ts,
                            &win.instance_id,
                            win.ctx_mean,
                            rate,
                        ));
                    }
                }
                WindowPhase::Mixed => {
                    if let (Some(dr), Some(pr)) = (win.dec_rate_tps, win.pre_rate_tps) {
                        let (dc, pc) =
                            model.update_mixed(win.ts, win.c_dec, win.ctx_mean, dr, pr);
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
            if chk.drift_triggered {
                self.drift_events = self.drift_events.saturating_add(1);
            }
            let c = match chk.phase {
                ObsPhase::PureDecode | ObsPhase::MixedDecode => win.c_dec,
                ObsPhase::PurePrefill | ObsPhase::MixedPrefill => win.c_pre,
            };
            let bkey = CalibrationBucketKey::from_obs(win.signature.clone(), chk.phase, c, win.ctx_mean);
            self.audit.record_pre_update(
                win.ts,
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
        if let Err(reason) = self.check_obs_timestamp(comp.ts) {
            self.record_reject(reason);
            return;
        }
        if comp.signature.validate().is_err() {
            self.record_reject(ObsRejectReason::InvalidSignature);
            return;
        }
        if !self.signature_allowed(&comp.signature) {
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        }
        self.prune_expired(comp.ts);
        let (uncached, t_pre_obs_s) = match validate_completion_obs(&comp) {
            Ok(v) => v,
            Err(reason) => {
                self.record_reject(reason);
                return;
            }
        };
        let Some((updated, valid)) = self
            .model_for_mut(&comp.signature, comp.ts)
            .map(|m| (m.update_t_p0(uncached, t_pre_obs_s, comp.ctx_tokens), m.is_valid()))
        else {
            self.record_reject(ObsRejectReason::UnknownSignature);
            return;
        };
        if updated {
            self.advance_obs_clock(comp.ts);
            self.obs_ingested = self.obs_ingested.saturating_add(1);
        } else {
            self.obs_dropped = self.obs_dropped.saturating_add(1);
        }
        if !valid {
            self.latch_fallback("model invariant violated after t_p0 update".to_string());
        }
    }

    fn register_partition_signatures(&mut self, current: &Partition, candidates: &[Partition]) {
        self.allowed_signatures.clear();
        for part in std::iter::once(current).chain(candidates.iter().take(MAX_CANDIDATES_PER_TICK)) {
            for g in &part.groups {
                if self.allowed_signatures.len() >= MAX_UNIT_SIGNATURES {
                    return;
                }
                if g.signature.validate().is_ok() {
                    self.allowed_signatures.insert(g.signature.clone());
                }
            }
        }
    }

    pub fn set_allowed_signatures(&mut self, sigs: impl IntoIterator<Item = UnitSignature>) {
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
        {
            self.latch_fallback("non-finite or invalid tick timing/config".to_string());
            return TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        if workload.snapshot_skew_s < 0.0 || workload.snapshot_skew_s > MAX_SNAPSHOT_SKEW_S {
            self.last_tick_s = None;
            self.bucket.reset();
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
            self.last_tick_s = None;
            self.bucket.reset();
            return TickOutcome {
                decision: TickDecision::NoOp,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        if self
            .engine_clock_s
            .is_some_and(|clk| workload.now_s < clk)
        {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }
        self.engine_clock_s = Some(workload.now_s);
        self.prune_expired(workload.now_s);
        self.prune_switch_history(workload.now_s);

        if workload.jobs.len() > MAX_SIM_JOBS {
            self.register_partition_signatures(&workload.current_partition, &workload.candidates);
            self.sim_overflow_drops = self.sim_overflow_drops.saturating_add(1);
            self.obs_dropped = self.obs_dropped.saturating_add(1);
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending(),
            };
        }

        // Duplicate or non-advancing timestamps never credit the leaky bucket.
        let dt_s = match self.last_tick_s {
            Some(prev) if workload.now_s <= prev => {
                return TickOutcome {
                    decision: TickDecision::KeepCurrent,
                    scores: Vec::new(),
                    tombstone_required: self.tombstone_pending(),
                };
            }
            Some(prev) => (workload.now_s - prev).clamp(0.1, 30.0),
            None => 1.0,
        };
        self.last_tick_s = Some(workload.now_s);

        let mut candidates: Vec<Partition> = Vec::with_capacity(
            workload
                .candidates
                .len()
                .saturating_add(1)
                .min(MAX_CANDIDATES_PER_TICK),
        );
        candidates.push(workload.current_partition.clone());
        for cand in &workload.candidates {
            if candidates.len() >= MAX_CANDIDATES_PER_TICK {
                break;
            }
            if cand.id == workload.current_partition.id {
                continue;
            }
            let topo_ok = cand
                .groups
                .iter()
                .all(|g| g.width < 2 || g.signature.topology == TopologyClass::FullMesh);
            if topo_ok {
                candidates.push(cand.clone());
            }
        }
        self.register_partition_signatures(&workload.current_partition, &candidates);

        let scored = score_candidates(
            &workload.current_partition,
            &candidates,
            &workload.jobs,
            self.config.horizon_s,
            &self.models,
            &self.edges,
            workload.routing_policy,
            &workload.transition,
            workload.partial_timeout_partition.as_ref(),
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
                return TickOutcome {
                    decision: TickDecision::KeepCurrent,
                    scores: Vec::new(),
                    tombstone_required: self.tombstone_pending(),
                };
            }
        }

        self.last_candidates = scored
            .iter()
            .map(|(p, sc)| CandidateScoreSummary {
                partition_id: p.id.clone(),
                leader_count: p.leader_count(),
                score: sc.clone(),
            })
            .collect();
        let out_scores: Vec<(String, ScoreBreakdown)> = scored
            .iter()
            .map(|(p, sc)| (p.id.clone(), sc.clone()))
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
            .iter()
            .filter(|(p, _)| {
                if p.id == workload.current_partition.id {
                    return true;
                }
                // Check drain_timeout backoff strictly against CURRENT groups being removed.
                !workload.current_partition.groups.iter().any(|cur_g| {
                    let removed = !p.groups.iter().any(|cg| cg.name == cur_g.name);
                    removed && self.backoff.is_backed_off(&cur_g.name, workload.now_s)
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
        self.last_switch_s = Some(workload.now_s);
        self.demand_switch_times.push_back(workload.now_s);
        if confirmed_dir == SwitchDirection::StepDown {
            let until = workload.now_s + workload.calm_s;
            self.calm_until_s = Some(if until.is_finite() { until } else { f64::INFINITY });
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

        TickOutcome {
            decision: TickDecision::Proposed(action),
            scores: out_scores,
            tombstone_required: self.tombstone_pending(),
        }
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
            last_candidates: self.last_candidates.clone(),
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
}

impl SolverEngine {
    pub fn new(config: SolverConfig) -> Result<Self, String> {
        let state = SolverState::new(config)?;
        let snap = Arc::new(state.build_snapshot());
        Ok(Self {
            state: Mutex::new(state),
            snapshot: RwLock::new(snap),
        })
    }

    /// Strict lock order: `state (Mutex)` -> `snapshot (RwLock write)`.
    /// Publishing while `state` is held prevents stale snapshots from overwriting newer ones.
    fn publish_snapshot_locked(&self, snap: SolverStatsSnapshot) {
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

    pub fn tick(&self, workload: &WorkloadSnapshot) -> TickOutcome {
        self.run_guarded("tick", |state| state.tick(workload))
            .unwrap_or(TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: true,
            })
    }

    pub fn set_allowed_signatures(&self, sigs: impl IntoIterator<Item = UnitSignature>) {
        let _ = self.run_guarded("set_allowed_signatures", |state| {
            state.set_allowed_signatures(sigs);
        });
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

    /// Return the pending tombstone generation if a delete still needs durable ack.
    pub fn pending_tombstone_gen(&self) -> Option<u64> {
        lock_unpoisoned(&self.state).pending_tombstone_gen()
    }

    /// Acknowledge durable persistence of tombstone deletes up to `acked_gen`.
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
}
