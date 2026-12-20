//! Pure, bounded, fail-closed live-calibrated throughput solver (Phase 0 core).
//!
//! Zero I/O, zero async calls, zero external dependencies beyond existing crate dependencies.

pub mod audit;
pub mod model;
pub mod policy;
pub mod prior;
pub mod signature;
pub mod sim;

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::solver::audit::{AuditLedger, CalibrationBucketKey, ObsPhase, PredictionMissEvent, SwitchAuditRecord};
use crate::solver::model::{
    derive_interval_obs, validate_completion_obs, CompletionObs, IntervalObs, LinearWindowBuffer,
    ObsRejectReason, PollSample, UnitModel, WindowKey, WindowPhase, DEFAULT_MIN_COVERAGE,
    DEFAULT_WINDOW_S,
};
use crate::solver::policy::{
    classify_direction, LeakyBucket, ReleaseBackoffState, SolverAction, SwitchDirection,
    WaiterSnapshot,
};
use crate::solver::signature::{
    BoundedLruMap, EdgeKey, EdgeTransferModel, UnitSignature, DEFAULT_TTL_S,
    MAX_CANDIDATES_PER_TICK, MAX_EDGE_MODELS, MAX_UNIT_SIGNATURES,
};
use crate::solver::sim::{
    score_candidates, Partition, RoutingPolicy, ScoreBreakdown, SimJob, TransitionParams,
};
use crate::util::lock_unpoisoned;

pub const MAX_SNAPSHOT_SKEW_S: f64 = 1.0;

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
    pub last_tick_s: Option<f64>,
    pub obs_ingested: u64,
    pub obs_dropped: u64,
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

/// Captured unlocked cluster workload snapshot fed into `SolverEngine::tick`.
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
    pub tombstone_pending: bool,
    pub solver_rev: u64,
    pub next_action_id: u64,
    pub last_tick_s: Option<f64>,
    pub last_switch_s: Option<f64>,
    pub calm_until_s: f64,
    pub models: BoundedLruMap<UnitSignature, UnitModel>,
    pub edges: BoundedLruMap<EdgeKey, EdgeTransferModel>,
    pub last_polls: BoundedLruMap<String, PollSample>,
    pub windows: BoundedLruMap<WindowKey, LinearWindowBuffer>,
    pub bucket: LeakyBucket,
    pub backoff: ReleaseBackoffState,
    pub audit: AuditLedger,
    pub obs_ingested: u64,
    pub obs_dropped: u64,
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
            tombstone_pending: false,
            solver_rev: 0,
            next_action_id: 1,
            last_tick_s: None,
            last_switch_s: None,
            calm_until_s: f64::NEG_INFINITY,
            models: BoundedLruMap::new(MAX_UNIT_SIGNATURES, DEFAULT_TTL_S),
            edges: BoundedLruMap::new(MAX_EDGE_MODELS, DEFAULT_TTL_S),
            last_polls: BoundedLruMap::new(MAX_UNIT_SIGNATURES, 60.0),
            windows: BoundedLruMap::new(MAX_UNIT_SIGNATURES, 60.0),
            bucket,
            backoff: ReleaseBackoffState::default(),
            audit: AuditLedger::new(),
            obs_ingested: 0,
            obs_dropped: 0,
            drift_events: 0,
            reject_counts: BTreeMap::new(),
            last_candidates: Vec::new(),
            last_action: None,
        })
    }

    pub fn latch_fallback(&mut self, reason: String) {
        if !self.fallback_latched {
            self.fallback_latched = true;
            self.fallback_reason = Some(reason);
            self.tombstone_pending = true;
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

    fn model_for_mut(&mut self, sig: &UnitSignature, now_s: f64) -> &mut UnitModel {
        if self.models.get(sig).is_none() {
            let fresh = UnitModel::from_signature(sig);
            self.models.insert(sig.clone(), fresh, now_s);
        }
        self.models.get_mut(sig, now_s).expect("model just inserted")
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
                if !now_s.is_finite() {
                    self.obs_dropped = self.obs_dropped.saturating_add(1);
                    return;
                }
                if self.edges.get(&key).is_none() {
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
                    self.obs_ingested = self.obs_ingested.saturating_add(1);
                } else {
                    self.obs_dropped = self.obs_dropped.saturating_add(1);
                }
            }
        }
    }

    fn ingest_poll(&mut self, cur: PollSample) {
        let now_s = cur.ts;
        let id = cur.instance_id.clone();
        let prev = self.last_polls.get(&id).cloned();
        self.last_polls.insert(id, cur.clone(), now_s);

        let Some(prev) = prev else {
            return;
        };
        let interval = match derive_interval_obs(&prev, &cur, DEFAULT_MIN_COVERAGE) {
            Ok(iv) => iv,
            Err(reason) => {
                self.record_reject(reason);
                return;
            }
        };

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
                    sig_hash: signature.sig_hash(),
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
                    sig_hash: signature.sig_hash(),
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
                    sig_hash: signature.sig_hash(),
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

        if self.windows.get(&key).is_none() {
            self.windows
                .insert(key.clone(), LinearWindowBuffer::new(sig, ts), ts);
        }
        let flushed = self
            .windows
            .get_mut(&key, ts)
            .and_then(|buf| buf.push_and_flush_if_ready(DEFAULT_WINDOW_S, &key, ts, dt_s, d_gen, d_pre, ctx_mean));
        self.obs_ingested = self.obs_ingested.saturating_add(1);

        let Some(win) = flushed else {
            return;
        };
        self.apply_windowed_sample(win);
    }

    fn apply_windowed_sample(&mut self, win: model::WindowedSample) {
        let sig_hash = win.signature.sig_hash();
        let (checks, valid) = {
            let model = self.model_for_mut(&win.signature, win.ts);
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
            if chk.drift_triggered {
                self.drift_events = self.drift_events.saturating_add(1);
            }
            let c = match chk.phase {
                ObsPhase::PureDecode | ObsPhase::MixedDecode => win.c_dec,
                ObsPhase::PurePrefill | ObsPhase::MixedPrefill => win.c_pre,
            };
            let bkey = CalibrationBucketKey::from_obs(sig_hash, chk.phase, c, win.ctx_mean);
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
        let (uncached, t_pre_obs_s) = match validate_completion_obs(&comp) {
            Ok(v) => v,
            Err(reason) => {
                self.record_reject(reason);
                return;
            }
        };
        let (updated, valid) = {
            let model = self.model_for_mut(&comp.signature, comp.ts);
            let ok = model.update_t_p0(uncached, t_pre_obs_s, comp.ctx_tokens);
            (ok, model.is_valid())
        };
        if updated {
            self.obs_ingested = self.obs_ingested.saturating_add(1);
        } else {
            self.obs_dropped = self.obs_dropped.saturating_add(1);
        }
        if !valid {
            self.latch_fallback("model invariant violated after t_p0 update".to_string());
        }
    }

    pub fn tick(&mut self, workload: &WorkloadSnapshot) -> TickOutcome {
        if self.fallback_latched {
            return TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending,
            };
        }
        if !workload.now_s.is_finite() || !workload.snapshot_skew_s.is_finite() {
            self.latch_fallback("non-finite tick timestamp or skew".to_string());
            return TickOutcome {
                decision: TickDecision::FallbackLegacy,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending,
            };
        }
        // Transient skew > 1.0 s skips the tick cleanly without latching fallback.
        if workload.snapshot_skew_s < 0.0 || workload.snapshot_skew_s > MAX_SNAPSHOT_SKEW_S {
            return TickOutcome {
                decision: TickDecision::NoOp,
                scores: Vec::new(),
                tombstone_required: self.tombstone_pending,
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
                tombstone_required: self.tombstone_pending,
            };
        }

        let dt_s = self
            .last_tick_s
            .map(|prev| (workload.now_s - prev).clamp(0.1, 30.0))
            .unwrap_or(1.0);
        self.last_tick_s = Some(workload.now_s);

        let mut candidates: Vec<Partition> = Vec::with_capacity(
            workload.candidates.len().saturating_add(1).min(MAX_CANDIDATES_PER_TICK),
        );
        candidates.push(workload.current_partition.clone());
        for cand in &workload.candidates {
            if candidates.len() >= MAX_CANDIDATES_PER_TICK {
                break;
            }
            if cand.id != workload.current_partition.id {
                candidates.push(cand.clone());
            }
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
            workload.partial_timeout_partition.as_ref(),
        );

        for (_, sc) in &scored {
            if !sc.total_s.is_finite() || !sc.adv.is_finite() || sc.adv > 1.0 + 1.0e-9 {
                self.latch_fallback("non-finite or out-of-range simulator score".to_string());
                return TickOutcome {
                    decision: TickDecision::FallbackLegacy,
                    scores: Vec::new(),
                    tombstone_required: self.tombstone_pending,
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
                tombstone_required: self.tombstone_pending,
            };
        }

        let cur_leaders = workload.current_partition.leader_count();
        let best = scored
            .iter()
            .filter(|(p, _)| {
                p.id == workload.current_partition.id
                    || !p
                        .groups
                        .iter()
                        .any(|g| self.backoff.is_backed_off(&g.name, workload.now_s))
            })
            .min_by(|a, b| {
                a.1.total_s
                    .total_cmp(&b.1.total_s)
                    .then_with(|| (a.0.id != workload.current_partition.id).cmp(&(b.0.id != workload.current_partition.id)))
                    .then_with(|| a.0.id.cmp(&b.0.id))
            });

        let Some((best_part, best_score)) = best else {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: out_scores,
                tombstone_required: self.tombstone_pending,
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
            .is_none_or(|last| workload.now_s - last >= self.config.min_dwell_s);
        let calm_ok = dir != SwitchDirection::StepUp || workload.now_s >= self.calm_until_s;

        let Some(confirmed_dir) = confirmed.filter(|_| dwell_ok && calm_ok) else {
            return TickOutcome {
                decision: TickDecision::KeepCurrent,
                scores: out_scores,
                tombstone_required: self.tombstone_pending,
            };
        };

        let id = self.next_action_id;
        self.next_action_id = self.next_action_id.saturating_add(1);
        self.solver_rev = self.solver_rev.saturating_add(1);
        self.last_switch_s = Some(workload.now_s);
        if confirmed_dir == SwitchDirection::StepDown {
            self.calm_until_s = workload.now_s + workload.calm_s.max(0.0);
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
            drain_ceiling_s: workload.down_drain_s.max(0.0) + workload.hold_s.max(0.0),
        };
        self.last_action = Some(action.clone());

        TickOutcome {
            decision: TickDecision::Proposed(action),
            scores: out_scores,
            tombstone_required: self.tombstone_pending,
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
            tombstone_pending: self.tombstone_pending,
            last_tick_s: self.last_tick_s,
            obs_ingested: self.obs_ingested,
            obs_dropped: self.obs_dropped,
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

    fn publish_snapshot(&self, snap: SolverStatsSnapshot) {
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
            (out, snap)
        }));
        match res {
            Ok((out, snap)) => {
                self.publish_snapshot(snap);
                Ok(out)
            }
            Err(_) => {
                let mut state = lock_unpoisoned(&self.state);
                state.latch_fallback(format!("panic inside SolverEngine::{op}"));
                let snap = state.build_snapshot();
                drop(state);
                self.publish_snapshot(snap);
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

    /// Consume the pending tombstone flag when an ordered DB delete has been queued.
    pub fn take_tombstone_pending(&self) -> bool {
        let mut state = lock_unpoisoned(&self.state);
        let pending = state.tombstone_pending;
        state.tombstone_pending = false;
        let snap = state.build_snapshot();
        drop(state);
        self.publish_snapshot(snap);
        pending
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
    fn catch_unwind_latches_permanent_fallback_and_tombstone() {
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
        assert!(engine.take_tombstone_pending());
        assert!(!engine.take_tombstone_pending());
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
