//! Observation validation contract, linear-space windowing, and 3-block Joseph-form EKF.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::solver::audit::{ObsPhase, R_OBS_FLOOR, SIGMA_FLOOR};
use crate::solver::prior::{build_prior, logit, L_REF_TOKENS};
use crate::solver::signature::{sanitize_solver_node_id, UnitSignature};

pub const MAX_INTERVAL_DT_S: f64 = 30.0;
pub const MAX_RATE_TPS: f64 = 1.0e6;
pub const MAX_CTX_TOKENS: f64 = 10.0e6;
pub const MAX_TTFT_MS: f64 = 3.6e6;
pub const MIN_TP0_UNCACHED_TOKENS: u64 = 256;
pub const DEFAULT_MIN_COVERAGE: f64 = 0.95;
pub const DEFAULT_WINDOW_S: f64 = 4.0;
pub const MIN_WINDOW_S: f64 = 3.0;
pub const MAX_WINDOW_S: f64 = 5.0;

pub const DEFAULT_LAMBDA: f64 = 0.985;
pub const MIN_LAMBDA: f64 = 0.97;
pub const MAX_LAMBDA: f64 = 0.995;
pub const HUBER_Z_CLIP: f64 = 3.5;
pub const TRUST_REGION_INF: f64 = 0.5;
pub const P_MIN_DIAG: f64 = 1.0e-4;
pub const DRIFT_CUSUM_K: f64 = 0.5;
pub const DRIFT_CUSUM_THRESHOLD: f64 = 8.0;
pub const DRIFT_BLEND_ALPHA: f64 = 0.35;
pub const DRIFT_COOLDOWN_S: f64 = 30.0;
pub const MAX_INSTANCE_RESIDUALS: usize = 16;
pub const DELTA_INST_BOUND: f64 = 1.5;

const LOG_R_D0_MIN: f64 = -std::f64::consts::LN_2; // ln(0.5)
const LOG_R_D0_MAX: f64 = 8.517_193_191_416_238; // ln(5000)
const LOG_SIGMA_EFF_MIN: f64 = -9.210_340_371_976_182; // ln(1e-4)
const LOG_SIGMA_EFF_MAX: f64 = 1.609_437_912_434_100_3; // ln(5.0)
const LOG_KAPPA_D_MIN: f64 = -11.512_925_464_970_229; // ln(1e-5)
const LOG_KAPPA_D_MAX: f64 = std::f64::consts::LN_2; // ln(2.0)

const LOG_R_P0_MIN: f64 = 0.0; // ln(1.0)
const LOG_R_P0_MAX: f64 = 11.512_925_464_970_229; // ln(100_000)
const LOG_BETA_P_MIN: f64 = -9.210_340_371_976_182; // ln(1e-4)
const LOG_BETA_P_MAX: f64 = 2.995_732_273_553_991; // ln(20.0)

pub const MIX_MIN: f64 = 0.01;
pub const MIX_MAX: f64 = 0.999;
const LOGIT_MIX_MIN: f64 = -4.595_119_850_134_59; // ln(0.01 / 0.99)
const LOGIT_MIX_MAX: f64 = 6.906_754_778_648_554; // ln(0.999 / 0.001)

const OBS_VAR_DECODE: f64 = 0.08 * 0.08;
const OBS_VAR_PREFILL: f64 = 0.12 * 0.12;
const OBS_VAR_MIX: f64 = 0.15 * 0.15;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SessionPhase {
    Decode,
    Prefill,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionPoll {
    pub router_id: Option<String>,
    pub phase: SessionPhase,
    pub generated_tokens: i64,
    pub prefill_done: Option<i64>,
    pub context_tokens: i64,
}

/// One 1 Hz sampler poll for a single backend/leader instance.
#[derive(Debug, Clone, PartialEq)]
pub struct PollSample {
    pub ts: f64,
    pub instance_id: String,
    pub tenure: u64,
    pub signature: UnitSignature,
    pub process_start_s: Option<f64>,
    pub prefill_tokens_total: Option<f64>,
    pub c_dec: u32,
    pub c_pre: u32,
    pub ctx_mean: f64,
    pub sessions: Vec<SessionPoll>,
    pub router_id_coverage_frac: f64,
    pub is_leader: bool,
    pub is_reserved: bool,
    pub is_draining: bool,
    pub is_borrowed: bool,
    pub is_sidecar: bool,
    pub boundary_straddling: bool,
}

/// Completed request row used solely for auxiliary `t_p0` estimation.
#[derive(Debug, Clone, PartialEq)]
pub struct CompletionObs {
    pub ts: f64,
    pub instance_id: String,
    pub tenure: u64,
    pub signature: UnitSignature,
    pub prompt_tokens: u64,
    pub cached_tokens: u64,
    pub prompt_tokens_incomplete: bool,
    pub finish_ok: bool,
    pub client_gone: bool,
    /// Post-admission TTFT (`ttft_ms` starts after admission and before peer fetch).
    pub ttft_ms: f64,
    pub fetch_ms: f64,
    /// Recorded for auditability; excluded from `t_p0` estimation.
    pub admission_hold_ms: f64,
    pub ctx_tokens: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ObsRejectReason {
    NotLeader,
    AttributionUnsafe,
    TenureChanged,
    SignatureChanged,
    InstanceMismatch,
    InvalidDt,
    ProcessRestart,
    LowRouterIdCoverage,
    MissingRouterId,
    DuplicateRouterId,
    CohortChanged,
    CohortCountMismatch,
    WindowSpanExceeded,
    StaleTimestamp,
    UnknownSignature,
    InvalidSignature,
    MissingPrefillCounter,
    CounterNonMonotonic,
    SubSecondPrefillVeto,
    ImpurePhase,
    MissingPrefillDone,
    NonFiniteOrAbsurd,
    InvertedCachedTokens,
    ClientGone,
    FinishError,
    PromptTokensIncomplete,
    TooFewUncachedTokens,
    InvalidTiming,
}

#[derive(Debug, Clone, PartialEq)]
pub enum IntervalObs {
    PureDecode {
        ts: f64,
        instance_id: String,
        signature: UnitSignature,
        dt_s: f64,
        d_gen_tok: u64,
        c_dec: u32,
        ctx_mean: f64,
    },
    PurePrefill {
        ts: f64,
        instance_id: String,
        signature: UnitSignature,
        dt_s: f64,
        d_pre_tok: u64,
        c_pre: u32,
        ctx_mean: f64,
    },
    Mixed {
        ts: f64,
        instance_id: String,
        signature: UnitSignature,
        dt_s: f64,
        d_gen_tok: u64,
        d_pre_tok: u64,
        c_dec: u32,
        c_pre: u32,
        ctx_mean: f64,
    },
}

fn attribution_clean(s: &PollSample) -> Result<(), ObsRejectReason> {
    if !s.is_leader {
        return Err(ObsRejectReason::NotLeader);
    }
    if s.is_reserved || s.is_draining || s.is_borrowed || s.is_sidecar || s.boundary_straddling {
        return Err(ObsRejectReason::AttributionUnsafe);
    }
    Ok(())
}

fn index_sessions(sessions: &[SessionPoll]) -> Result<BTreeMap<&str, &SessionPoll>, ObsRejectReason> {
    let mut map = BTreeMap::new();
    for s in sessions {
        let Some(rid) = s.router_id.as_deref().filter(|r| !r.is_empty()) else {
            return Err(ObsRejectReason::MissingRouterId);
        };
        if s.generated_tokens < 0 || s.context_tokens < 0 || s.prefill_done.is_some_and(|v| v < 0) {
            return Err(ObsRejectReason::NonFiniteOrAbsurd);
        }
        if map.insert(rid, s).is_some() {
            return Err(ObsRejectReason::DuplicateRouterId);
        }
    }
    Ok(map)
}

/// Validate a single poll's attribution, finiteness, coverage, `router_id`s, and phase counts.
pub fn validate_single_poll(s: &PollSample, min_coverage: f64) -> Result<(), ObsRejectReason> {
    attribution_clean(s)?;
    if !s.ts.is_finite()
        || !s.ctx_mean.is_finite()
        || !(0.0..=MAX_CTX_TOKENS).contains(&s.ctx_mean)
        || !s.router_id_coverage_frac.is_finite()
    {
        return Err(ObsRejectReason::NonFiniteOrAbsurd);
    }
    if s.router_id_coverage_frac < min_coverage {
        return Err(ObsRejectReason::LowRouterIdCoverage);
    }
    if let Some(p_pre) = s.prefill_tokens_total {
        if !p_pre.is_finite() || p_pre < 0.0 {
            return Err(ObsRejectReason::NonFiniteOrAbsurd);
        }
    }
    let map = index_sessions(&s.sessions)?;
    let mut dec_cnt = 0u32;
    let mut pre_cnt = 0u32;
    for sp in map.values() {
        match sp.phase {
            SessionPhase::Decode => dec_cnt = dec_cnt.saturating_add(1),
            SessionPhase::Prefill => pre_cnt = pre_cnt.saturating_add(1),
            SessionPhase::Other => {}
        }
    }
    if dec_cnt != s.c_dec || pre_cnt != s.c_pre {
        return Err(ObsRejectReason::CohortCountMismatch);
    }
    Ok(())
}

/// Derive a validated interval observation from two consecutive polls.
///
/// Enforces:
/// - leader-only, non-reserved/draining/borrowed/sidecar/boundary-straddling attribution
/// - present, matching `process_start_s`
/// - `PureDecode`: present monotonic `prefill_tokens_total` delta == 0 and `c_pre == 0` at both polls
/// - unchanged `router_id` cohort and phase across both polls (finishing streams drop instead of faking stalls)
/// - genuine zero-progress stalls over an unchanged cohort ARE retained
pub fn derive_interval_obs(
    prev: &PollSample,
    cur: &PollSample,
    min_coverage: f64,
) -> Result<IntervalObs, ObsRejectReason> {
    attribution_clean(prev)?;
    attribution_clean(cur)?;
    if prev.instance_id != cur.instance_id {
        return Err(ObsRejectReason::InstanceMismatch);
    }
    if prev.tenure != cur.tenure {
        return Err(ObsRejectReason::TenureChanged);
    }
    if prev.signature != cur.signature {
        return Err(ObsRejectReason::SignatureChanged);
    }
    if !prev.ts.is_finite() || !cur.ts.is_finite() {
        return Err(ObsRejectReason::InvalidDt);
    }
    let dt = cur.ts - prev.ts;
    if !dt.is_finite() || dt <= 0.0 || dt > MAX_INTERVAL_DT_S {
        return Err(ObsRejectReason::InvalidDt);
    }
    if !prev.ctx_mean.is_finite()
        || !cur.ctx_mean.is_finite()
        || prev.ctx_mean < 0.0
        || cur.ctx_mean < 0.0
        || prev.ctx_mean > MAX_CTX_TOKENS
        || cur.ctx_mean > MAX_CTX_TOKENS
    {
        return Err(ObsRejectReason::NonFiniteOrAbsurd);
    }
    match (prev.process_start_s, cur.process_start_s) {
        (Some(p), Some(c)) if p.is_finite() && c.is_finite() && p == c => {}
        _ => return Err(ObsRejectReason::ProcessRestart),
    }
    if !prev.router_id_coverage_frac.is_finite()
        || !cur.router_id_coverage_frac.is_finite()
        || prev.router_id_coverage_frac < min_coverage
        || cur.router_id_coverage_frac < min_coverage
    {
        return Err(ObsRejectReason::LowRouterIdCoverage);
    }

    let prev_map = index_sessions(&prev.sessions)?;
    let cur_map = index_sessions(&cur.sessions)?;
    if prev_map.len() != cur_map.len() {
        return Err(ObsRejectReason::CohortChanged);
    }
    let mut prev_dec = 0u32;
    let mut prev_pre = 0u32;
    let mut cur_dec = 0u32;
    let mut cur_pre = 0u32;
    for (rid, ps) in &prev_map {
        let Some(cs) = cur_map.get(rid) else {
            return Err(ObsRejectReason::CohortChanged);
        };
        if ps.phase != cs.phase {
            return Err(ObsRejectReason::CohortChanged);
        }
        match ps.phase {
            SessionPhase::Decode => prev_dec = prev_dec.saturating_add(1),
            SessionPhase::Prefill => prev_pre = prev_pre.saturating_add(1),
            SessionPhase::Other => {}
        }
        match cs.phase {
            SessionPhase::Decode => cur_dec = cur_dec.saturating_add(1),
            SessionPhase::Prefill => cur_pre = cur_pre.saturating_add(1),
            SessionPhase::Other => {}
        }
    }
    if prev_dec != prev.c_dec || prev_pre != prev.c_pre || prev.c_dec != cur.c_dec || prev.c_pre != cur.c_pre {
        return Err(ObsRejectReason::CohortCountMismatch);
    }

    let ctx_mean = 0.5 * (prev.ctx_mean + cur.ctx_mean);

    if prev.c_pre == 0 && cur.c_pre == 0 && prev.c_dec >= 1 && cur.c_dec == prev.c_dec {
        let (Some(p_pre), Some(c_pre)) = (prev.prefill_tokens_total, cur.prefill_tokens_total) else {
            return Err(ObsRejectReason::MissingPrefillCounter);
        };
        if !p_pre.is_finite() || !c_pre.is_finite() || p_pre < 0.0 || c_pre < 0.0 {
            return Err(ObsRejectReason::NonFiniteOrAbsurd);
        }
        if c_pre < p_pre {
            return Err(ObsRejectReason::CounterNonMonotonic);
        }
        if c_pre - p_pre > 0.0 {
            return Err(ObsRejectReason::SubSecondPrefillVeto);
        }
        let d_gen = sum_gen_deltas(&prev_map, &cur_map, dt)?;
        return Ok(IntervalObs::PureDecode {
            ts: cur.ts,
            instance_id: cur.instance_id.clone(),
            signature: cur.signature.clone(),
            dt_s: dt,
            d_gen_tok: d_gen,
            c_dec: cur.c_dec,
            ctx_mean,
        });
    }

    if prev.c_dec == 0 && cur.c_dec == 0 && prev.c_pre >= 1 && cur.c_pre == prev.c_pre {
        let d_pre = sum_pre_deltas(&prev_map, &cur_map, dt)?;
        return Ok(IntervalObs::PurePrefill {
            ts: cur.ts,
            instance_id: cur.instance_id.clone(),
            signature: cur.signature.clone(),
            dt_s: dt,
            d_pre_tok: d_pre,
            c_pre: cur.c_pre,
            ctx_mean,
        });
    }

    if prev.c_dec >= 1 && cur.c_dec >= 1 && prev.c_pre >= 1 && cur.c_pre >= 1 {
        if prev.c_dec != cur.c_dec || prev.c_pre != cur.c_pre {
            return Err(ObsRejectReason::CohortChanged);
        }
        let d_gen = sum_gen_deltas(&prev_map, &cur_map, dt)?;
        let d_pre = sum_pre_deltas(&prev_map, &cur_map, dt)?;
        return Ok(IntervalObs::Mixed {
            ts: cur.ts,
            instance_id: cur.instance_id.clone(),
            signature: cur.signature.clone(),
            dt_s: dt,
            d_gen_tok: d_gen,
            d_pre_tok: d_pre,
            c_dec: cur.c_dec,
            c_pre: cur.c_pre,
            ctx_mean,
        });
    }

    Err(ObsRejectReason::ImpurePhase)
}

fn sum_gen_deltas(
    prev: &BTreeMap<&str, &SessionPoll>,
    cur: &BTreeMap<&str, &SessionPoll>,
    dt: f64,
) -> Result<u64, ObsRejectReason> {
    let mut total: u64 = 0;
    for (rid, ps) in prev {
        if ps.phase != SessionPhase::Decode {
            continue;
        }
        let cs = cur[rid];
        let delta = cs
            .generated_tokens
            .checked_sub(ps.generated_tokens)
            .ok_or(ObsRejectReason::CounterNonMonotonic)?;
        if delta < 0 {
            return Err(ObsRejectReason::CounterNonMonotonic);
        }
        total = total
            .checked_add(delta as u64)
            .ok_or(ObsRejectReason::NonFiniteOrAbsurd)?;
    }
    if (total as f64) / dt > MAX_RATE_TPS {
        return Err(ObsRejectReason::NonFiniteOrAbsurd);
    }
    Ok(total)
}

fn sum_pre_deltas(
    prev: &BTreeMap<&str, &SessionPoll>,
    cur: &BTreeMap<&str, &SessionPoll>,
    dt: f64,
) -> Result<u64, ObsRejectReason> {
    let mut total: u64 = 0;
    let mut saw_prefill = false;
    for (rid, ps) in prev {
        if ps.phase != SessionPhase::Prefill {
            continue;
        }
        saw_prefill = true;
        let cs = cur[rid];
        let (Some(p_done), Some(c_done)) = (ps.prefill_done, cs.prefill_done) else {
            return Err(ObsRejectReason::MissingPrefillDone);
        };
        let delta = c_done
            .checked_sub(p_done)
            .ok_or(ObsRejectReason::CounterNonMonotonic)?;
        if delta < 0 {
            return Err(ObsRejectReason::CounterNonMonotonic);
        }
        total = total
            .checked_add(delta as u64)
            .ok_or(ObsRejectReason::NonFiniteOrAbsurd)?;
    }
    if !saw_prefill {
        return Err(ObsRejectReason::MissingPrefillDone);
    }
    if (total as f64) / dt > MAX_RATE_TPS {
        return Err(ObsRejectReason::NonFiniteOrAbsurd);
    }
    Ok(total)
}

/// Validate a completion observation and extract `(uncached_tokens, t_pre_obs_s)`.
///
/// Uses `checked_sub` so inverted `cached_tokens > prompt_tokens` is rejected instead of clamped.
/// `t_pre_obs_s` strictly uses `ttft_ms - fetch_ms` and ignores `admission_hold_ms`.
pub fn validate_completion_obs(obs: &CompletionObs) -> Result<(u64, f64), ObsRejectReason> {
    if obs.client_gone {
        return Err(ObsRejectReason::ClientGone);
    }
    if !obs.finish_ok {
        return Err(ObsRejectReason::FinishError);
    }
    if obs.prompt_tokens_incomplete {
        return Err(ObsRejectReason::PromptTokensIncomplete);
    }
    let uncached = obs
        .prompt_tokens
        .checked_sub(obs.cached_tokens)
        .ok_or(ObsRejectReason::InvertedCachedTokens)?;
    if uncached < MIN_TP0_UNCACHED_TOKENS {
        return Err(ObsRejectReason::TooFewUncachedTokens);
    }
    if !obs.ts.is_finite()
        || !obs.ttft_ms.is_finite()
        || !obs.fetch_ms.is_finite()
        || !obs.admission_hold_ms.is_finite()
        || !obs.ctx_tokens.is_finite()
        || obs.ctx_tokens < 0.0
        || obs.ctx_tokens > MAX_CTX_TOKENS
        || obs.ttft_ms < 0.0
        || obs.fetch_ms < 0.0
        || obs.ttft_ms > MAX_TTFT_MS
        || obs.fetch_ms > MAX_TTFT_MS
    {
        return Err(ObsRejectReason::NonFiniteOrAbsurd);
    }
    if obs.ttft_ms < obs.fetch_ms {
        return Err(ObsRejectReason::InvalidTiming);
    }
    let t_pre_obs_s = (obs.ttft_ms - obs.fetch_ms) / 1000.0;
    Ok((uncached, t_pre_obs_s))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WindowKey {
    pub instance_id: String,
    pub signature: UnitSignature,
    pub tenure: u64,
    pub process_start_bits: u64,
    pub is_mixed: bool,
    pub is_decode: bool,
    pub c_dec: u32,
    pub c_pre: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LinearWindowBuffer {
    pub dt_s: f64,
    pub gen_tok: u64,
    pub pre_tok: u64,
    pub ctx_dt_sum: f64,
    pub last_ts: f64,
    pub signature: UnitSignature,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowedSample {
    pub ts: f64,
    pub instance_id: String,
    pub signature: UnitSignature,
    pub phase: WindowPhase,
    pub dt_s: f64,
    pub c_dec: u32,
    pub c_pre: u32,
    pub ctx_mean: f64,
    pub dec_rate_tps: Option<f64>,
    pub pre_rate_tps: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowPhase {
    PureDecode,
    PurePrefill,
    Mixed,
}

impl LinearWindowBuffer {
    pub fn new(signature: UnitSignature, ts: f64) -> Self {
        Self {
            dt_s: 0.0,
            gen_tok: 0,
            pre_tok: 0,
            ctx_dt_sum: 0.0,
            last_ts: ts,
            signature,
        }
    }

    pub fn is_valid(&self) -> bool {
        self.dt_s.is_finite()
            && (0.0..=MAX_WINDOW_S).contains(&self.dt_s)
            && self.ctx_dt_sum.is_finite()
            && self.ctx_dt_sum >= 0.0
            && self.last_ts.is_finite()
            && self.signature.validate().is_ok()
    }

    pub fn reset(&mut self, ts: f64) {
        self.dt_s = 0.0;
        self.gen_tok = 0;
        self.pre_tok = 0;
        self.ctx_dt_sum = 0.0;
        self.last_ts = ts;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push_and_flush_if_ready(
        &mut self,
        window_target_s: f64,
        key: &WindowKey,
        ts: f64,
        dt_s: f64,
        d_gen: u64,
        d_pre: u64,
        ctx_mean: f64,
    ) -> Result<Option<WindowedSample>, ObsRejectReason> {
        let target = window_target_s.clamp(MIN_WINDOW_S, MAX_WINDOW_S);
        if !dt_s.is_finite() || dt_s <= 0.0 || dt_s > MAX_WINDOW_S {
            self.reset(ts);
            return Err(ObsRejectReason::WindowSpanExceeded);
        }
        if self.dt_s + dt_s > MAX_WINDOW_S + 1.0e-9 {
            self.reset(ts);
            return Err(ObsRejectReason::WindowSpanExceeded);
        }
        self.dt_s += dt_s;
        self.gen_tok = self.gen_tok.saturating_add(d_gen);
        self.pre_tok = self.pre_tok.saturating_add(d_pre);
        self.ctx_dt_sum += ctx_mean * dt_s;
        self.last_ts = ts;

        if self.dt_s + 1.0e-9 < target {
            return Ok(None);
        }
        let dt_total = self.dt_s;
        let ctx_avg = self.ctx_dt_sum / dt_total;
        let (phase, dec_rate_tps, pre_rate_tps) = if key.is_mixed {
            (
                WindowPhase::Mixed,
                Some(self.gen_tok as f64 / dt_total),
                Some(self.pre_tok as f64 / dt_total),
            )
        } else if key.is_decode {
            (WindowPhase::PureDecode, Some(self.gen_tok as f64 / dt_total), None)
        } else {
            (WindowPhase::PurePrefill, None, Some(self.pre_tok as f64 / dt_total))
        };
        let out = WindowedSample {
            ts,
            instance_id: key.instance_id.clone(),
            signature: self.signature.clone(),
            phase,
            dt_s: dt_total,
            c_dec: key.c_dec,
            c_pre: key.c_pre,
            ctx_mean: ctx_avg,
            dec_rate_tps,
            pre_rate_tps,
        };
        self.reset(ts);
        Ok(Some(out))
    }
}

/// Pre-update diagnostic returned alongside each EKF update so audit records never peek post-update.
#[derive(Debug, Clone, PartialEq)]
pub struct PreUpdateCheck {
    pub phase: ObsPhase,
    pub y_pred: f64,
    pub sigma_pred: f64,
    pub y_actual: f64,
    pub z_score: f64,
    pub ctx_extrapolation: bool,
    pub committed: bool,
    pub drift_triggered: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CusumState {
    pub pos: f64,
    pub neg: f64,
    pub last_drift_s: Option<f64>,
}

impl Default for CusumState {
    fn default() -> Self {
        Self {
            pos: 0.0,
            neg: 0.0,
            last_drift_s: None,
        }
    }
}

impl CusumState {
    fn observe(&mut self, z: f64, now_s: f64) -> bool {
        if !z.is_finite() || !now_s.is_finite() {
            return false;
        }
        self.pos = (self.pos + z - DRIFT_CUSUM_K).max(0.0);
        self.neg = (self.neg - z - DRIFT_CUSUM_K).max(0.0);
        if self.pos > DRIFT_CUSUM_THRESHOLD || self.neg > DRIFT_CUSUM_THRESHOLD {
            let cooled = self
                .last_drift_s
                .is_none_or(|last| now_s - last >= DRIFT_COOLDOWN_S);
            if cooled {
                self.pos = 0.0;
                self.neg = 0.0;
                self.last_drift_s = Some(now_s);
                return true;
            }
        }
        false
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EkfBlock<const N: usize> {
    pub theta: [f64; N],
    pub p: [[f64; N]; N],
    pub p_prior: [[f64; N]; N],
    pub low: [f64; N],
    pub high: [f64; N],
    pub cusum: CusumState,
    pub updates: u64,
    pub dropped_updates: u64,
    pub drift_events: u64,
}

#[derive(Serialize, Deserialize)]
struct EkfBlockWire {
    theta: Vec<f64>,
    p: Vec<Vec<f64>>,
    p_prior: Vec<Vec<f64>>,
    low: Vec<f64>,
    high: Vec<f64>,
    cusum: CusumState,
    updates: u64,
    dropped_updates: u64,
    drift_events: u64,
}

impl<const N: usize> Serialize for EkfBlock<N> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = EkfBlockWire {
            theta: self.theta.to_vec(),
            p: self.p.iter().map(|r| r.to_vec()).collect(),
            p_prior: self.p_prior.iter().map(|r| r.to_vec()).collect(),
            low: self.low.to_vec(),
            high: self.high.to_vec(),
            cusum: self.cusum.clone(),
            updates: self.updates,
            dropped_updates: self.dropped_updates,
            drift_events: self.drift_events,
        };
        wire.serialize(serializer)
    }
}

impl<'de, const N: usize> Deserialize<'de> for EkfBlock<N> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = EkfBlockWire::deserialize(deserializer)?;
        let to_vec = |v: Vec<f64>, name: &str| -> Result<[f64; N], D::Error> {
            v.try_into()
                .map_err(|_| serde::de::Error::custom(format!("{name} length mismatch, expected {N}")))
        };
        let to_mat = |m: Vec<Vec<f64>>, name: &str| -> Result<[[f64; N]; N], D::Error> {
            if m.len() != N {
                return Err(serde::de::Error::custom(format!("{name} row count mismatch, expected {N}")));
            }
            let mut out = [[0.0; N]; N];
            for (i, row) in m.into_iter().enumerate() {
                out[i] = row
                    .try_into()
                    .map_err(|_| serde::de::Error::custom(format!("{name} col count mismatch, expected {N}")))?;
            }
            Ok(out)
        };
        Ok(Self {
            theta: to_vec(wire.theta, "theta")?,
            p: to_mat(wire.p, "p")?,
            p_prior: to_mat(wire.p_prior, "p_prior")?,
            low: to_vec(wire.low, "low")?,
            high: to_vec(wire.high, "high")?,
            cusum: wire.cusum,
            updates: wire.updates,
            dropped_updates: wire.dropped_updates,
            drift_events: wire.drift_events,
        })
    }
}

impl<const N: usize> EkfBlock<N> {
    pub fn from_prior(theta: [f64; N], diag_var: [f64; N], low: [f64; N], high: [f64; N]) -> Self {
        let mut p = [[0.0; N]; N];
        let mut clamped = [0.0; N];
        for i in 0..N {
            clamped[i] = theta[i].clamp(low[i], high[i]);
            p[i][i] = diag_var[i].max(P_MIN_DIAG);
        }
        Self {
            theta: clamped,
            p,
            p_prior: p,
            low,
            high,
            cusum: CusumState::default(),
            updates: 0,
            dropped_updates: 0,
            drift_events: 0,
        }
    }

    pub fn is_valid(&self) -> bool {
        for i in 0..N {
            if !self.theta[i].is_finite() || self.theta[i] < self.low[i] || self.theta[i] > self.high[i] {
                return false;
            }
            if self.p[i][i] < P_MIN_DIAG - 1.0e-12 || self.p[i][i] > self.p_prior[i][i] + 1.0e-9 {
                return false;
            }
        }
        is_spd(&self.p) && is_spd(&self.p_prior) && is_psd(&sub_mat(&self.p_prior, &self.p))
    }

    pub fn variance_along(&self, h: &[f64; N]) -> f64 {
        let v = quad_form(&self.p, h);
        if v.is_finite() && v >= 0.0 {
            v
        } else {
            0.0
        }
    }

    /// PSD-preserving convex blend toward `p_prior` (`alpha in (0, 1]`).
    pub fn blend_toward_prior(&mut self, alpha: f64) {
        let a = alpha.clamp(0.0, 1.0);
        if a <= 0.0 {
            return;
        }
        let mut blended = [[0.0; N]; N];
        for (i, row) in blended.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                *cell = (1.0 - a) * self.p[i][j] + a * self.p_prior[i][j];
            }
        }
        symmetrize(&mut blended);
        if bound_cov_preserving_spd(&mut blended, &self.p_prior) {
            self.p = blended;
        }
    }

    /// One damped Joseph-form scalar EKF update with directional forgetting, Huberization,
    /// trust region, SPD congruence ceiling + diagonal floor, and atomic commit-or-drop.
    #[allow(clippy::too_many_arguments)]
    fn update_scalar(
        &mut self,
        now_s: f64,
        ln_y_pred: f64,
        ln_y_actual: f64,
        h: &[f64; N],
        r_obs: f64,
        lambda: f64,
    ) -> (f64, f64, bool, bool) {
        let lam = lambda.clamp(MIN_LAMBDA, MAX_LAMBDA);
        if !ln_y_pred.is_finite()
            || !ln_y_actual.is_finite()
            || !r_obs.is_finite()
            || r_obs <= 0.0
            || h.iter().any(|v| !v.is_finite())
        {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
            return (SIGMA_FLOOR, 0.0, false, false);
        }

        let mut p_pred = self.p;
        let inv_sqrt_lam = 1.0 / lam.sqrt();
        let mut scale_f = [1.0; N];
        for i in 0..N {
            if h[i].abs() > 1.0e-6 {
                scale_f[i] = inv_sqrt_lam;
            }
        }
        for i in 0..N {
            for j in 0..N {
                p_pred[i][j] *= scale_f[i] * scale_f[j];
            }
        }
        symmetrize(&mut p_pred);
        if !bound_cov_preserving_spd(&mut p_pred, &self.p_prior) {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
            return (SIGMA_FLOOR, 0.0, false, false);
        }

        let mut ph = [0.0; N];
        for i in 0..N {
            let mut acc = 0.0;
            for j in 0..N {
                acc += p_pred[i][j] * h[j];
            }
            ph[i] = acc;
        }
        let hph: f64 = h.iter().zip(ph.iter()).map(|(a, b)| a * b).sum();
        let s_var = hph + r_obs;
        if !s_var.is_finite() || s_var <= 0.0 {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
            return (SIGMA_FLOOR, 0.0, false, false);
        }

        let sigma_pred = s_var.sqrt().max(SIGMA_FLOOR);
        let innov = ln_y_actual - ln_y_pred;
        let z = innov / sigma_pred;
        if !z.is_finite() {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
            return (sigma_pred, 0.0, false, false);
        }

        let z_h = z.clamp(-HUBER_Z_CLIP, HUBER_Z_CLIP);
        let huber_ratio = if z.abs() > 1.0e-12 { z_h / z } else { 1.0 };
        let innov_h = z_h * sigma_pred;

        let mut k_gain = [0.0; N];
        let mut d_theta = [0.0; N];
        let mut max_step = 0.0_f64;
        for i in 0..N {
            k_gain[i] = ph[i] / s_var;
            d_theta[i] = k_gain[i] * innov_h;
            if !k_gain[i].is_finite() || !d_theta[i].is_finite() {
                self.dropped_updates = self.dropped_updates.saturating_add(1);
                return (sigma_pred, z, false, false);
            }
            max_step = max_step.max(d_theta[i].abs());
        }

        let tr_scale = if max_step > TRUST_REGION_INF {
            TRUST_REGION_INF / max_step
        } else {
            1.0
        };
        let eff_scale = (tr_scale * huber_ratio).clamp(0.0, 1.0);

        let mut theta_new = [0.0; N];
        let mut k_eff = [0.0; N];
        for i in 0..N {
            theta_new[i] = (self.theta[i] + d_theta[i] * tr_scale).clamp(self.low[i], self.high[i]);
            k_eff[i] = k_gain[i] * eff_scale;
            if !theta_new[i].is_finite() || !k_eff[i].is_finite() {
                self.dropped_updates = self.dropped_updates.saturating_add(1);
                return (sigma_pred, z, false, false);
            }
        }

        let mut i_kh = [[0.0; N]; N];
        for i in 0..N {
            for j in 0..N {
                i_kh[i][j] = (if i == j { 1.0 } else { 0.0 }) - k_eff[i] * h[j];
            }
        }
        let mut tmp = [[0.0; N]; N];
        for i in 0..N {
            for j in 0..N {
                let mut acc = 0.0;
                for m in 0..N {
                    acc += i_kh[i][m] * p_pred[m][j];
                }
                tmp[i][j] = acc;
            }
        }
        let mut p_new = [[0.0; N]; N];
        for i in 0..N {
            for j in 0..N {
                let mut acc = k_eff[i] * r_obs * k_eff[j];
                for m in 0..N {
                    acc += tmp[i][m] * i_kh[j][m];
                }
                p_new[i][j] = acc;
            }
        }
        symmetrize(&mut p_new);
        if !bound_cov_preserving_spd(&mut p_new, &self.p_prior) {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
            return (sigma_pred, z, false, false);
        }

        self.theta = theta_new;
        self.p = p_new;
        self.updates = self.updates.saturating_add(1);

        let drift = self.cusum.observe(z, now_s);
        if drift {
            self.drift_events = self.drift_events.saturating_add(1);
            self.blend_toward_prior(DRIFT_BLEND_ALPHA);
        }
        (sigma_pred, z, true, drift)
    }
}

fn symmetrize<const N: usize>(m: &mut [[f64; N]; N]) {
    let mut i = 0;
    while i < N {
        let mut j = i + 1;
        while j < N {
            let avg = 0.5 * (m[i][j] + m[j][i]);
            m[i][j] = avg;
            m[j][i] = avg;
            j += 1;
        }
        i += 1;
    }
}

fn quad_form<const N: usize>(m: &[[f64; N]; N], x: &[f64; N]) -> f64 {
    let mut acc = 0.0;
    for i in 0..N {
        for j in 0..N {
            acc += x[i] * m[i][j] * x[j];
        }
    }
    acc
}

/// Strictly positive-definite check via Cholesky factorization.
pub fn is_spd<const N: usize>(m: &[[f64; N]; N]) -> bool {
    let mut l = [[0.0_f64; N]; N];
    for i in 0..N {
        for j in 0..=i {
            let entry = m[i][j];
            if !entry.is_finite() || (entry - m[j][i]).abs() > 1.0e-7 {
                return false;
            }
            let mut sum = entry;
            for (lk, ljk) in l[i].iter().zip(l[j].iter()).take(j) {
                sum -= lk * ljk;
            }
            if i == j {
                if !sum.is_finite() || sum <= 1.0e-12 {
                    return false;
                }
                l[i][j] = sum.sqrt();
            } else {
                l[i][j] = sum / l[j][j];
                if !l[i][j].is_finite() {
                    return false;
                }
            }
        }
    }
    true
}

fn sub_mat<const N: usize>(a: &[[f64; N]; N], b: &[[f64; N]; N]) -> [[f64; N]; N] {
    let mut out = [[0.0; N]; N];
    for (i, row) in out.iter_mut().enumerate() {
        for (j, cell) in row.iter_mut().enumerate() {
            *cell = a[i][j] - b[i][j];
        }
    }
    out
}

/// Positive-semidefinite check (symmetric with eigenvalues >= -1e-10) via Cholesky on `m + 1e-10 I`.
pub fn is_psd<const N: usize>(m: &[[f64; N]; N]) -> bool {
    let mut shifted = *m;
    for (i, row) in shifted.iter_mut().enumerate() {
        row[i] += 1.0e-10;
    }
    is_spd(&shifted)
}

/// Enforce `P_MIN_DIAG <= P[i][i] <= P_prior[i][i]`, strict SPD `P > 0`, AND full Loewner
/// PSD bound `P_prior - P >= 0` by damping off-diagonals when needed.
fn bound_cov_preserving_spd<const N: usize>(p: &mut [[f64; N]; N], p_prior: &[[f64; N]; N]) -> bool {
    for row in p.iter() {
        if row.iter().any(|v| !v.is_finite()) {
            return false;
        }
    }
    if !is_spd(p) {
        return false;
    }
    let mut d = [1.0_f64; N];
    for i in 0..N {
        let diag = p[i][i];
        let ceil = p_prior[i][i].max(P_MIN_DIAG);
        if diag > ceil {
            d[i] = (ceil / diag).sqrt();
        }
    }
    for i in 0..N {
        for j in 0..N {
            p[i][j] *= d[i] * d[j];
        }
    }
    for (i, row) in p.iter_mut().enumerate() {
        if row[i] < P_MIN_DIAG {
            row[i] = P_MIN_DIAG;
        }
    }
    symmetrize(p);
    if !is_spd(p) {
        return false;
    }
    if is_psd(&sub_mat(p_prior, p)) {
        return true;
    }
    let mut lo = 0.0_f64;
    let mut hi = 1.0_f64;
    let mut best = [[0.0; N]; N];
    for (i, row) in best.iter_mut().enumerate() {
        row[i] = p[i][i].min(p_prior[i][i]);
    }
    for _ in 0..28 {
        let mid = 0.5 * (lo + hi);
        let mut cand = *p;
        for (i, row) in cand.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                if i != j {
                    *cell *= mid;
                }
            }
        }
        if is_spd(&cand) && is_psd(&sub_mat(p_prior, &cand)) {
            best = cand;
            lo = mid;
        } else {
            hi = mid;
        }
    }
    *p = best;
    is_spd(p) && is_psd(&sub_mat(p_prior, p))
}

pub fn sigmoid(x: f64) -> f64 {
    if x >= 0.0 {
        let z = (-x).exp();
        1.0 / (1.0 + z)
    } else {
        let z = x.exp();
        z / (1.0 + z)
    }
}

/// Empirical decoupled 3-block throughput model for one `UnitSignature`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnitModel {
    pub decode: EkfBlock<3>,
    pub prefill: EkfBlock<2>,
    pub mixed: EkfBlock<2>,
    /// Auxiliary residual prompt startup latency (seconds), outside the 7 curve params.
    pub t_p0_s: f64,
    pub t_p0_updates: u64,
    /// Auxiliary per-instance L2-shrunk log residual (outside the 7 curve params).
    pub delta_inst: BTreeMap<String, f64>,
    pub max_trained_ctx_tokens: f64,
    pub lambda: f64,
}

impl UnitModel {
    pub fn from_signature(sig: &UnitSignature) -> Self {
        let prior = build_prior(sig);
        Self {
            decode: EkfBlock::from_prior(
                prior.theta_d,
                prior.var_d,
                [LOG_R_D0_MIN, LOG_SIGMA_EFF_MIN, LOG_KAPPA_D_MIN],
                [LOG_R_D0_MAX, LOG_SIGMA_EFF_MAX, LOG_KAPPA_D_MAX],
            ),
            prefill: EkfBlock::from_prior(
                prior.theta_p,
                prior.var_p,
                [LOG_R_P0_MIN, LOG_BETA_P_MIN],
                [LOG_R_P0_MAX, LOG_BETA_P_MAX],
            ),
            mixed: EkfBlock::from_prior(
                prior.theta_m,
                prior.var_m,
                [LOGIT_MIX_MIN, LOGIT_MIX_MIN],
                [LOGIT_MIX_MAX, LOGIT_MIX_MAX],
            ),
            t_p0_s: prior.t_p0_s,
            t_p0_updates: 0,
            delta_inst: BTreeMap::new(),
            max_trained_ctx_tokens: 0.0,
            lambda: DEFAULT_LAMBDA,
        }
    }

    /// Construct a model directly from explicit curve parameters (useful in simulation/tests).
    #[allow(clippy::too_many_arguments)]
    pub fn from_params(
        r_d0: f64,
        sigma_eff: f64,
        kappa_d: f64,
        r_p0: f64,
        beta_p: f64,
        psi_pd: f64,
        phi_dp: f64,
        t_p0_s: f64,
    ) -> Self {
        Self {
            decode: EkfBlock::from_prior(
                [r_d0.max(0.5).ln(), sigma_eff.max(1e-4).ln(), kappa_d.max(1e-5).ln()],
                [0.81, 0.7225, 0.7225],
                [LOG_R_D0_MIN, LOG_SIGMA_EFF_MIN, LOG_KAPPA_D_MIN],
                [LOG_R_D0_MAX, LOG_SIGMA_EFF_MAX, LOG_KAPPA_D_MAX],
            ),
            prefill: EkfBlock::from_prior(
                [r_p0.max(1.0).ln(), beta_p.max(1e-4).ln()],
                [0.81, 0.7225],
                [LOG_R_P0_MIN, LOG_BETA_P_MIN],
                [LOG_R_P0_MAX, LOG_BETA_P_MAX],
            ),
            mixed: EkfBlock::from_prior(
                [logit(psi_pd), logit(phi_dp)],
                [1.0, 1.0],
                [LOGIT_MIX_MIN, LOGIT_MIX_MIN],
                [LOGIT_MIX_MAX, LOGIT_MIX_MAX],
            ),
            t_p0_s: t_p0_s.clamp(0.0, 60.0),
            t_p0_updates: 0,
            delta_inst: BTreeMap::new(),
            max_trained_ctx_tokens: L_REF_TOKENS,
            lambda: DEFAULT_LAMBDA,
        }
    }

    pub fn is_valid(&self) -> bool {
        self.decode.is_valid()
            && self.prefill.is_valid()
            && self.mixed.is_valid()
            && self.lambda.is_finite()
            && (MIN_LAMBDA..=MAX_LAMBDA).contains(&self.lambda)
            && self.t_p0_s.is_finite()
            && (0.0..=60.0).contains(&self.t_p0_s)
            && self.delta_inst.len() <= MAX_INSTANCE_RESIDUALS
            && self
                .delta_inst
                .values()
                .all(|&v| v.is_finite() && v.abs() <= DELTA_INST_BOUND)
            && self.max_trained_ctx_tokens.is_finite()
            && self.max_trained_ctx_tokens >= 0.0
    }

    /// Re-verify a deserialized model against its canonical hardware prior and box bounds.
    pub fn validate_against_prior(&self, sig: &UnitSignature) -> bool {
        if sig.validate().is_err() || !self.is_valid() {
            return false;
        }
        let expected = Self::from_signature(sig);
        let check_bounds = |actual_lo: &[f64], actual_hi: &[f64], exp_lo: &[f64], exp_hi: &[f64]| {
            actual_lo == exp_lo && actual_hi == exp_hi
        };
        let check_prior = |a: &[f64], b: &[f64]| {
            a.iter().zip(b.iter()).all(|(x, y)| (x - y).abs() <= 1.0e-9)
        };
        check_bounds(&self.decode.low, &self.decode.high, &expected.decode.low, &expected.decode.high)
            && check_bounds(&self.prefill.low, &self.prefill.high, &expected.prefill.low, &expected.prefill.high)
            && check_bounds(&self.mixed.low, &self.mixed.high, &expected.mixed.low, &expected.mixed.high)
            && (0..3).all(|i| check_prior(&self.decode.p_prior[i], &expected.decode.p_prior[i]))
            && (0..2).all(|i| check_prior(&self.prefill.p_prior[i], &expected.prefill.p_prior[i]))
            && (0..2).all(|i| check_prior(&self.mixed.p_prior[i], &expected.mixed.p_prior[i]))
    }

    pub fn age_inflate(&mut self, elapsed_s: f64) {
        if !elapsed_s.is_finite() || elapsed_s <= 0.0 {
            return;
        }
        let alpha = (elapsed_s / (7.0 * 86_400.0)).clamp(0.0, 1.0);
        self.decode.blend_toward_prior(alpha);
        self.prefill.blend_toward_prior(alpha);
        self.mixed.blend_toward_prior(alpha);
    }

    pub fn psi_pd(&self) -> f64 {
        sigmoid(self.mixed.theta[0]).clamp(MIX_MIN, MIX_MAX)
    }

    pub fn phi_dp(&self) -> f64 {
        sigmoid(self.mixed.theta[1]).clamp(MIX_MIN, MIX_MAX)
    }

    fn decode_ln_and_jac(&self, c_dec: u32) -> (f64, [f64; 3]) {
        let c = c_dec.max(1) as f64;
        let x = c - 1.0;
        let s = self.decode.theta[1].exp();
        let k = self.decode.theta[2].exp();
        let denom = (1.0 + s * x + k * c * x).max(1.0e-9);
        let ln_r = self.decode.theta[0] + c.ln() - denom.ln();
        let h = [1.0, -(s * x) / denom, -(k * c * x) / denom];
        (ln_r, h)
    }

    fn prefill_ln_and_jac(&self, ctx_tokens: f64) -> (f64, [f64; 2]) {
        let u = ctx_tokens.max(0.0) / L_REF_TOKENS;
        let b = self.prefill.theta[1].exp();
        let denom = (1.0 + b * u).max(1.0e-9);
        let ln_r = self.prefill.theta[0] - denom.ln();
        let h = [1.0, -(b * u) / denom];
        (ln_r, h)
    }

    fn inst_mult(&self, instance_id: Option<&str>) -> f64 {
        let delta = instance_id
            .and_then(|id| self.delta_inst.get(id))
            .copied()
            .unwrap_or(0.0)
            .clamp(-DELTA_INST_BOUND, DELTA_INST_BOUND);
        delta.exp()
    }

    pub fn predict_decode_tps(&self, c_dec: u32, mixed: bool, instance_id: Option<&str>) -> f64 {
        if c_dec == 0 {
            return 0.0;
        }
        let (ln_r, _) = self.decode_ln_and_jac(c_dec);
        let mix = if mixed { self.psi_pd() } else { 1.0 };
        (ln_r.exp() * mix * self.inst_mult(instance_id)).max(R_OBS_FLOOR)
    }

    pub fn predict_prefill_tps(
        &self,
        ctx_tokens: f64,
        mixed: bool,
        instance_id: Option<&str>,
    ) -> f64 {
        let (ln_r, _) = self.prefill_ln_and_jac(ctx_tokens);
        let mix = if mixed { self.phi_dp() } else { 1.0 };
        (ln_r.exp() * mix * self.inst_mult(instance_id)).max(R_OBS_FLOOR)
    }

    fn is_ctx_extrapolation(&self, ctx_tokens: f64) -> bool {
        self.max_trained_ctx_tokens > 0.0 && ctx_tokens > 2.0 * self.max_trained_ctx_tokens
    }

    fn update_delta_inst(&mut self, instance_id: &str, residual: f64) {
        if !residual.is_finite() {
            return;
        }
        let clean = sanitize_solver_node_id(instance_id);
        if !self.delta_inst.contains_key(&clean) && self.delta_inst.len() >= MAX_INSTANCE_RESIDUALS {
            if let Some(victim) = self
                .delta_inst
                .iter()
                .min_by(|a, b| a.1.abs().total_cmp(&b.1.abs()))
                .map(|(k, _)| k.clone())
            {
                self.delta_inst.remove(&victim);
            }
        }
        let cur = self.delta_inst.get(&clean).copied().unwrap_or(0.0);
        let next = (0.95 * cur + 0.1 * residual.clamp(-DELTA_INST_BOUND, DELTA_INST_BOUND))
            .clamp(-DELTA_INST_BOUND, DELTA_INST_BOUND);
        self.delta_inst.insert(clean, next);
    }

    pub fn update_pure_decode(
        &mut self,
        now_s: f64,
        instance_id: &str,
        c_dec: u32,
        ctx_tokens: f64,
        rate_tps: f64,
    ) -> PreUpdateCheck {
        let (ln_pred, h) = self.decode_ln_and_jac(c_dec);
        let y_pred = ln_pred.exp().max(R_OBS_FLOOR);
        if !now_s.is_finite()
            || c_dec == 0
            || !rate_tps.is_finite()
            || !(0.0..=MAX_RATE_TPS).contains(&rate_tps)
            || !ctx_tokens.is_finite()
            || !(0.0..=MAX_CTX_TOKENS).contains(&ctx_tokens)
        {
            self.decode.dropped_updates = self.decode.dropped_updates.saturating_add(1);
            return PreUpdateCheck {
                phase: ObsPhase::PureDecode,
                y_pred,
                sigma_pred: SIGMA_FLOOR,
                y_actual: rate_tps,
                z_score: 0.0,
                ctx_extrapolation: false,
                committed: false,
                drift_triggered: false,
            };
        }
        let y_act = rate_tps.max(R_OBS_FLOOR);
        let ln_act = y_act.ln();
        let ctx_extrap = self.is_ctx_extrapolation(ctx_tokens);
        let (sigma_pred, z, committed, drift) =
            self.decode
                .update_scalar(now_s, ln_pred, ln_act, &h, OBS_VAR_DECODE, self.lambda);
        if committed {
            self.update_delta_inst(instance_id, ln_act - ln_pred);
        }
        PreUpdateCheck {
            phase: ObsPhase::PureDecode,
            y_pred,
            sigma_pred,
            y_actual: rate_tps.max(0.0),
            z_score: z,
            ctx_extrapolation: ctx_extrap,
            committed,
            drift_triggered: drift,
        }
    }

    pub fn update_pure_prefill(
        &mut self,
        now_s: f64,
        instance_id: &str,
        ctx_tokens: f64,
        rate_tps: f64,
    ) -> PreUpdateCheck {
        let (ln_pred, h) = self.prefill_ln_and_jac(ctx_tokens);
        let y_pred = ln_pred.exp().max(R_OBS_FLOOR);
        if !now_s.is_finite()
            || !rate_tps.is_finite()
            || !(0.0..=MAX_RATE_TPS).contains(&rate_tps)
            || !ctx_tokens.is_finite()
            || !(0.0..=MAX_CTX_TOKENS).contains(&ctx_tokens)
        {
            self.prefill.dropped_updates = self.prefill.dropped_updates.saturating_add(1);
            return PreUpdateCheck {
                phase: ObsPhase::PurePrefill,
                y_pred,
                sigma_pred: SIGMA_FLOOR,
                y_actual: rate_tps,
                z_score: 0.0,
                ctx_extrapolation: false,
                committed: false,
                drift_triggered: false,
            };
        }
        let y_act = rate_tps.max(R_OBS_FLOOR);
        let ln_act = y_act.ln();
        let ctx_extrap = self.is_ctx_extrapolation(ctx_tokens);
        let (sigma_pred, z, committed, drift) =
            self.prefill
                .update_scalar(now_s, ln_pred, ln_act, &h, OBS_VAR_PREFILL, self.lambda);
        if committed {
            if ctx_tokens > self.max_trained_ctx_tokens {
                self.max_trained_ctx_tokens = ctx_tokens;
            }
            self.update_delta_inst(instance_id, ln_act - ln_pred);
        }
        PreUpdateCheck {
            phase: ObsPhase::PurePrefill,
            y_pred,
            sigma_pred,
            y_actual: rate_tps.max(0.0),
            z_score: z,
            ctx_extrapolation: ctx_extrap,
            committed,
            drift_triggered: drift,
        }
    }

    pub fn update_mixed(
        &mut self,
        now_s: f64,
        c_dec: u32,
        ctx_tokens: f64,
        dec_rate_tps: f64,
        pre_rate_tps: f64,
    ) -> (PreUpdateCheck, PreUpdateCheck) {
        let (ln_d_base, _) = self.decode_ln_and_jac(c_dec);
        let psi = self.psi_pd();
        let ln_d_pred = ln_d_base + psi.ln();
        let valid_ctx = now_s.is_finite() && ctx_tokens.is_finite() && (0.0..=MAX_CTX_TOKENS).contains(&ctx_tokens);
        let d_check = if valid_ctx && dec_rate_tps.is_finite() && (0.0..=MAX_RATE_TPS).contains(&dec_rate_tps) {
            let h_d = [1.0 - psi, 0.0];
            let y_act = dec_rate_tps.max(R_OBS_FLOOR);
            let (sigma, z, committed, drift) = self.mixed.update_scalar(
                now_s,
                ln_d_pred,
                y_act.ln(),
                &h_d,
                OBS_VAR_MIX,
                self.lambda,
            );
            PreUpdateCheck {
                phase: ObsPhase::MixedDecode,
                y_pred: ln_d_pred.exp().max(R_OBS_FLOOR),
                sigma_pred: sigma,
                y_actual: dec_rate_tps.max(0.0),
                z_score: z,
                ctx_extrapolation: self.is_ctx_extrapolation(ctx_tokens),
                committed,
                drift_triggered: drift,
            }
        } else {
            self.mixed.dropped_updates = self.mixed.dropped_updates.saturating_add(1);
            PreUpdateCheck {
                phase: ObsPhase::MixedDecode,
                y_pred: ln_d_pred.exp().max(R_OBS_FLOOR),
                sigma_pred: SIGMA_FLOOR,
                y_actual: dec_rate_tps,
                z_score: 0.0,
                ctx_extrapolation: false,
                committed: false,
                drift_triggered: false,
            }
        };

        let (ln_p_base, _) = self.prefill_ln_and_jac(ctx_tokens);
        let phi = self.phi_dp();
        let ln_p_pred = ln_p_base + phi.ln();
        let p_check = if valid_ctx && pre_rate_tps.is_finite() && (0.0..=MAX_RATE_TPS).contains(&pre_rate_tps) {
            let h_p = [0.0, 1.0 - phi];
            let y_act = pre_rate_tps.max(R_OBS_FLOOR);
            let (sigma, z, committed, drift) = self.mixed.update_scalar(
                now_s,
                ln_p_pred,
                y_act.ln(),
                &h_p,
                OBS_VAR_MIX,
                self.lambda,
            );
            PreUpdateCheck {
                phase: ObsPhase::MixedPrefill,
                y_pred: ln_p_pred.exp().max(R_OBS_FLOOR),
                sigma_pred: sigma,
                y_actual: pre_rate_tps.max(0.0),
                z_score: z,
                ctx_extrapolation: self.is_ctx_extrapolation(ctx_tokens),
                committed,
                drift_triggered: drift,
            }
        } else {
            self.mixed.dropped_updates = self.mixed.dropped_updates.saturating_add(1);
            PreUpdateCheck {
                phase: ObsPhase::MixedPrefill,
                y_pred: ln_p_pred.exp().max(R_OBS_FLOOR),
                sigma_pred: SIGMA_FLOOR,
                y_actual: pre_rate_tps,
                z_score: 0.0,
                ctx_extrapolation: false,
                committed: false,
                drift_triggered: false,
            }
        };

        (d_check, p_check)
    }

    /// Update auxiliary scalar `t_p0` EWMA from a validated completion row (`ttft_ms - fetch_ms`).
    pub fn update_t_p0(&mut self, uncached_tokens: u64, t_pre_obs_s: f64, ctx_tokens: f64) -> bool {
        if uncached_tokens < MIN_TP0_UNCACHED_TOKENS || !t_pre_obs_s.is_finite() || t_pre_obs_s < 0.0 {
            return false;
        }
        let r_pre = self.predict_prefill_tps(ctx_tokens, false, None).max(R_OBS_FLOOR);
        let resid = (t_pre_obs_s - (uncached_tokens as f64 / r_pre)).clamp(0.0, 60.0);
        if !resid.is_finite() {
            return false;
        }
        let alpha = if self.t_p0_updates == 0 { 0.5 } else { 0.2 };
        self.t_p0_s = ((1.0 - alpha) * self.t_p0_s + alpha * resid).clamp(0.0, 60.0);
        self.t_p0_updates = self.t_p0_updates.saturating_add(1);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solver::signature::{NodeHwProfile, TopologyClass};

    fn sig_tp1() -> UnitSignature {
        let p = NodeHwProfile::from_raw("s1", Some("M5 Ultra"), Some(80), Some(512)).unwrap();
        UnitSignature::canonicalize("m", "b1", 0, vec![p], TopologyClass::SingleNode, &[vec![0]])
            .unwrap()
    }

    fn base_poll(ts: f64, sig: &UnitSignature, pre_total: Option<f64>, sessions: Vec<SessionPoll>) -> PollSample {
        let c_dec = sessions.iter().filter(|s| s.phase == SessionPhase::Decode).count() as u32;
        let c_pre = sessions.iter().filter(|s| s.phase == SessionPhase::Prefill).count() as u32;
        PollSample {
            ts,
            instance_id: "S1".into(),
            tenure: 1,
            signature: sig.clone(),
            process_start_s: Some(1000.0),
            prefill_tokens_total: pre_total,
            c_dec,
            c_pre,
            ctx_mean: 4096.0,
            sessions,
            router_id_coverage_frac: 1.0,
            is_leader: true,
            is_reserved: false,
            is_draining: false,
            is_borrowed: false,
            is_sidecar: false,
            boundary_straddling: false,
        }
    }

    #[test]
    fn pure_decode_vetoes_subsecond_prefill_and_missing_counter() {
        let sig = sig_tp1();
        let s1 = SessionPoll { router_id: Some("r1".into()), phase: SessionPhase::Decode, generated_tokens: 100, prefill_done: None, context_tokens: 4096 };
        let s2 = SessionPoll { router_id: Some("r1".into()), phase: SessionPhase::Decode, generated_tokens: 150, prefill_done: None, context_tokens: 4096 };

        let p0 = base_poll(1.0, &sig, Some(500.0), vec![s1.clone()]);
        let p1 = base_poll(2.0, &sig, Some(512.0), vec![s2.clone()]);
        assert_eq!(derive_interval_obs(&p0, &p1, DEFAULT_MIN_COVERAGE), Err(ObsRejectReason::SubSecondPrefillVeto));

        let m0 = base_poll(1.0, &sig, None, vec![s1.clone()]);
        let m1 = base_poll(2.0, &sig, None, vec![s2.clone()]);
        assert_eq!(derive_interval_obs(&m0, &m1, DEFAULT_MIN_COVERAGE), Err(ObsRejectReason::MissingPrefillCounter));

        let ok0 = base_poll(1.0, &sig, Some(500.0), vec![s1]);
        let ok1 = base_poll(2.0, &sig, Some(500.0), vec![s2]);
        assert!(matches!(
            derive_interval_obs(&ok0, &ok1, DEFAULT_MIN_COVERAGE),
            Ok(IntervalObs::PureDecode { d_gen_tok: 50, .. })
        ));

        let mut empty0 = base_poll(1.0, &sig, Some(500.0), vec![]);
        let mut empty1 = base_poll(2.0, &sig, Some(500.0), vec![]);
        empty0.c_dec = 1;
        empty1.c_dec = 1;
        assert_eq!(derive_interval_obs(&empty0, &empty1, DEFAULT_MIN_COVERAGE), Err(ObsRejectReason::CohortCountMismatch));
    }

    #[test]
    fn finishing_stream_cohort_drop_is_not_treated_as_stall_and_zero_stall_averages_linearly() {
        let sig = sig_tp1();
        let a0 = SessionPoll { router_id: Some("r1".into()), phase: SessionPhase::Decode, generated_tokens: 100, prefill_done: None, context_tokens: 4096 };
        let b0 = SessionPoll { router_id: Some("r2".into()), phase: SessionPhase::Decode, generated_tokens: 200, prefill_done: None, context_tokens: 4096 };
        let a1 = SessionPoll { router_id: Some("r1".into()), phase: SessionPhase::Decode, generated_tokens: 120, prefill_done: None, context_tokens: 4096 };

        // Stream r2 finished mid-interval: rejected as CohortChanged, never recorded as stall
        let p0 = base_poll(1.0, &sig, Some(100.0), vec![a0.clone(), b0]);
        let p1 = base_poll(2.0, &sig, Some(100.0), vec![a1.clone()]);
        assert_eq!(derive_interval_obs(&p0, &p1, DEFAULT_MIN_COVERAGE), Err(ObsRejectReason::CohortChanged));

        let mut buf = LinearWindowBuffer::new(sig.clone(), 0.0);
        let key = WindowKey {
            instance_id: "S1".into(),
            signature: sig,
            tenure: 1,
            process_start_bits: 1000.0_f64.to_bits(),
            is_mixed: false,
            is_decode: true,
            c_dec: 1,
            c_pre: 0,
        };
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 1.0, 1.0, 40, 0, 4096.0), Ok(None));
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 2.0, 1.0, 40, 0, 4096.0), Ok(None));
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 3.0, 1.0, 40, 0, 4096.0), Ok(None));
        let win = buf.push_and_flush_if_ready(4.0, &key, 4.0, 1.0, 0, 0, 4096.0).unwrap().expect("window flushed");
        assert!((win.dec_rate_tps.unwrap() - 30.0).abs() < 1e-9);
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 34.0, 30.0, 100, 0, 4096.0), Err(ObsRejectReason::WindowSpanExceeded));
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 36.5, 2.5, 100, 0, 4096.0), Ok(None));
        assert_eq!(buf.push_and_flush_if_ready(4.0, &key, 39.5, 3.0, 100, 0, 4096.0), Err(ObsRejectReason::WindowSpanExceeded));
    }

    #[test]
    fn mixed_requires_prefill_active_at_both_polls() {
        let sig = sig_tp1();
        let d0 = SessionPoll { router_id: Some("d1".into()), phase: SessionPhase::Decode, generated_tokens: 10, prefill_done: None, context_tokens: 4096 };
        let d1 = SessionPoll { router_id: Some("d1".into()), phase: SessionPhase::Decode, generated_tokens: 20, prefill_done: None, context_tokens: 4096 };
        let p0 = SessionPoll { router_id: Some("p1".into()), phase: SessionPhase::Prefill, generated_tokens: 0, prefill_done: Some(100), context_tokens: 4096 };
        let p1 = SessionPoll { router_id: Some("p1".into()), phase: SessionPhase::Prefill, generated_tokens: 0, prefill_done: Some(500), context_tokens: 4096 };

        let mixed_ok = derive_interval_obs(
            &base_poll(1.0, &sig, Some(100.0), vec![d0.clone(), p0.clone()]),
            &base_poll(2.0, &sig, Some(500.0), vec![d1.clone(), p1]),
            DEFAULT_MIN_COVERAGE,
        );
        assert!(matches!(mixed_ok, Ok(IntervalObs::Mixed { d_gen_tok: 10, d_pre_tok: 400, .. })));

        // c_pre=1 only at prev poll rejected
        let mixed_half = derive_interval_obs(
            &base_poll(1.0, &sig, Some(100.0), vec![d0, p0]),
            &base_poll(2.0, &sig, Some(100.0), vec![d1]),
            DEFAULT_MIN_COVERAGE,
        );
        assert!(mixed_half.is_err());
    }

    #[test]
    fn completion_obs_rejects_inverted_cached_client_gone_incomplete_and_ignores_admission_hold() {
        let sig = sig_tp1();
        let base = CompletionObs {
            ts: 10.0,
            instance_id: "S1".into(),
            tenure: 1,
            signature: sig,
            prompt_tokens: 1024,
            cached_tokens: 512,
            prompt_tokens_incomplete: false,
            finish_ok: true,
            client_gone: false,
            ttft_ms: 450.0,
            fetch_ms: 50.0,
            admission_hold_ms: 0.0,
            ctx_tokens: 1024.0,
        };
        let mut inv = base.clone();
        inv.cached_tokens = 2048;
        assert_eq!(validate_completion_obs(&inv), Err(ObsRejectReason::InvertedCachedTokens));

        let mut gone = base.clone();
        gone.client_gone = true;
        assert_eq!(validate_completion_obs(&gone), Err(ObsRejectReason::ClientGone));

        let mut inc = base.clone();
        inc.prompt_tokens_incomplete = true;
        assert_eq!(validate_completion_obs(&inc), Err(ObsRejectReason::PromptTokensIncomplete));

        // t_p0 must NOT include admission_hold_ms
        let (u1, t1) = validate_completion_obs(&base).unwrap();
        let mut held = base.clone();
        held.admission_hold_ms = 25_000.0;
        let (u2, t2) = validate_completion_obs(&held).unwrap();
        assert_eq!(u1, 512);
        assert_eq!(u2, 512);
        assert!((t1 - 0.4).abs() < 1e-9);
        assert!((t2 - t1).abs() < 1e-12);
    }

    #[test]
    fn ekf_torture_non_finite_1e300_and_10000_correlated_ticks() {
        let sig = sig_tp1();
        let mut model = UnitModel::from_signature(&sig);

        let orig_theta = model.decode.theta;
        let orig_p = model.decode.p;
        let orig_cusum = model.decode.cusum.clone();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0e300, -1.0] {
            let ck_d = model.update_pure_decode(1.0, "S1", 2, 4096.0, bad);
            let ck_p = model.update_pure_prefill(1.0, "S1", bad, bad);
            let (ck_md, ck_mp) = model.update_mixed(1.0, 2, 4096.0, bad, bad);
            assert!(!ck_d.committed && !ck_d.drift_triggered);
            assert!(!ck_p.committed && !ck_p.drift_triggered);
            assert!(!ck_md.committed && !ck_mp.committed);
            assert_eq!(model.decode.theta, orig_theta);
            assert_eq!(model.decode.p, orig_p);
            assert_eq!(model.decode.cusum, orig_cusum);
            assert!(model.is_valid(), "model violated invariants after bad={bad}");
        }

        for i in 1..=1000 {
            let r = model.predict_decode_tps(4, false, None);
            model.update_pure_decode(i as f64, "S1", 4, 4096.0, r);
            assert!(is_psd(&sub_mat(&model.decode.p_prior, &model.decode.p)), "i={i} violated PSD bound");
        }
        assert!(model.validate_against_prior(&sig));
        let mut tampered = model.clone();
        tampered.decode.p_prior[0][0] = 999.0;
        assert!(!tampered.validate_against_prior(&sig));

        // 10,000 correlated ticks alternating concurrency
        for step in 0..10_000u64 {
            let t = step as f64 * 4.0;
            let c = ((step % 4) + 1) as u32;
            let true_r = (85.0 * c as f64) / (1.0 + 0.12 * (c as f64 - 1.0) + 0.02 * c as f64 * (c as f64 - 1.0));
            let noise = 1.0 + 0.03 * ((step as f64 * 0.7).sin());
            let chk = model.update_pure_decode(t, "S1", c, 16_384.0, true_r * noise);
            assert!(chk.sigma_pred >= SIGMA_FLOOR);
            if step % 250 == 0 {
                assert!(model.is_valid());
            }
        }
        assert!(model.is_valid());
        let pred_c1 = model.predict_decode_tps(1, false, None);
        assert!((pred_c1 - 85.0).abs() < 12.0, "pred_c1={pred_c1}");
    }

    #[test]
    fn drift_detector_blends_psd_toward_prior() {
        let sig = sig_tp1();
        let mut model = UnitModel::from_signature(&sig);
        for step in 0..40u64 {
            model.update_pure_decode(step as f64 * 4.0, "S1", 1, 4096.0, 80.0);
        }
        let var_before = model.decode.p[0][0];
        let mut drifted = false;
        for step in 40..120u64 {
            let chk = model.update_pure_decode(step as f64 * 4.0, "S1", 1, 4096.0, 5.0);
            if chk.drift_triggered {
                drifted = true;
                break;
            }
        }
        assert!(drifted, "expected CUSUM drift detection on sharp regime drop");
        assert!(model.decode.p[0][0] > var_before, "variance must inflate toward prior");
        assert!(model.is_valid());
    }
}
