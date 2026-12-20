//! Anti-thrash leaky bucket, drain backoff, action-owned tenure validation, and probe preconditions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const DEFAULT_EMA_TAU_S: f64 = 3.0;
pub const DEFAULT_LEAK_PER_S: f64 = 0.5;
pub const MAX_BUCKET_GAIN_PER_S: f64 = 1.5;
pub const MAX_DEMAND_SWITCHES_PER_HOUR: usize = 2;
pub const DEMAND_SWITCH_WINDOW_S: f64 = 3_600.0;
pub const MAX_PROBE_WALL_S: f64 = 30.0;
pub const DEFAULT_PROBE_COOLDOWN_S: f64 = 1_800.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SwitchDirection {
    Hold,
    /// Fewer admitting leaders (consolidating into wider TP groups).
    StepUp,
    /// More admitting leaders (splitting into narrower TP groups).
    StepDown,
}

/// Classify direction strictly by admitting leader count (`[P12]` vs `[P12, P34]`).
pub fn classify_direction(leaders_cur: usize, leaders_new: usize) -> SwitchDirection {
    if leaders_new < leaders_cur {
        SwitchDirection::StepUp
    } else if leaders_new > leaders_cur {
        SwitchDirection::StepDown
    } else {
        SwitchDirection::Hold
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeakyBucket {
    pub ema_tau_s: f64,
    pub margin_down: f64,
    pub confirm_down_s: f64,
    pub margin_up: f64,
    pub confirm_up_s: f64,
    pub leak_per_s: f64,
    pub adv_ema: f64,
    pub bucket_down: f64,
    pub bucket_up: f64,
    pub active_target: Option<String>,
    pub active_direction: SwitchDirection,
}

impl LeakyBucket {
    pub fn new(margin_down: f64, confirm_down_s: f64, margin_up: f64, confirm_up_s: f64) -> Self {
        Self {
            ema_tau_s: DEFAULT_EMA_TAU_S,
            margin_down,
            confirm_down_s,
            margin_up,
            confirm_up_s,
            leak_per_s: DEFAULT_LEAK_PER_S,
            adv_ema: 0.0,
            bucket_down: 0.0,
            bucket_up: 0.0,
            active_target: None,
            active_direction: SwitchDirection::Hold,
        }
    }

    pub fn reset(&mut self) {
        self.adv_ema = 0.0;
        self.bucket_down = 0.0;
        self.bucket_up = 0.0;
        self.active_target = None;
        self.active_direction = SwitchDirection::Hold;
    }

    pub fn is_valid(&self) -> bool {
        self.ema_tau_s.is_finite()
            && self.ema_tau_s > 0.0
            && self.margin_down.is_finite()
            && self.margin_down >= 0.0
            && self.confirm_down_s.is_finite()
            && self.confirm_down_s >= 0.0
            && self.margin_up.is_finite()
            && self.margin_up >= 0.0
            && self.confirm_up_s.is_finite()
            && self.confirm_up_s >= 0.0
            && self.leak_per_s.is_finite()
            && self.leak_per_s >= 0.0
            && self.adv_ema.is_finite()
            && self.bucket_down.is_finite()
            && self.bucket_down >= 0.0
            && self.bucket_up.is_finite()
            && self.bucket_up >= 0.0
    }

    pub fn observe(
        &mut self,
        dt_s: f64,
        target_id: Option<&str>,
        adv: f64,
        direction: SwitchDirection,
    ) -> Option<SwitchDirection> {
        if !dt_s.is_finite() || dt_s <= 0.0 || !adv.is_finite() {
            return None;
        }
        let target_changed = match (&self.active_target, target_id) {
            (Some(a), Some(b)) => a != b,
            (None, None) => false,
            _ => true,
        };
        if target_changed || self.active_direction != direction {
            self.bucket_down = 0.0;
            self.bucket_up = 0.0;
            self.adv_ema = 0.0;
            self.active_target = target_id.map(str::to_string);
            self.active_direction = direction;
        }

        let alpha = 1.0 - (-dt_s / self.ema_tau_s.max(0.1)).exp();
        self.adv_ema += alpha * (adv - self.adv_ema);

        let leak = self.leak_per_s * dt_s;
        let (margin, confirm_s, active, other) = match direction {
            SwitchDirection::Hold => {
                self.bucket_down = (self.bucket_down - leak).max(0.0);
                self.bucket_up = (self.bucket_up - leak).max(0.0);
                return None;
            }
            SwitchDirection::StepDown => (
                self.margin_down,
                self.confirm_down_s,
                &mut self.bucket_down,
                &mut self.bucket_up,
            ),
            SwitchDirection::StepUp => (
                self.margin_up,
                self.confirm_up_s,
                &mut self.bucket_up,
                &mut self.bucket_down,
            ),
        };
        *other = (*other - leak).max(0.0);
        if self.adv_ema >= margin {
            let gain = ((self.adv_ema - margin) / margin.max(1.0e-6))
                .clamp(0.0, MAX_BUCKET_GAIN_PER_S);
            *active = (*active + gain * dt_s).min(confirm_s * 2.0);
        } else {
            *active = (*active - leak).max(0.0);
        }
        (*active >= confirm_s).then_some(direction)
    }
}

/// Per-group exponential backoff state on repeated `drain_timeout` failures.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReleaseBackoffState {
    pub release_retry_at: BTreeMap<String, f64>,
    pub timeout_counts: BTreeMap<String, u32>,
}

impl ReleaseBackoffState {
    /// Clear the leaky bucket and arm `release_retry_at[group] = now + calm_s * 2^min(timeouts, 3)`.
    pub fn on_drain_timeout(
        &mut self,
        group: &str,
        now_s: f64,
        calm_s: f64,
        bucket: &mut LeakyBucket,
    ) -> f64 {
        bucket.reset();
        let entry = self.timeout_counts.entry(group.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        let exp = (*entry).min(3);
        let retry_at = if !now_s.is_finite() || !calm_s.is_finite() || calm_s < 0.0 {
            f64::INFINITY
        } else {
            let delay = calm_s * (1u32 << exp) as f64;
            let until = now_s + delay;
            if until.is_finite() { until } else { f64::INFINITY }
        };
        self.release_retry_at.insert(group.to_string(), retry_at);
        retry_at
    }

    pub fn on_release_success(&mut self, group: &str) {
        self.timeout_counts.remove(group);
        self.release_retry_at.remove(group);
    }

    pub fn is_backed_off(&self, group: &str, now_s: f64) -> bool {
        if !now_s.is_finite() {
            return true;
        }
        self.release_retry_at
            .get(group)
            .is_some_and(|&until| !until.is_finite() || now_s < until)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaiterSnapshot {
    pub total_waiters: usize,
    /// Requests currently parked solely by this action's own admissions hold.
    pub own_action_hold_waiters: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StandDownReason {
    FallbackLegacy,
    ManualPreempt,
    TenureChanged,
    ActionIdMismatch,
    SolverRevChanged,
    DrainCeilingExceeded,
    SupersededDemand,
    TargetUnfit,
}

impl StandDownReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FallbackLegacy | Self::SupersededDemand => "superseded:demand",
            Self::ManualPreempt => "superseded:manual",
            Self::TenureChanged => "superseded:tenure",
            Self::ActionIdMismatch => "superseded:action",
            Self::SolverRevChanged => "superseded:rev",
            Self::DrainCeilingExceeded => "timeout:drain_ceiling",
            Self::TargetUnfit => "unfit:target",
        }
    }
}

/// Immutable control handoff published from `SolverEngine` onto `SwitchInner`.
///
/// Keeps `manual_epoch` (`inner.epoch.current`) strictly distinct from `solver_rev`.
/// Validates `base_tenure` on acceptance, then advances `expected_tenure` explicitly on each
/// action-owned leg while rejecting unexpected external tenure changes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SolverAction {
    pub id: u64,
    pub target_groups: Vec<String>,
    pub manual_epoch: u64,
    pub base_tenure: u64,
    pub expected_tenure: u64,
    pub base_jobs: usize,
    pub solver_rev: u64,
    pub created_at_s: f64,
    pub drain_ceiling_s: f64,
}

impl SolverAction {
    pub fn validate_on_accept(
        &self,
        cur_manual_epoch: u64,
        cur_tenure: u64,
        cur_solver_rev: u64,
        fallback_legacy: bool,
    ) -> Result<(), StandDownReason> {
        if fallback_legacy {
            return Err(StandDownReason::FallbackLegacy);
        }
        if cur_manual_epoch != self.manual_epoch {
            return Err(StandDownReason::ManualPreempt);
        }
        if cur_solver_rev != self.solver_rev {
            return Err(StandDownReason::SolverRevChanged);
        }
        if cur_tenure != self.base_tenure || cur_tenure != self.expected_tenure {
            return Err(StandDownReason::TenureChanged);
        }
        Ok(())
    }

    pub fn advance_owned_leg(
        &mut self,
        action_id: u64,
        observed_tenure_before: u64,
        new_tenure_after: u64,
    ) -> Result<(), StandDownReason> {
        if action_id != self.id {
            return Err(StandDownReason::ActionIdMismatch);
        }
        if observed_tenure_before != self.expected_tenure {
            return Err(StandDownReason::TenureChanged);
        }
        self.expected_tenure = new_tenure_after;
        Ok(())
    }

    /// Cached stand-down check (never acquires `SolverEngine` lock) plus live waiter tripwire
    /// keyed to target leader count, excluding requests held by this action's own hold.
    pub fn check_stand_down(
        &self,
        cur_manual_epoch: u64,
        cur_tenure: u64,
        fallback_legacy: bool,
        waiters: WaiterSnapshot,
        target_leader_count: usize,
        now_s: f64,
    ) -> Option<StandDownReason> {
        if fallback_legacy {
            return Some(StandDownReason::FallbackLegacy);
        }
        if cur_manual_epoch != self.manual_epoch {
            return Some(StandDownReason::ManualPreempt);
        }
        if cur_tenure != self.expected_tenure {
            return Some(StandDownReason::TenureChanged);
        }
        if !now_s.is_finite()
            || !self.created_at_s.is_finite()
            || !self.drain_ceiling_s.is_finite()
            || self.drain_ceiling_s < 0.0
            || now_s - self.created_at_s > self.drain_ceiling_s
        {
            return Some(StandDownReason::DrainCeilingExceeded);
        }
        let new_waiters = waiters
            .total_waiters
            .saturating_sub(waiters.own_action_hold_waiters);
        if new_waiters > 0 && self.base_jobs.saturating_add(new_waiters) > target_leader_count {
            return Some(StandDownReason::SupersededDemand);
        }
        None
    }
}

/// Preconditions checked before starting an idle-window ground-truth probe.
#[derive(Debug, Clone, PartialEq)]
pub struct ProbePreconditions {
    pub probe_enabled: bool,
    pub inflight: u64,
    pub member_waiters: usize,
    pub prompt_waiters: usize,
    pub active_borrows: usize,
    pub active_sidecars: usize,
    pub active_backoffs: usize,
    pub drain_cost_s: f64,
    pub room_min_mib: u64,
    pub floor_mib: u64,
    pub now_s: f64,
    pub last_probe_s: Option<f64>,
    pub cooldown_s: f64,
    pub wall_timeout_s: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProbeRejectReason {
    Disabled,
    TrafficActive,
    ActiveLeaseOrSidecar,
    ActiveBackoff,
    NonZeroDrainCost,
    NearVramFloor,
    CooldownActive,
    TimeoutTooLong,
    InvalidClock,
}

/// Tag attached to synthetic probe requests so they stay isolated from demand, stats, and regret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeRequestTag {
    pub probe_id: u64,
    pub counts_toward_demand: bool,
    pub counts_toward_user_stats: bool,
    pub counts_toward_regret: bool,
}

impl ProbeRequestTag {
    pub fn isolated(probe_id: u64) -> Self {
        Self {
            probe_id,
            counts_toward_demand: false,
            counts_toward_user_stats: false,
            counts_toward_regret: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenProbePrediction {
    pub layout_id: String,
    pub pred_flow_s: f64,
    pub sigma_log: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProbePlan {
    pub probe_id: u64,
    pub target_layout: String,
    pub started_at_s: f64,
    pub deadline_s: f64,
    pub cancel_requested: bool,
    pub context_tokens: u64,
    pub predictions_frozen: bool,
    pub frozen_predictions: Vec<FrozenProbePrediction>,
    pub tag: ProbeRequestTag,
}

impl ProbePlan {
    pub fn validate_preconditions(p: &ProbePreconditions) -> Result<(), ProbeRejectReason> {
        if !p.probe_enabled {
            return Err(ProbeRejectReason::Disabled);
        }
        if p.inflight > 0 || p.member_waiters > 0 || p.prompt_waiters > 0 {
            return Err(ProbeRejectReason::TrafficActive);
        }
        if p.active_borrows > 0 || p.active_sidecars > 0 {
            return Err(ProbeRejectReason::ActiveLeaseOrSidecar);
        }
        if p.active_backoffs > 0 {
            return Err(ProbeRejectReason::ActiveBackoff);
        }
        if !p.drain_cost_s.is_finite() || p.drain_cost_s > 0.0 {
            return Err(ProbeRejectReason::NonZeroDrainCost);
        }
        if !p.now_s.is_finite() || !p.cooldown_s.is_finite() || p.cooldown_s < 0.0 {
            return Err(ProbeRejectReason::InvalidClock);
        }
        if p.floor_mib > 0 && p.room_min_mib <= p.floor_mib {
            return Err(ProbeRejectReason::NearVramFloor);
        }
        let cooldown = p.cooldown_s.max(DEFAULT_PROBE_COOLDOWN_S);
        if let Some(last) = p.last_probe_s {
            if !last.is_finite() || p.now_s < last {
                return Err(ProbeRejectReason::InvalidClock);
            }
            if p.now_s - last < cooldown {
                return Err(ProbeRejectReason::CooldownActive);
            }
        }
        if !p.wall_timeout_s.is_finite() || p.wall_timeout_s <= 0.0 || p.wall_timeout_s > MAX_PROBE_WALL_S {
            return Err(ProbeRejectReason::TimeoutTooLong);
        }
        Ok(())
    }

    pub fn start(
        probe_id: u64,
        target_layout: &str,
        context_tokens: u64,
        pre: &ProbePreconditions,
        frozen_predictions: Vec<FrozenProbePrediction>,
    ) -> Result<Self, ProbeRejectReason> {
        Self::validate_preconditions(pre)?;
        Ok(Self {
            probe_id,
            target_layout: target_layout.to_string(),
            started_at_s: pre.now_s,
            deadline_s: pre.now_s + pre.wall_timeout_s,
            cancel_requested: false,
            context_tokens,
            predictions_frozen: true,
            frozen_predictions,
            tag: ProbeRequestTag::isolated(probe_id),
        })
    }

    pub fn on_live_arrival(&mut self) {
        self.cancel_requested = true;
    }

    pub fn should_abort(&self, now_s: f64) -> bool {
        self.cancel_requested || !now_s.is_finite() || !self.deadline_s.is_finite() || now_s >= self.deadline_s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_square_wave(period_s: f64, adv_hi: f64, adv_lo: f64, dir: SwitchDirection, calm_s: f64, min_dwell_s: f64) -> usize {
        let mut bucket = LeakyBucket::new(0.08, 6.0, 0.15, 15.0);
        let mut switches = 0usize;
        let mut last_switch = f64::NEG_INFINITY;
        let mut calm_until = f64::NEG_INFINITY;
        for sec in 0..3600usize {
            let t = sec as f64;
            let phase = (t % (2.0 * period_s)) < period_s;
            let adv = if phase { adv_hi } else { adv_lo };
            if t - last_switch < min_dwell_s || (dir == SwitchDirection::StepUp && t < calm_until) {
                bucket.observe(1.0, Some("cand"), adv, dir);
                continue;
            }
            if let Some(d) = bucket.observe(1.0, Some("cand"), adv, dir) {
                switches += 1;
                last_switch = t;
                if d == SwitchDirection::StepDown {
                    calm_until = t + calm_s;
                }
                bucket.reset();
            }
        }
        switches
    }

    #[test]
    fn leader_count_classifies_step_up_and_step_down() {
        assert_eq!(classify_direction(2, 1), SwitchDirection::StepUp);
        assert_eq!(classify_direction(1, 2), SwitchDirection::StepDown);
        assert_eq!(classify_direction(2, 2), SwitchDirection::Hold);
    }

    #[test]
    fn square_waves_5s_15s_and_120_to_300s_stay_within_2_switches_per_hour() {
        assert!(run_square_wave(5.0, 0.14, -0.05, SwitchDirection::StepDown, 120.0, 30.0) <= 2);
        assert!(run_square_wave(15.0, 0.24, -0.05, SwitchDirection::StepUp, 120.0, 30.0) <= 2);
        assert!(run_square_wave(120.0, 0.075, -0.02, SwitchDirection::StepDown, 120.0, 30.0) <= 2);
        assert!(run_square_wave(300.0, 0.14, -0.02, SwitchDirection::StepUp, 120.0, 30.0) <= 2);

        let mut bucket = LeakyBucket::new(0.08, 6.0, 0.15, 15.0);
        let fired = (0..20).any(|_| bucket.observe(1.0, Some("4xTP1"), 0.25, SwitchDirection::StepDown).is_some());
        assert!(fired, "sustained step-down advantage must fire");
    }

    #[test]
    fn action_owned_tenure_manual_epoch_and_waiter_tripwire() {
        let mut action = SolverAction {
            id: 7,
            target_groups: vec!["T4".into()],
            manual_epoch: 3,
            base_tenure: 10,
            expected_tenure: 10,
            base_jobs: 0,
            solver_rev: 42,
            created_at_s: 100.0,
            drain_ceiling_s: 90.0,
        };
        assert!(action.validate_on_accept(3, 10, 42, false).is_ok());
        assert_eq!(action.validate_on_accept(3, 9, 42, false), Err(StandDownReason::TenureChanged));
        assert_eq!(action.validate_on_accept(4, 10, 42, false), Err(StandDownReason::ManualPreempt));
        assert_eq!(action.validate_on_accept(3, 10, 43, false), Err(StandDownReason::SolverRevChanged));

        assert!(action.advance_owned_leg(7, 10, 11).is_ok());
        assert!(action.advance_owned_leg(7, 11, 12).is_ok());
        assert_eq!(action.advance_owned_leg(99, 12, 13), Err(StandDownReason::ActionIdMismatch));
        assert_eq!(action.advance_owned_leg(7, 99, 13), Err(StandDownReason::TenureChanged));

        let own_hold = WaiterSnapshot { total_waiters: 2, own_action_hold_waiters: 2 };
        assert_eq!(action.check_stand_down(3, 12, false, own_hold, 1, 110.0), None);
        let surge = WaiterSnapshot { total_waiters: 3, own_action_hold_waiters: 1 };
        assert_eq!(action.check_stand_down(3, 12, false, surge, 1, 110.0), Some(StandDownReason::SupersededDemand));
        assert_eq!(action.check_stand_down(3, 12, true, own_hold, 1, 110.0), Some(StandDownReason::FallbackLegacy));
    }

    #[test]
    fn drain_timeout_clears_bucket_and_applies_exponential_backoff() {
        let mut bucket = LeakyBucket::new(0.08, 6.0, 0.15, 15.0);
        bucket.bucket_down = 4.5;
        let mut backoff = ReleaseBackoffState::default();

        let r1 = backoff.on_drain_timeout("P12", 100.0, 120.0, &mut bucket);
        assert_eq!(bucket.bucket_down, 0.0);
        assert_eq!(r1, 100.0 + 240.0);
        assert!(backoff.is_backed_off("P12", 339.0));
        assert!(!backoff.is_backed_off("P12", 340.0));

        let r2 = backoff.on_drain_timeout("P12", 400.0, 120.0, &mut bucket);
        let r3 = backoff.on_drain_timeout("P12", 900.0, 120.0, &mut bucket);
        let r4 = backoff.on_drain_timeout("P12", 2000.0, 120.0, &mut bucket);
        assert_eq!(r2, 400.0 + 480.0);
        assert_eq!(r3, 900.0 + 960.0);
        assert_eq!(r4, 2000.0 + 960.0); // capped at 2^3 = 8x

        backoff.on_release_success("P12");
        assert!(!backoff.is_backed_off("P12", 2100.0));
    }

    #[test]
    fn probe_runner_preconditions_and_isolation() {
        let pre = ProbePreconditions {
            probe_enabled: false,
            inflight: 0,
            member_waiters: 0,
            prompt_waiters: 0,
            active_borrows: 0,
            active_sidecars: 0,
            active_backoffs: 0,
            drain_cost_s: 0.0,
            room_min_mib: 200_000,
            floor_mib: 100_000,
            now_s: 2000.0,
            last_probe_s: None,
            cooldown_s: DEFAULT_PROBE_COOLDOWN_S,
            wall_timeout_s: 25.0,
        };
        assert_eq!(ProbePlan::validate_preconditions(&pre), Err(ProbeRejectReason::Disabled));

        let mut ok_pre = pre.clone();
        ok_pre.probe_enabled = true;
        let mut plan = ProbePlan::start(1, "4xTP1", 32_768, &ok_pre, vec![]).unwrap();
        assert!(plan.predictions_frozen);
        assert!(!plan.tag.counts_toward_demand);
        assert!(!plan.tag.counts_toward_user_stats);
        assert!(!plan.tag.counts_toward_regret);
        assert!(plan.should_abort(f64::NAN));
        plan.on_live_arrival();
        assert!(plan.should_abort(2001.0));

        let mut nan_pre = ok_pre.clone();
        nan_pre.now_s = f64::NAN;
        assert_eq!(ProbePlan::validate_preconditions(&nan_pre), Err(ProbeRejectReason::InvalidClock));

        let mut floor_pre = ok_pre;
        floor_pre.room_min_mib = 100_000;
        assert_eq!(ProbePlan::validate_preconditions(&floor_pre), Err(ProbeRejectReason::NearVramFloor));
    }
}
