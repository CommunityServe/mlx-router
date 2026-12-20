//! Pre-update calibration sketches, rate-limited prediction misses, and post-switch audits.

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::solver::signature::{
    strip_control_chars_ascii, BoundedLruMap, UnitSignature, DEFAULT_TTL_S, MAX_AUDIT_BUCKETS,
    MAX_MISS_KEYS,
};

pub const SIGMA_FLOOR: f64 = 0.05;
pub const R_OBS_FLOOR: f64 = 0.25;
pub const MISS_Z_THRESHOLD: f64 = 3.0;
pub const GLOBAL_MISS_RATE_LIMIT_S: f64 = 10.0;
pub const BUCKET_MISS_RATE_LIMIT_S: f64 = 60.0;
pub const MAX_EVENT_HISTORY: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObsPhase {
    PureDecode,
    PurePrefill,
    MixedDecode,
    MixedPrefill,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CalibrationBucketKey {
    pub signature: UnitSignature,
    pub phase: ObsPhase,
    pub c_bucket: u8,
    pub ctx_bucket: u8,
}

impl CalibrationBucketKey {
    pub fn from_obs(signature: UnitSignature, phase: ObsPhase, concurrency: u32, ctx_tokens: f64) -> Self {
        let c_bucket = match concurrency {
            0 => 0,
            1 => 1,
            2 => 2,
            3..=4 => 4,
            5..=8 => 8,
            9..=16 => 16,
            _ => 32,
        };
        let ctx_bucket = if ctx_tokens < 4_096.0 {
            0
        } else if ctx_tokens < 16_384.0 {
            1
        } else if ctx_tokens < 65_536.0 {
            2
        } else {
            3
        };
        Self {
            signature,
            phase,
            c_bucket,
            ctx_bucket,
        }
    }

    pub fn rate_limit_key(&self) -> String {
        let raw = format!(
            "{:016x}:{:?}:c{}:x{}",
            self.signature.sig_hash(), self.phase, self.c_bucket, self.ctx_bucket
        );
        strip_control_chars_ascii(&raw, 64)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CalibrationSketch {
    pub count: u64,
    pub signed_err_pct_sum: f64,
    pub ape_sum: f64,
    pub z_cov_1sig_hits: u64,
    pub z_cov_2sig_hits: u64,
    pub max_abs_z: f64,
    pub extrapolation_count: u64,
}

impl CalibrationSketch {
    pub fn mean_signed_err_pct(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.signed_err_pct_sum / self.count as f64
        }
    }

    pub fn mape(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.ape_sum / self.count as f64
        }
    }

    pub fn z_cov_1sig(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.z_cov_1sig_hits as f64 / self.count as f64
        }
    }

    pub fn z_cov_2sig(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.z_cov_2sig_hits as f64 / self.count as f64
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionMissEvent {
    pub ts: f64,
    pub key: String,
    pub sig_hash: u64,
    pub phase: ObsPhase,
    pub y_pred: f64,
    pub sigma_pred: f64,
    pub y_actual: f64,
    pub z_score: f64,
    pub ctx_extrapolation: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuditReleaseReason {
    Demand,
    Prompt,
    Borrow,
    Manual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SwitchAuditVerdict {
    Right,
    Wrong,
    Cancelled,
    #[serde(rename = "Inconclusive:HighUncertainty")]
    InconclusiveHighUncertainty,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchAuditRecord {
    pub ts: f64,
    pub action_id: u64,
    pub from_layout: String,
    pub to_layout: String,
    pub verdict: SwitchAuditVerdict,
    pub pred_gain_s: f64,
    pub realized_gain_s: f64,
    pub sigma_hindsight_s: f64,
    pub pred_vs_actual_to_s: f64,
    pub drain_err_ms: f64,
    pub switch_err_ms: f64,
    pub kv_miss_err_tok: f64,
    pub cancel_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLedger {
    pub buckets: BoundedLruMap<CalibrationBucketKey, CalibrationSketch>,
    pub miss_limits: BoundedLruMap<String, f64>,
    pub last_global_miss_s: Option<f64>,
    pub misses_suppressed: u64,
    pub recent_misses: VecDeque<PredictionMissEvent>,
    pub recent_audits: VecDeque<SwitchAuditRecord>,
    pub switches_right: u64,
    pub switches_wrong: u64,
    pub switches_cancelled: u64,
    pub switches_inconclusive: u64,
}

impl Default for AuditLedger {
    fn default() -> Self {
        Self::new()
    }
}

impl AuditLedger {
    pub fn new() -> Self {
        Self {
            buckets: BoundedLruMap::new(MAX_AUDIT_BUCKETS, DEFAULT_TTL_S),
            miss_limits: BoundedLruMap::new(MAX_MISS_KEYS, DEFAULT_TTL_S),
            last_global_miss_s: None,
            misses_suppressed: 0,
            recent_misses: VecDeque::new(),
            recent_audits: VecDeque::new(),
            switches_right: 0,
            switches_wrong: 0,
            switches_cancelled: 0,
            switches_inconclusive: 0,
        }
    }

    pub fn validate_and_prune(&mut self, now_s: f64) {
        self.buckets.enforce_limits(MAX_AUDIT_BUCKETS, DEFAULT_TTL_S, now_s);
        self.buckets.retain(|k, _| k.signature.validate().is_ok());
        self.miss_limits.enforce_limits(MAX_MISS_KEYS, DEFAULT_TTL_S, now_s);
        if self.last_global_miss_s.is_some_and(|t| !t.is_finite()) {
            self.last_global_miss_s = None;
        }
        while self.recent_misses.len() > MAX_EVENT_HISTORY {
            self.recent_misses.pop_front();
        }
        while self.recent_audits.len() > MAX_EVENT_HISTORY {
            self.recent_audits.pop_front();
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_pre_update(
        &mut self,
        now_s: f64,
        key: CalibrationBucketKey,
        raw_label: &str,
        y_pred: f64,
        sigma_pred: f64,
        y_actual: f64,
        ctx_extrapolation: bool,
    ) -> Option<PredictionMissEvent> {
        if !now_s.is_finite()
            || !y_pred.is_finite()
            || !sigma_pred.is_finite()
            || !y_actual.is_finite()
            || y_pred <= 0.0
            || y_actual < 0.0
            || y_pred > crate::solver::model::MAX_RATE_TPS
            || y_actual > crate::solver::model::MAX_RATE_TPS
        {
            return None;
        }
        let y_pred_eff = y_pred.max(R_OBS_FLOOR);
        let y_act_eff = y_actual.max(R_OBS_FLOOR);
        let sigma_eff = sigma_pred.max(SIGMA_FLOOR);
        let z_score = (y_act_eff.ln() - y_pred_eff.ln()) / sigma_eff;
        if !z_score.is_finite() {
            return None;
        }
        let signed_err_pct = (y_actual.max(0.0) - y_pred_eff) / y_pred_eff;
        let ape = signed_err_pct.abs();
        let abs_z = z_score.abs();

        let sketch = if let Some(existing) = self.buckets.get_mut(&key, now_s) {
            existing
        } else {
            self.buckets.insert(key.clone(), CalibrationSketch::default(), now_s);
            self.buckets.get_mut(&key, now_s)?
        };
        sketch.count = sketch.count.saturating_add(1);
        sketch.signed_err_pct_sum += signed_err_pct;
        sketch.ape_sum += ape;
        if abs_z <= 1.0 {
            sketch.z_cov_1sig_hits = sketch.z_cov_1sig_hits.saturating_add(1);
        }
        if abs_z <= 2.0 {
            sketch.z_cov_2sig_hits = sketch.z_cov_2sig_hits.saturating_add(1);
        }
        if abs_z > sketch.max_abs_z {
            sketch.max_abs_z = abs_z;
        }
        if ctx_extrapolation {
            sketch.extrapolation_count = sketch.extrapolation_count.saturating_add(1);
        }

        if abs_z < MISS_Z_THRESHOLD {
            return None;
        }

        let bucket_key = if raw_label.is_empty() {
            key.rate_limit_key()
        } else {
            strip_control_chars_ascii(raw_label, 96)
        };
        let bucket_key = if bucket_key.is_empty() {
            key.rate_limit_key()
        } else {
            bucket_key
        };

        let global_limited = self
            .last_global_miss_s
            .is_some_and(|last| now_s - last < GLOBAL_MISS_RATE_LIMIT_S);
        let bucket_limited = self
            .miss_limits
            .get(&bucket_key)
            .is_some_and(|&last| now_s - last < BUCKET_MISS_RATE_LIMIT_S);
        if global_limited || bucket_limited {
            self.misses_suppressed = self.misses_suppressed.saturating_add(1);
            return None;
        }

        self.last_global_miss_s = Some(now_s);
        self.miss_limits.insert(bucket_key.clone(), now_s, now_s);
        let event = PredictionMissEvent {
            ts: now_s,
            key: bucket_key,
            sig_hash: key.signature.sig_hash(),
            phase: key.phase,
            y_pred: y_pred_eff,
            sigma_pred: sigma_eff,
            y_actual: y_actual.max(0.0),
            z_score,
            ctx_extrapolation,
        };
        push_bounded(&mut self.recent_misses, event.clone(), MAX_EVENT_HISTORY);
        Some(event)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_switch_audit(
        &mut self,
        now_s: f64,
        action_id: u64,
        from_layout: &str,
        to_layout: &str,
        release_reason: AuditReleaseReason,
        pred_gain_s: f64,
        realized_gain_s: f64,
        sigma_hindsight_s: f64,
        pred_vs_actual_to_s: f64,
        drain_err_ms: f64,
        switch_err_ms: f64,
        kv_miss_err_tok: f64,
    ) -> SwitchAuditRecord {
        let from_clean = strip_control_chars_ascii(from_layout, 64);
        let to_clean = strip_control_chars_ascii(to_layout, 64);

        let (verdict, cancel_reason) = match release_reason {
            AuditReleaseReason::Prompt => (SwitchAuditVerdict::Cancelled, Some("prompt".to_string())),
            AuditReleaseReason::Borrow => (SwitchAuditVerdict::Cancelled, Some("borrow".to_string())),
            AuditReleaseReason::Manual => (SwitchAuditVerdict::Cancelled, Some("manual".to_string())),
            AuditReleaseReason::Demand => {
                if !realized_gain_s.is_finite()
                    || !sigma_hindsight_s.is_finite()
                    || sigma_hindsight_s < 0.0
                    || realized_gain_s.abs() < 1.5 * sigma_hindsight_s
                {
                    (SwitchAuditVerdict::InconclusiveHighUncertainty, None)
                } else if realized_gain_s > 0.0 {
                    (SwitchAuditVerdict::Right, None)
                } else {
                    (SwitchAuditVerdict::Wrong, None)
                }
            }
        };

        match verdict {
            SwitchAuditVerdict::Right => self.switches_right = self.switches_right.saturating_add(1),
            SwitchAuditVerdict::Wrong => self.switches_wrong = self.switches_wrong.saturating_add(1),
            SwitchAuditVerdict::Cancelled => {
                self.switches_cancelled = self.switches_cancelled.saturating_add(1)
            }
            SwitchAuditVerdict::InconclusiveHighUncertainty => {
                self.switches_inconclusive = self.switches_inconclusive.saturating_add(1)
            }
        }

        let rec = SwitchAuditRecord {
            ts: now_s,
            action_id,
            from_layout: from_clean,
            to_layout: to_clean,
            verdict,
            pred_gain_s: sanitize_finite(pred_gain_s),
            realized_gain_s: sanitize_finite(realized_gain_s),
            sigma_hindsight_s: sanitize_finite(sigma_hindsight_s.max(0.0)),
            pred_vs_actual_to_s: sanitize_finite(pred_vs_actual_to_s),
            drain_err_ms: sanitize_finite(drain_err_ms),
            switch_err_ms: sanitize_finite(switch_err_ms),
            kv_miss_err_tok: sanitize_finite(kv_miss_err_tok),
            cancel_reason,
        };
        push_bounded(&mut self.recent_audits, rec.clone(), MAX_EVENT_HISTORY);
        rec
    }
}

fn sanitize_finite(v: f64) -> f64 {
    if v.is_finite() { v } else { 0.0 }
}

fn push_bounded<T>(q: &mut VecDeque<T>, item: T, cap: usize) {
    while q.len() >= cap {
        q.pop_front();
    }
    q.push_back(item);
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::solver::signature::{NodeHwProfile, TopologyClass};

    fn test_sig(build: &str) -> UnitSignature {
        let p = NodeHwProfile::from_raw("s1", Some("M5 Ultra"), Some(80), Some(512)).unwrap();
        UnitSignature::canonicalize("m", build, 0, vec![p], TopologyClass::SingleNode, &[vec![0]]).unwrap()
    }

    #[test]
    fn pre_update_z_score_strips_control_chars_and_rate_limits() {
        let mut ledger = AuditLedger::new();
        let key = CalibrationBucketKey::from_obs(test_sig("b1"), ObsPhase::PureDecode, 2, 16_000.0);

        let ev = ledger.record_pre_update(10.0, key.clone(), "ok", 100.0, 0.01, 102.0, false);
        assert!(ev.is_none());
        let sk = ledger.buckets.get(&key).unwrap();
        assert_eq!(sk.z_cov_1sig(), 1.0);
        assert_eq!(sk.z_cov_2sig(), 1.0);

        let ev = ledger
            .record_pre_update(20.0, key.clone(), "bad\n\r\t\x1bkey", 100.0, 0.05, 200.0, true)
            .expect("miss event");
        assert!(!ev.key.chars().any(|c| c.is_control()));
        assert!(ev.ctx_extrapolation);
        assert!(ev.z_score >= 3.0);

        assert!(ledger
            .record_pre_update(35.0, key.clone(), "badkey", 100.0, 0.05, 200.0, false)
            .is_none());
        let key2 = CalibrationBucketKey::from_obs(test_sig("b2"), ObsPhase::PurePrefill, 1, 32_768.0);
        assert!(ledger
            .record_pre_update(25.0, key2.clone(), "other", 100.0, 0.05, 200.0, false)
            .is_none());
        assert!(ledger
            .record_pre_update(31.0, key2, "other", 100.0, 0.05, 200.0, false)
            .is_some());
        assert_eq!(ledger.misses_suppressed, 2);
        assert_eq!(ledger.buckets.get(&key).unwrap().extrapolation_count, 1);
    }

    #[test]
    fn switch_audit_classifies_cancelled_and_inconclusive() {
        let mut ledger = AuditLedger::new();
        for reason in [AuditReleaseReason::Prompt, AuditReleaseReason::Borrow, AuditReleaseReason::Manual] {
            let rec = ledger.record_switch_audit(1.0, 1, "P12+P34", "T4", reason, 5.0, -10.0, 1.0, 0.0, 0.0, 0.0, 0.0);
            assert_eq!(rec.verdict, SwitchAuditVerdict::Cancelled);
        }
        assert_eq!(ledger.switches_wrong, 0);
        assert_eq!(ledger.switches_cancelled, 3);

        let inc = ledger.record_switch_audit(2.0, 2, "P12+P34", "T4", AuditReleaseReason::Demand, 5.0, 1.0, 1.0, 0.5, 10.0, 20.0, 0.0);
        assert_eq!(inc.verdict, SwitchAuditVerdict::InconclusiveHighUncertainty);
        let right = ledger.record_switch_audit(3.0, 3, "P12+P34", "T4", AuditReleaseReason::Demand, 5.0, 3.0, 1.0, 0.5, 10.0, 20.0, 0.0);
        assert_eq!(right.verdict, SwitchAuditVerdict::Right);
        let wrong = ledger.record_switch_audit(4.0, 4, "P12+P34", "T4", AuditReleaseReason::Demand, 5.0, -3.0, 1.0, 0.5, 10.0, 20.0, 0.0);
        assert_eq!(wrong.verdict, SwitchAuditVerdict::Wrong);
    }
}
