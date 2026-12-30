//! Repeat-session zero-cache-hit anomaly detector.
//!
//! Watches clean 2xx POST completions with a stable session key and `prompt_tokens >= min_prompt_tokens`.
//! The first turn for a `(session_id, group)` pair is treated as a normal cold seed. Subsequent
//! turns on the same `(session_id, group)` with the same model within `session_window_s` are
//! expected to reuse cached prefix tokens: `threshold` consecutive repeat turns with
//! `cached_tokens == 0` raise a per-group anomaly that auto-clears on the first repeat hit
//! (`cached_tokens > 0`) or after `alert_ttl_s` of quiet.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

const DEFAULT_MIN_PROMPT_TOKENS: u64 = 4096;
const DEFAULT_CONSECUTIVE_MISS_THRESHOLD: u64 = 3;
const DEFAULT_SESSION_WINDOW_S: f64 = 1800.0;
const DEFAULT_ALERT_TTL_S: f64 = 1800.0;
const MAX_TRACKED_SESSIONS: usize = 512;

#[derive(Debug, Clone)]
struct SeenSession {
    model: Option<String>,
    last_ts: f64,
}

#[derive(Debug, Clone, Default)]
struct GroupAnomalyState {
    consecutive_misses: u64,
    uncached_tokens: u64,
    since_ts: Option<f64>,
    last_ts: f64,
    last_prompt_tokens: u64,
    last_model: Option<String>,
}

/// Pure in-memory tracker (no background thread or timer; stale entries expire on read/write).
#[derive(Debug)]
pub struct CacheAnomalyTracker {
    min_prompt_tokens: u64,
    threshold: u64,
    session_window_s: f64,
    alert_ttl_s: f64,
    sessions: HashMap<(String, String), SeenSession>,
    groups: BTreeMap<String, GroupAnomalyState>,
}

impl Default for CacheAnomalyTracker {
    fn default() -> Self {
        Self::new(
            DEFAULT_MIN_PROMPT_TOKENS,
            DEFAULT_CONSECUTIVE_MISS_THRESHOLD,
            DEFAULT_SESSION_WINDOW_S,
            DEFAULT_ALERT_TTL_S,
        )
    }
}

impl CacheAnomalyTracker {
    pub fn new(
        min_prompt_tokens: u64,
        threshold: u64,
        session_window_s: f64,
        alert_ttl_s: f64,
    ) -> Self {
        Self {
            min_prompt_tokens,
            threshold: threshold.max(1),
            session_window_s: session_window_s.max(1.0),
            alert_ttl_s: alert_ttl_s.max(1.0),
            sessions: HashMap::new(),
            groups: BTreeMap::new(),
        }
    }

    pub fn record_completion(
        &mut self,
        ts: f64,
        group: &str,
        session_id: &str,
        model: Option<&str>,
        prompt_tokens: u64,
        cached_tokens: u64,
    ) {
        if group.is_empty() || session_id.is_empty() || prompt_tokens < self.min_prompt_tokens {
            return;
        }
        self.prune_stale(ts);

        let key = (session_id.to_string(), group.to_string());
        let is_repeat = self.sessions.get(&key).is_some_and(|prev| {
            (ts - prev.last_ts) <= self.session_window_s
                && match (&prev.model, model) {
                    (Some(a), Some(b)) => a == b,
                    _ => true,
                }
        });

        self.sessions.insert(
            key,
            SeenSession {
                model: model.map(str::to_string),
                last_ts: ts,
            },
        );
        if self.sessions.len() > MAX_TRACKED_SESSIONS {
            // Drop the oldest half so memory stays bounded under high-churn workloads.
            let mut by_ts: Vec<(f64, (String, String))> = self
                .sessions
                .iter()
                .map(|(k, v)| (v.last_ts, k.clone()))
                .collect();
            by_ts.sort_by(|a, b| a.0.total_cmp(&b.0));
            let drop_n = self.sessions.len() - MAX_TRACKED_SESSIONS / 2;
            for (_, k) in by_ts.into_iter().take(drop_n) {
                self.sessions.remove(&k);
            }
        }

        if !is_repeat {
            // First turn for (session, group) is expected to be cold; do not count as a miss,
            // though a warm hit on a migrated/shared prefix still proves cache health.
            if cached_tokens > 0 {
                self.groups.remove(group);
            }
            return;
        }

        if cached_tokens > 0 {
            self.groups.remove(group);
            return;
        }

        let entry = self.groups.entry(group.to_string()).or_default();
        if entry.consecutive_misses == 0 {
            entry.since_ts = Some(ts);
        }
        entry.consecutive_misses = entry.consecutive_misses.saturating_add(1);
        entry.uncached_tokens = entry.uncached_tokens.saturating_add(prompt_tokens);
        entry.last_ts = ts;
        entry.last_prompt_tokens = prompt_tokens;
        entry.last_model = model.map(str::to_string);
    }

    fn prune_stale(&mut self, now: f64) {
        let win = self.session_window_s;
        self.sessions.retain(|_, v| (now - v.last_ts) <= win);
        let ttl = self.alert_ttl_s;
        self.groups.retain(|_, g| (now - g.last_ts) <= ttl);
    }

    pub fn active_group_names(&mut self, now: f64) -> Vec<String> {
        self.prune_stale(now);
        self.groups
            .iter()
            .filter(|(_, g)| g.consecutive_misses >= self.threshold)
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub fn snapshot(&mut self, now: f64) -> Value {
        self.prune_stale(now);
        let mut active_groups = serde_json::Map::new();
        for (name, g) in &self.groups {
            if g.consecutive_misses < self.threshold {
                continue;
            }
            active_groups.insert(
                name.clone(),
                json!({
                    "consecutive_misses": g.consecutive_misses,
                    "uncached_tokens": g.uncached_tokens,
                    "last_prompt_tokens": g.last_prompt_tokens,
                    "last_model": g.last_model,
                    "since_ts": g.since_ts,
                    "last_ts": g.last_ts,
                }),
            );
        }
        let active = !active_groups.is_empty();
        json!({
            "active": active,
            "threshold": self.threshold,
            "min_prompt_tokens": self.min_prompt_tokens,
            "groups": Value::Object(active_groups),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cold_first_turns_never_trigger_alert() {
        let mut t = CacheAnomalyTracker::default();
        for i in 0..10 {
            t.record_completion(
                1000.0 + i as f64,
                "S1",
                &format!("sess-{i}"),
                Some("ds41"),
                50_000,
                0,
            );
        }
        let snap = t.snapshot(1020.0);
        assert_eq!(snap["active"], json!(false));
        assert!(t.active_group_names(1020.0).is_empty());
    }

    #[test]
    fn three_repeat_zero_hits_trigger_and_single_hit_clears() {
        let mut t = CacheAnomalyTracker::default();
        // Cold seed (ignored as anomaly)
        t.record_completion(1000.0, "S1", "sess-a", Some("ds41"), 50_000, 0);
        t.record_completion(1010.0, "S1", "sess-a", Some("ds41"), 51_000, 0);
        t.record_completion(1020.0, "S1", "sess-a", Some("ds41"), 52_000, 0);
        assert_eq!(t.snapshot(1021.0)["active"], json!(false));

        t.record_completion(1030.0, "S1", "sess-a", Some("ds41"), 53_000, 0);
        let snap = t.snapshot(1031.0);
        assert_eq!(snap["active"], json!(true));
        assert_eq!(snap["groups"]["S1"]["consecutive_misses"], json!(3));
        assert_eq!(
            snap["groups"]["S1"]["uncached_tokens"],
            json!(51_000 + 52_000 + 53_000)
        );
        assert_eq!(snap["groups"]["S1"]["last_prompt_tokens"], json!(53_000));
        assert_eq!(snap["groups"]["S1"]["last_model"], json!("ds41"));
        assert_eq!(t.active_group_names(1031.0), vec!["S1".to_string()]);

        t.record_completion(1040.0, "S1", "sess-a", Some("ds41"), 54_000, 53_000);
        assert_eq!(t.snapshot(1041.0)["active"], json!(false));
        assert!(t.active_group_names(1041.0).is_empty());
    }

    #[test]
    fn short_prompts_and_model_switches_do_not_trigger() {
        let mut t = CacheAnomalyTracker::default();
        // Short prompts (< 4096) ignored completely.
        for i in 0..6 {
            t.record_completion(1000.0 + i as f64, "S1", "sess-short", Some("ds41"), 2048, 0);
        }
        assert_eq!(t.snapshot(1010.0)["active"], json!(false));

        // Switching models on the same session resets repeat check.
        t.record_completion(1000.0, "S2", "sess-sw", Some("m1"), 10_000, 0);
        t.record_completion(1010.0, "S2", "sess-sw", Some("m2"), 10_000, 0);
        t.record_completion(1020.0, "S2", "sess-sw", Some("m1"), 10_000, 0);
        t.record_completion(1030.0, "S2", "sess-sw", Some("m2"), 10_000, 0);
        assert_eq!(t.snapshot(1035.0)["active"], json!(false));
    }

    #[test]
    fn stale_anomaly_expires_after_ttl() {
        let mut t = CacheAnomalyTracker::new(4096, 2, 600.0, 300.0);
        t.record_completion(1000.0, "S4", "sess-ttl", Some("ds41"), 10_000, 0);
        t.record_completion(1010.0, "S4", "sess-ttl", Some("ds41"), 11_000, 0);
        t.record_completion(1020.0, "S4", "sess-ttl", Some("ds41"), 12_000, 0);
        assert_eq!(t.active_group_names(1025.0), vec!["S4".to_string()]);
        assert_eq!(t.snapshot(1025.0)["active"], json!(true));
        // /health calls active_group_names without snapshot; verify it prunes past alert_ttl_s.
        assert!(t.active_group_names(1325.0).is_empty());
        assert_eq!(t.snapshot(1325.0)["active"], json!(false));
    }

    #[test]
    fn single_cached_token_and_cold_hit_clear_and_session_map_stays_bounded() {
        let mut t = CacheAnomalyTracker::new(4096, 1, 600.0, 300.0);
        t.record_completion(1000.0, "S1", "s1", Some("ds41"), 10_000, 0);
        t.record_completion(1010.0, "S1", "s1", Some("ds41"), 10_000, 0);
        assert_eq!(t.active_group_names(1011.0), vec!["S1".to_string()]);
        t.record_completion(1015.0, "S1", "s1", Some("ds41"), 10_000, 1);
        assert!(t.active_group_names(1016.0).is_empty());

        t.record_completion(1020.0, "S1", "s1", Some("ds41"), 10_000, 0);
        assert_eq!(t.active_group_names(1021.0), vec!["S1".to_string()]);
        // First turn of another session with cached_tokens > 0 proves cache health and clears S1.
        t.record_completion(1025.0, "S1", "s2-warm", Some("ds41"), 10_000, 5000);
        assert!(t.active_group_names(1026.0).is_empty());

        for i in 0..(MAX_TRACKED_SESSIONS + 64) {
            t.record_completion(
                2000.0 + (i as f64) * 0.01,
                "S2",
                &format!("churn-{i}"),
                Some("ds41"),
                10_000,
                0,
            );
        }
        assert!(t.sessions.len() <= MAX_TRACKED_SESSIONS);
    }
}
