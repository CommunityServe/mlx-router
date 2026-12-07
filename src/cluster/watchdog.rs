//! ProgressWatchdog stall detector and atomic restart.<box> writer (owned by V2-U7).

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use crate::cluster::internal::{http_json_request};
#[cfg(test)]
use crate::cluster::internal::http_json_on_io;
use crate::cluster::switcher::{default_clock, write_atomic_if_absent, Clock, StallScope, SwitchController};
use crate::types::{unix_now_s, BackendSpec, RawProgressCounters, SamplerApi, WatchdogConfig};

/// Host callbacks decoupling `ProgressWatchdog` from `RouterCore`.
pub trait WatchdogHost: Send + Sync {
    fn mark_down(&self, _backend_name: &str) {}
    fn invalidate_prompt_credit(&self, _backend_name: &str) {}
    fn on_leader_stalled(&self, _reason: &str) {}
    fn log_event(&self, event: Value) {
        if let Ok(line) = serde_json::to_string(&event) {
            println!("{line}");
        }
    }
}

/// Default no-op host logging structured JSON events to stdout.
#[derive(Debug, Default)]
pub struct DefaultWatchdogHost;

impl WatchdogHost for DefaultWatchdogHost {}

#[derive(Debug, Clone)]
struct SeenProgress {
    progress_sum: u64,
    last_sampler_fetched_at: Option<f64>,
    last_sampler_seen_at: Option<f64>,
    stall_since: f64,
    /// What the backend led when this history began. A stall is timed within one scope only.
    scope: Option<StallScope>,
}

#[derive(Debug, Clone, Copy)]
struct SampledProgress {
    counters: RawProgressCounters,
    from_http: bool,
}

/// Detects frozen token progress counters while requests are in flight (Carbon finding #6).
///
/// Uses `SamplerApi::raw_progress` with optional fallback HTTP `GET /metrics.json` fetch when
/// sampler is unavailable or stale. Checks `fetched_at` advanced AND `inflight > 0` AND
/// `progress_sum` unchanged for `prefill_stall_s` (300 s) or `stall_s` (120 s).
pub struct ProgressWatchdog {
    backends: Vec<BackendSpec>,
    layout_dir: PathBuf,
    members: BTreeMap<String, Vec<String>>,
    config: WatchdogConfig,
    sampler: Option<Arc<dyn SamplerApi>>,
    switcher: Option<Arc<SwitchController>>,
    host: Arc<dyn WatchdogHost>,
    api_key: Option<String>,
    clock: Clock,
    http_fallback: bool,
    seen: Mutex<HashMap<String, SeenProgress>>,
    stalls: AtomicU64,
    leader_stalls: AtomicU64,
    restarts: AtomicU64,
}

impl ProgressWatchdog {
    /// Construct a new `ProgressWatchdog`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        backends: Vec<BackendSpec>,
        layout_dir: impl Into<PathBuf>,
        members: BTreeMap<String, Vec<String>>,
        config: WatchdogConfig,
        sampler: Option<Arc<dyn SamplerApi>>,
        switcher: Option<Arc<SwitchController>>,
        host: Arc<dyn WatchdogHost>,
        api_key: Option<String>,
    ) -> Self {
        Self {
            backends,
            layout_dir: layout_dir.into(),
            members,
            config,
            sampler,
            switcher,
            host,
            api_key,
            clock: default_clock(),
            http_fallback: true,
            seen: Mutex::new(HashMap::new()),
            stalls: AtomicU64::new(0),
            leader_stalls: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
        }
    }

    /// Total restarts ordered or written by this watchdog.
    pub fn restarts(&self) -> u64 {
        self.restarts.load(Ordering::Relaxed)
    }

    /// Total stalls detected by this watchdog.
    pub fn stalls(&self) -> u64 {
        self.stalls.load(Ordering::Relaxed)
    }

    /// Total TP4 leader stalls detected by this watchdog.
    pub fn leader_stalls(&self) -> u64 {
        self.leader_stalls.load(Ordering::Relaxed)
    }

    /// Snapshot for `/stats.json["cluster"]["watchdog"]`.
    pub fn stats(&self) -> Value {
        json!({
            "enabled": self.config.enabled,
            "poll_s": self.config.poll_s,
            "stall_s": self.config.stall_s,
            "prefill_stall_s": self.config.prefill_stall_s,
            "stalls": self.stalls.load(Ordering::Relaxed),
            "leader_stalls": self.leader_stalls.load(Ordering::Relaxed),
            "restarts": self.restarts.load(Ordering::Relaxed),
        })
    }

    /// Override clock (primarily for deterministic testing).
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Enable or disable HTTP `/metrics.json` fallback when sampler is absent or stale.
    pub fn with_http_fallback(mut self, enabled: bool) -> Self {
        self.http_fallback = enabled;
        self
    }

    fn box_of(&self, b: &BackendSpec) -> String {
        if let Some(boxes) = self.members.get(&b.name) {
            if let Some(first) = boxes.first() {
                if !first.is_empty() {
                    return first.clone();
                }
            }
        }
        if !b.box_name.is_empty() {
            b.box_name.clone()
        } else {
            b.name.clone()
        }
    }

    /// Parse `RawProgressCounters` from a `/metrics.json` payload matching `ds41-router.py:3686-3692`.
    pub fn read_metrics_counters(v: &Value, fetched_at: f64) -> Option<RawProgressCounters> {
        let obj = v.as_object()?;
        let counters = obj.get("counters").and_then(|c| c.as_object());
        let gauges = obj.get("gauges").and_then(|g| g.as_object());
        let get_u64 = |map: Option<&serde_json::Map<String, Value>>, key: &str| -> u64 {
            map.and_then(|m| m.get(key))
                .and_then(|val| val.as_u64())
                .unwrap_or(0)
        };
        let inflight =
            get_u64(gauges, "requests_running").saturating_add(get_u64(gauges, "requests_waiting"));
        let prefilling = get_u64(gauges, "requests_prefilling");
        let progress_sum = get_u64(counters, "generation_tokens_total")
            .saturating_add(get_u64(counters, "prefill_tokens_total"))
            .saturating_add(get_u64(gauges, "generation_tokens_live"))
            .saturating_add(get_u64(gauges, "prefill_tokens_live"));
        Some(RawProgressCounters {
            fetched_at,
            inflight,
            prefilling,
            progress_sum,
        })
    }

    async fn fetch_metrics_http(&self, b: &BackendSpec, now: f64) -> Option<RawProgressCounters> {
        if b.scheme != "http" {
            return None;
        }
        let (status, val, _) = http_json_request(
            &b.addr(),
            &b.addr(),
            "GET",
            "/metrics.json",
            self.api_key.as_deref(),
            None,
            Duration::from_secs(2),
        )
        .await;
        if status != 200 {
            return None;
        }
        val.as_ref().and_then(|v| Self::read_metrics_counters(v, now))
    }

    async fn sample_backend(&self, b: &BackendSpec, now: f64) -> Option<SampledProgress> {
        let (last_sampler_fetched_at, last_sampler_seen_at) = {
            let guard = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            match guard.get(&b.name) {
                Some(s) => (s.last_sampler_fetched_at, s.last_sampler_seen_at),
                None => (None, None),
            }
        };

        if let Some(sampler) = &self.sampler {
            if let Some(c) = sampler.raw_progress(&b.name) {
                let advanced = last_sampler_fetched_at.is_none_or(|prev| c.fetched_at > prev);
                if c.fetched_at > 0.0 && advanced {
                    return Some(SampledProgress {
                        counters: c,
                        from_http: false,
                    });
                }
                // Stale or zero `fetched_at`: measure staleness strictly against the last
                // fresh sampler sample on the watchdog's own clock so HTTP fallback polls
                // every tick once stale (without resetting the stale timer) and never mixes epochs.
                let stale_threshold = (self.config.poll_s.max(1.0)) * 3.0;
                let stale_elapsed = last_sampler_seen_at
                    .map(|t| now - t)
                    .unwrap_or(f64::INFINITY);
                if self.http_fallback && stale_elapsed > stale_threshold {
                    if let Some(http_c) = self.fetch_metrics_http(b, now).await {
                        return Some(SampledProgress {
                            counters: http_c,
                            from_http: true,
                        });
                    }
                }
                return None;
            }
            if self.http_fallback {
                return self.fetch_metrics_http(b, now).await.map(|counters| {
                    SampledProgress {
                        counters,
                        from_http: true,
                    }
                });
            }
            return None;
        }

        if self.http_fallback {
            self.fetch_metrics_http(b, now)
                .await
                .map(|counters| SampledProgress {
                    counters,
                    from_http: true,
                })
        } else {
            None
        }
    }

    /// What a stall of `b` belongs to right now: the group it leads, or its own role.
    fn scope_of(&self, b: &BackendSpec) -> Option<StallScope> {
        self.switcher.as_ref().and_then(|sw| sw.stall_scope(&b.name))
    }

    fn forget(&self, backend_name: &str) {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).remove(backend_name);
    }

    fn evaluate_stall(
        &self,
        backend_name: &str,
        sample: SampledProgress,
        now: f64,
        scope: &Option<StallScope>,
    ) -> bool {
        let c = sample.counters;
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        let same_scope = seen.get(backend_name).is_some_and(|last| last.scope == *scope);
        if !same_scope {
            seen.insert(
                backend_name.to_string(),
                SeenProgress {
                    progress_sum: c.progress_sum,
                    last_sampler_fetched_at: (!sample.from_http).then_some(c.fetched_at),
                    last_sampler_seen_at: (!sample.from_http).then_some(now),
                    stall_since: now,
                    scope: scope.clone(),
                },
            );
            return false;
        }
        let Some(last) = seen.get_mut(backend_name) else {
            return false;
        };

        if !sample.from_http {
            if last
                .last_sampler_fetched_at
                .is_some_and(|prev| c.fetched_at <= prev)
            {
                return false;
            }
            last.last_sampler_fetched_at = Some(c.fetched_at);
            last.last_sampler_seen_at = Some(now);
        }

        if c.inflight == 0 || c.progress_sum != last.progress_sum {
            last.progress_sum = c.progress_sum;
            last.stall_since = now;
            return false;
        }

        let limit_s = if c.prefilling > 0 {
            self.config.prefill_stall_s
        } else {
            self.config.stall_s
        };
        if now - last.stall_since >= limit_s {
            last.stall_since = now;
            return true;
        }
        false
    }

    fn write_restart_marker(&self, b: &BackendSpec, n: u64) -> bool {
        let box_name = self.box_of(b);
        let path = self.layout_dir.join(format!("restart.{box_name}"));
        let content = format!(
            "ts={}\nn={n}\nreason=progress_stall\n",
            unix_now_s() as u64
        );
        match write_atomic_if_absent(&path, &content) {
            Ok(true) => {
                self.restarts.fetch_add(1, Ordering::Relaxed);
                self.host.log_event(json!({
                    "ts": unix_now_s(),
                    "event": "restart_ordered",
                    "box": box_name,
                    "reason": "progress_stall",
                    "N": n,
                }));
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.host.log_event(json!({
                    "ts": unix_now_s(),
                    "event": "restart_order_failed",
                    "box": box_name,
                    "error": e,
                }));
                false
            }
        }
    }

    fn record_stall(&self, b: &BackendSpec, counters: RawProgressCounters) {
        self.stalls.fetch_add(1, Ordering::Relaxed);
        self.host.mark_down(&b.name);
        self.host.invalidate_prompt_credit(&b.name);
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "progress_stall",
            "level": "error",
            "group": b.name,
            "box": self.box_of(b),
            "inflight": counters.inflight,
            "prefilling": counters.prefilling,
            "progress_sum": counters.progress_sum,
        }));
    }

    fn restarts_ordered_by(sw: &SwitchController) -> u64 {
        sw.stats().get("restarts_ordered").and_then(|v| v.as_u64()).unwrap_or(0)
    }

    /// Run a single watchdog check across all backends, returning names of stalled backends.
    /// A stall is timed and acted on within one layout scope: the scope is read before the
    /// sample, a sample taken across a layout change is dropped, and the backend is marked
    /// down only once the controller confirms the stall belongs to the layout that still stands.
    pub async fn check_once(&self) -> Vec<String> {
        let mut stalled = Vec::new();
        for b in &self.backends {
            let now = (self.clock)();
            let scope = self.scope_of(b);
            let Some(sample) = self.sample_backend(b, now).await else {
                continue;
            };
            if self.scope_of(b) != scope {
                self.forget(&b.name);
                continue;
            }
            let counters = sample.counters;
            if !self.evaluate_stall(&b.name, sample, now, &scope) {
                continue;
            }
            let n = self
                .switcher
                .as_ref()
                .map(|sw| sw.layout_mode_n().1)
                .unwrap_or(0);

            let Some((sw, scope)) = self.switcher.as_ref().zip(scope) else {
                self.record_stall(b, counters);
                stalled.push(b.name.clone());
                self.write_restart_marker(b, n);
                continue;
            };
            // Do NOT write restart.<box> before the controller hears of the stall: in TP4 mode,
            // SwitchController::order_restart writes it atomically and increments restarts_ordered.
            let leads = !matches!(scope, StallScope::Member { .. });
            let before = Self::restarts_ordered_by(sw);
            // The controller runs these under its transition lock, once it has confirmed the
            // box still holds the role the stall was seen in. A box that leads nothing gets
            // its restart order there too: no layout change can slip in ahead of it.
            let act = || {
                self.record_stall(b, counters);
                if !leads {
                    self.write_restart_marker(b, n);
                }
            };
            let owned = sw.member_stalled_async(&b.name, scope, "progress stalled", act).await;
            if !owned {
                // The box changed role while this report waited: it has drained and re-formed
                // since, so nothing here describes the layout that stands.
                self.forget(&b.name);
                continue;
            }
            stalled.push(b.name.clone());
            if !leads {
                continue;
            }
            self.leader_stalls.fetch_add(1, Ordering::Relaxed);
            self.host.on_leader_stalled("progress stalled");
            let ordered_by_sw = Self::restarts_ordered_by(sw).saturating_sub(before);
            if ordered_by_sw > 0 {
                self.restarts.fetch_add(ordered_by_sw, Ordering::Relaxed);
            } else {
                // In TP1 mode leader_stalled_async returns early without writing restart.<box>.
                self.write_restart_marker(b, n);
            }
        }
        stalled
    }

    /// Background watchdog poll loop until `shutdown` resolves.
    pub async fn run_until(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let interval = crate::util::safe_duration_secs(
            self.config.poll_s,
            0.1,
            crate::util::MAX_SAFE_DURATION_SECS,
        );
        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {
                    let _ = self.check_once().await;
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::admission::AdmissionQueue;
    use crate::cluster::internal::InternalClient;
    use crate::cluster::switcher::DefaultSwitchHost;
    use crate::types::{NodeMetrics, SwitcherConfig};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct MockSampler {
        data: Mutex<HashMap<String, RawProgressCounters>>,
    }

    impl MockSampler {
        fn new() -> Self {
            Self {
                data: Mutex::new(HashMap::new()),
            }
        }

        fn set(&self, name: &str, c: RawProgressCounters) {
            self.data.lock().unwrap().insert(name.to_string(), c);
        }
    }

    impl SamplerApi for MockSampler {
        fn snapshot(&self) -> Value {
            json!({})
        }
        fn node_metrics(&self, _box_name: &str) -> Option<NodeMetrics> {
            None
        }
        fn raw_progress(&self, backend_name: &str) -> Option<RawProgressCounters> {
            self.data.lock().unwrap().get(backend_name).copied()
        }
    }

    struct TestWatchdogHost {
        down: Mutex<Vec<String>>,
        events: Mutex<Vec<Value>>,
        leader_stalls: Mutex<Vec<String>>,
    }

    impl TestWatchdogHost {
        fn new() -> Self {
            Self {
                down: Mutex::new(Vec::new()),
                events: Mutex::new(Vec::new()),
                leader_stalls: Mutex::new(Vec::new()),
            }
        }
    }

    impl WatchdogHost for TestWatchdogHost {
        fn mark_down(&self, backend_name: &str) {
            self.down.lock().unwrap().push(backend_name.to_string());
        }
        fn on_leader_stalled(&self, reason: &str) {
            self.leader_stalls.lock().unwrap().push(reason.to_string());
        }
        fn log_event(&self, event: Value) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn backend_s1(port: u16) -> BackendSpec {
        BackendSpec {
            name: "S1".to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: "studio1".to_string(),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    fn watchdog_cfg() -> WatchdogConfig {
        WatchdogConfig {
            enabled: true,
            poll_s: 5.0,
            stall_s: 120.0,
            prefill_stall_s: 300.0,
        }
    }

    #[tokio::test]
    async fn decode_stall_120s_progress_reset_and_atomic_restart_dedup() {
        let dir = TempDir::new().unwrap();
        let sampler = Arc::new(MockSampler::new());
        let host = Arc::new(TestWatchdogHost::new());
        let now = Arc::new(Mutex::new(1000.0f64));
        let now_ref = now.clone();
        let clock: Clock = Arc::new(move || *now_ref.lock().unwrap());

        let wd = ProgressWatchdog::new(
            vec![backend_s1(9)],
            dir.path(),
            BTreeMap::new(),
            watchdog_cfg(),
            Some(sampler.clone()),
            None,
            host.clone(),
            None,
        )
        .with_clock(clock)
        .with_http_fallback(false);

        // Initial sample at t=1000
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1000.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 100,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // 100s later, unchanged -> not stalled yet
        *now.lock().unwrap() = 1100.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1100.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 100,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // Progress advances at t=1110 -> resets stall timer!
        *now.lock().unwrap() = 1110.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1110.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 105,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // 119s after reset (t=1229) -> still not stalled
        *now.lock().unwrap() = 1229.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1229.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 105,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // 120s after reset (t=1230) -> decode stall fires!
        *now.lock().unwrap() = 1230.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1230.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 105,
            },
        );
        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert_eq!(host.down.lock().unwrap().as_slice(), &["S1"]);

        let restart_path = dir.path().join("restart.studio1");
        assert!(restart_path.exists());
        let first_content = std::fs::read_to_string(&restart_path).unwrap();
        assert!(first_content.contains("reason=progress_stall"));

        // Second stall another 120s later does not overwrite existing restart.<box> (dedup)
        *now.lock().unwrap() = 1350.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 1350.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 105,
            },
        );
        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert_eq!(std::fs::read_to_string(&restart_path).unwrap(), first_content);
        let ordered_count = host
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e["event"] == "restart_ordered")
            .count();
        assert_eq!(ordered_count, 1);
    }

    #[tokio::test]
    async fn prefill_stall_300s_and_stale_fetched_at_ignored() {
        let dir = TempDir::new().unwrap();
        let sampler = Arc::new(MockSampler::new());
        let host = Arc::new(TestWatchdogHost::new());
        let now = Arc::new(Mutex::new(2000.0f64));
        let now_ref = now.clone();
        let clock: Clock = Arc::new(move || *now_ref.lock().unwrap());

        let wd = ProgressWatchdog::new(
            vec![backend_s1(9)],
            dir.path(),
            BTreeMap::new(),
            watchdog_cfg(),
            Some(sampler.clone()),
            None,
            host.clone(),
            None,
        )
        .with_clock(clock)
        .with_http_fallback(false);

        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 2000.0,
                inflight: 1,
                prefilling: 1,
                progress_sum: 50,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // Stale fetched_at (still 2000.0) even 500s later MUST be ignored!
        *now.lock().unwrap() = 2500.0;
        assert!(wd.check_once().await.is_empty());
        assert!(!dir.path().join("restart.studio1").exists());

        // Reset at t=2500 with advancing fetched_at & changed progress
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 2500.0,
                inflight: 1,
                prefilling: 1,
                progress_sum: 51,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // At 150s (past 120s decode, below 300s prefill): must NOT stall while prefilling > 0
        *now.lock().unwrap() = 2650.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 2650.0,
                inflight: 1,
                prefilling: 1,
                progress_sum: 51,
            },
        );
        assert!(wd.check_once().await.is_empty());

        // At 300s (t=2800): prefill stall fires!
        *now.lock().unwrap() = 2800.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 2800.0,
                inflight: 1,
                prefilling: 1,
                progress_sum: 51,
            },
        );
        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert!(dir.path().join("restart.studio1").exists());
    }

    #[tokio::test]
    async fn http_fallback_metrics_json_and_switcher_leader_stalled() {
        let dir = TempDir::new().unwrap();
        let metrics_body = serde_json::json!({
            "gauges": {
                "requests_running": 1,
                "requests_waiting": 0,
                "requests_prefilling": 0,
                "generation_tokens_live": 10,
                "prefill_tokens_live": 20
            },
            "counters": {
                "generation_tokens_total": 100,
                "prefill_tokens_total": 200
            }
        })
        .to_string();

        // Test HTTP /metrics.json parsing via in-memory hyper duplex stream
        let (client_io, mut server_io) = tokio::io::duplex(8192);
        let body_clone = metrics_body.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let _ = server_io.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body_clone.len(),
                body_clone
            );
            let _ = server_io.write_all(resp.as_bytes()).await;
        });
        let (status, val, _) = http_json_on_io(
            client_io,
            "127.0.0.1:11300",
            "GET",
            "/metrics.json",
            None,
            None,
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(status, 200);
        let c1 = ProgressWatchdog::read_metrics_counters(&val.unwrap(), 3000.0).unwrap();
        assert_eq!(c1.inflight, 1);
        assert_eq!(c1.prefilling, 0);
        assert_eq!(c1.progress_sum, 330);

        // Verify ProgressWatchdog notifies SwitchController::leader_stalled when leader stalls
        let now = Arc::new(Mutex::new(3000.0f64));
        let now_ref = now.clone();
        let clock: Clock = Arc::new(move || *now_ref.lock().unwrap());

        let b1 = backend_s1(9);
        let sw = Arc::new(SwitchController::new(
            vec![b1.clone()],
            dir.path(),
            SwitcherConfig {
                enabled: true,
                leader: Some("S1".to_string()),
                up_stable_s: 0.0,
                calm_s: 120.0,
                backoff_s: 120.0,
                hold_max_s: 4.5,
                down_drain_s: 60.0,
                recover_hold_s: 120.0,
                recover_hold_max: 32,
                tp4_floor_mib: 16384,
                hold_s: 30.0,
                tp2_floor_mib: 16384,
                groups: None,
            },
            BTreeMap::new(),
            Arc::new(InternalClient::new(None)),
            Arc::new(AdmissionQueue::default()),
            Arc::new(DefaultSwitchHost),
        ));

        let sampler = Arc::new(MockSampler::new());
        sampler.set("S1", c1);

        let host = Arc::new(TestWatchdogHost::new());
        let wd = ProgressWatchdog::new(
            vec![b1],
            dir.path(),
            BTreeMap::new(),
            watchdog_cfg(),
            Some(sampler.clone()),
            Some(sw),
            host.clone(),
            None,
        )
        .with_clock(clock)
        .with_http_fallback(false);

        assert!(wd.check_once().await.is_empty());
        *now.lock().unwrap() = 3120.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 3120.0,
                ..c1
            },
        );
        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert_eq!(host.leader_stalls.lock().unwrap().as_slice(), &["progress stalled"]);
        assert!(dir.path().join("restart.studio1").exists());
        assert_eq!(wd.restarts(), 1);
        assert_eq!(wd.stats()["restarts"], 1);
    }

    struct Tp4MockBoxState {
        mode: String,
        state: String,
        role: String,
        n: u64,
        peers: u64,
    }

    impl Default for Tp4MockBoxState {
        fn default() -> Self {
            Self {
                mode: "tp1".to_string(),
                state: "idle".to_string(),
                role: "none".to_string(),
                n: 0,
                peers: 0,
            }
        }
    }

    struct Tp4MockInternal {
        boxes: Mutex<HashMap<String, Tp4MockBoxState>>,
    }

    impl Tp4MockInternal {
        fn new(names: &[&str]) -> Self {
            let mut m = HashMap::new();
            for n in names {
                m.insert((*n).to_string(), Tp4MockBoxState::default());
            }
            Self {
                boxes: Mutex::new(m),
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::types::InternalApi for Tp4MockInternal {
        async fn call(
            &self,
            backend: &BackendSpec,
            _method: &str,
            path: &str,
            payload: Option<&Value>,
            _timeout: Duration,
        ) -> (u16, Option<Value>, Option<String>) {
            let arg_n = payload.and_then(|p| p.get("n")).and_then(|v| v.as_u64()).unwrap_or(0);
            let mut boxes = self.boxes.lock().unwrap();
            let entry = boxes.entry(backend.name.clone()).or_default();

            if path.ends_with("/drain") {
                entry.n = arg_n;
                entry.state = "draining".to_string();
            } else if path.ends_with("/tp4") {
                entry.mode = "tp4".to_string();
                entry.state = "formed".to_string();
                entry.role = "leader".to_string();
                entry.n = arg_n;
                entry.peers = 3;
            } else if path.ends_with("/join") {
                entry.mode = "tp4".to_string();
                entry.state = "formed".to_string();
                entry.role = "follower".to_string();
                entry.n = arg_n;
                entry.peers = 3;
            } else if path.ends_with("/abort") || path.ends_with("/release") {
                entry.mode = "tp1".to_string();
                entry.state = "idle".to_string();
                entry.role = "none".to_string();
                entry.peers = 0;
            }

            let mut rep = serde_json::json!({
                "mode": entry.mode,
                "n": entry.n,
                "high_water": entry.n,
                "state": entry.state,
                "role": entry.role,
                "peers": entry.peers,
                "progress": null,
                "quarantined": false,
                "admitting": true,
                "in_flight": 0,
                "stalled_ms": 0,
                "failure": "none",
                "failure_rank": null,
                "clock_ms": 0,
                "room_mib": 32768,
                "build_id": "test-build",
                "cache_rdma": true,
            });
            if path.ends_with("/drain") {
                rep.as_object_mut().unwrap().insert("drained".into(), json!(true));
            }
            (200, Some(rep), None)
        }

        fn current_key(&self) -> Option<String> {
            Some("k".to_string())
        }
    }

    #[tokio::test]
    async fn tp4_leader_stall_increments_restarts_and_switcher_restarts_ordered() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();

        let b1 = backend_s1(9);
        let b2 = BackendSpec {
            name: "S2".to_string(),
            url: "http://127.0.0.1:10".to_string(),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port: 10,
            box_name: "studio2".to_string(),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        };
        let b3 = BackendSpec {
            name: "S3".to_string(),
            url: "http://127.0.0.1:11".to_string(),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port: 11,
            box_name: "studio3".to_string(),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        };
        let b4 = BackendSpec {
            name: "S4".to_string(),
            url: "http://127.0.0.1:12".to_string(),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port: 12,
            box_name: "studio4".to_string(),
            mem_total_gb: Some(512.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        };
        let backends = vec![b1, b2, b3, b4];

        let now = Arc::new(Mutex::new(4000.0f64));
        let now_ref = now.clone();
        let clock: Clock = Arc::new(move || *now_ref.lock().unwrap());

        let sw = Arc::new(
            SwitchController::new(
                backends.clone(),
                dir.path(),
                SwitcherConfig {
                    enabled: true,
                    leader: Some("S1".to_string()),
                    up_stable_s: 0.0,
                    calm_s: 120.0,
                    backoff_s: 120.0,
                    hold_max_s: 4.5,
                    down_drain_s: 60.0,
                    recover_hold_s: 120.0,
                    recover_hold_max: 32,
                    tp4_floor_mib: 16384,
                    hold_s: 30.0,
                    tp2_floor_mib: 16384,
                    groups: None,
                },
                BTreeMap::new(),
                Arc::new(Tp4MockInternal::new(&["S1", "S2", "S3", "S4"])),
                Arc::new(AdmissionQueue::default()),
                Arc::new(DefaultSwitchHost),
            )
            .with_clock(clock.clone()),
        );

        // Step up to TP4 mode.
        sw.tick().await;
        assert_eq!(sw.layout_mode_n().0, "tp4");
        assert_eq!(sw.stats()["restarts_ordered"], 0);

        let sampler = Arc::new(MockSampler::new());
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 4000.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 10,
            },
        );
        let host = Arc::new(TestWatchdogHost::new());
        let wd = ProgressWatchdog::new(
            backends,
            dir.path(),
            BTreeMap::new(),
            watchdog_cfg(),
            Some(sampler.clone()),
            Some(Arc::clone(&sw)),
            host.clone(),
            None,
        )
        .with_clock(clock)
        .with_http_fallback(false);

        assert_eq!(wd.restarts(), 0);
        assert!(wd.check_once().await.is_empty());

        *now.lock().unwrap() = 4125.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 4125.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 10,
            },
        );

        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert!(dir.path().join("restart.studio1").exists());
        // Watchdog must NOT pre-write restart.studio1 before leader_stalled_async,
        // so SwitchController::order_restart succeeds and increments restarts_ordered!
        assert_eq!(sw.stats()["restarts_ordered"], 1);
        assert_eq!(wd.restarts(), 1);
        assert_eq!(wd.stalls(), 1);
        assert_eq!(wd.leader_stalls(), 1);
        assert_eq!(wd.stats()["restarts"], 1);
        assert_eq!(sw.layout_mode_n().0, "tp1");

        // Subsequent duplicate stall when restart.studio1 already exists must NOT increment restarts.
        *now.lock().unwrap() = 4250.0;
        sampler.set(
            "S1",
            RawProgressCounters {
                fetched_at: 4250.0,
                inflight: 1,
                prefilling: 0,
                progress_sum: 10,
            },
        );
        assert_eq!(wd.check_once().await, vec!["S1"]);
        assert_eq!(wd.restarts(), 1);
        assert_eq!(sw.stats()["restarts_ordered"], 1);
    }
}
