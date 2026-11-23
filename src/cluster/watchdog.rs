//! ProgressWatchdog stall detector and atomic restart.<box> writer (owned by V2-U7).

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use crate::cluster::internal::{http_json_request};
#[cfg(test)]
use crate::cluster::internal::http_json_on_io;
use crate::cluster::switcher::{default_clock, write_atomic_if_absent, Clock, SwitchController};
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

#[derive(Debug, Clone, Copy)]
struct SeenProgress {
    progress_sum: u64,
    last_fetched_at: f64,
    stall_since: f64,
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
        }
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

    async fn sample_backend(&self, b: &BackendSpec, now: f64) -> Option<RawProgressCounters> {
        let last_fetched_at = {
            self.seen
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&b.name)
                .map(|s| s.last_fetched_at)
        };

        if let Some(sampler) = &self.sampler {
            if let Some(c) = sampler.raw_progress(&b.name) {
                let advanced = last_fetched_at.is_none_or(|prev| c.fetched_at > prev);
                if c.fetched_at > 0.0 && advanced {
                    return Some(c);
                }
                // Stale `fetched_at`: ignore unless stale past 3x poll_s and HTTP fallback succeeds.
                let stale_threshold = (self.config.poll_s.max(1.0)) * 3.0;
                if self.http_fallback && (now - c.fetched_at) > stale_threshold {
                    if let Some(http_c) = self.fetch_metrics_http(b, now).await {
                        return Some(http_c);
                    }
                }
                return None;
            }
            if self.http_fallback {
                return self.fetch_metrics_http(b, now).await;
            }
            return None;
        }

        if self.http_fallback {
            self.fetch_metrics_http(b, now).await
        } else {
            None
        }
    }

    fn evaluate_stall(&self, backend_name: &str, c: RawProgressCounters, now: f64) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        let Some(last) = seen.get_mut(backend_name) else {
            seen.insert(
                backend_name.to_string(),
                SeenProgress {
                    progress_sum: c.progress_sum,
                    last_fetched_at: c.fetched_at,
                    stall_since: now,
                },
            );
            return false;
        };

        if c.fetched_at <= last.last_fetched_at {
            return false;
        }
        last.last_fetched_at = c.fetched_at;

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

    /// Run a single watchdog check across all backends, returning names of stalled backends.
    pub async fn check_once(&self) -> Vec<String> {
        let mut stalled = Vec::new();
        for b in &self.backends {
            let now = (self.clock)();
            let Some(counters) = self.sample_backend(b, now).await else {
                continue;
            };
            if !self.evaluate_stall(&b.name, counters, now) {
                continue;
            }
            stalled.push(b.name.clone());
            self.host.mark_down(&b.name);
            self.host.invalidate_prompt_credit(&b.name);
            let box_name = self.box_of(b);
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "progress_stall",
                "level": "error",
                "group": b.name,
                "box": box_name,
                "inflight": counters.inflight,
                "prefilling": counters.prefilling,
                "progress_sum": counters.progress_sum,
            }));

            let n = self
                .switcher
                .as_ref()
                .map(|sw| sw.layout_mode_n().1)
                .unwrap_or(0);
            self.write_restart_marker(b, n);

            if let Some(sw) = &self.switcher {
                if sw.leader_name() == b.name {
                    sw.leader_stalled_async("progress stalled").await;
                    self.host.on_leader_stalled("progress stalled");
                }
            }
        }
        stalled
    }

    /// Background watchdog poll loop until `shutdown` resolves.
    pub async fn run_until(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let interval = Duration::from_secs_f64(self.config.poll_s.max(0.1));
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
    }
}
