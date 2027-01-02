//! Canonical shared types and trait boundaries pinned in V2-U0 so V2-U1..V2-U8 compile cleanly in parallel.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Current Unix timestamp in seconds (f64).
pub fn unix_now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Configuration types matching docs/plan.md §4 + docs/plan-v2.md §5.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppConfig {
    pub listen: String,
    pub title: String,
    pub api_key_env: Option<String>,
    pub api_key_file: Option<String>,
    #[serde(default)]
    pub client_keys_file: Option<String>,
    pub read_timeout_s: f64,
    pub probe_ttl_s: f64,
    pub backends: Vec<BackendConfig>,
    pub sticky: StickyConfig,
    pub request_log: RequestLogConfig,
    pub feed: FeedConfig,
    pub sampler: SamplerConfig,
    pub display: DisplayConfig,
    pub cluster: ClusterConfig,
    #[serde(default)]
    pub stats: StatsConfig,
    #[serde(default)]
    pub sidecar: SidecarConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SidecarConfig {
    pub enabled: bool,
    pub models: Vec<String>,
    pub primary_model: String,
    pub idle_reclaim_s: f64,
    pub backends: BTreeMap<String, String>,
}

impl Default for SidecarConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            models: Vec::new(),
            primary_model: String::new(),
            idle_reclaim_s: 60.0,
            backends: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StatsConfig {
    pub enabled: bool,
    pub db_path: Option<String>,
    pub electricity_usd_per_kwh: f64,
}

impl Default for StatsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            db_path: Some("~/.mlx-router/stats.db".to_string()),
            electricity_usd_per_kwh: 0.15,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BackendConfig {
    pub name: String,
    pub url: String,
    pub box_name: String,
    pub mem_total_gb: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_cores: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StickyConfig {
    pub table_size: usize,
    pub file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RequestLogConfig {
    pub path: Option<String>,
    pub max_mb: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedConfig {
    pub size: usize,
    pub prompt_tail_chars: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SamplerConfig {
    pub interval_s: f64,
    pub history: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DisplayConfig {
    pub enabled: bool,
    pub nodes: Vec<String>,
    pub layout: String,
    pub rotate_s: f64,
    pub ttl_s: f64,
    pub ingest_key_file: Option<String>,
    pub state_file: Option<String>,
    pub dim: Option<String>,
    pub tz: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ha_dim: Option<HaDimConfig>,
    pub mirror: MirrorConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HaDimConfig {
    pub url: String,
    pub token_file: String,
    pub lights: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sun_entity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub floor: Option<u8>,
    pub stale_s: f64,
    #[serde(default)]
    pub allow_insecure_http: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MirrorConfig {
    pub enabled: bool,
    pub url: Option<String>,
    pub key_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IdleSleepNodeConfig {
    pub lan_ip: String,
    pub mac: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alt_macs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_host: Option<String>,
    #[serde(default = "default_wake_port")]
    pub wake_port: u16,
}

fn default_wake_port() -> u16 { 22 }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IdleSleepConfig {
    pub enabled: bool,
    pub idle_timeout_s: f64,
    pub drain_timeout_s: f64,
    pub wake_timeout_s: f64,
    pub poll_interval_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broadcast_addr: Option<String>,
    pub wake_on_request: bool,
    #[serde(default)]
    pub allow_without_latch_guard: bool,
    #[serde(default)]
    pub nodes: BTreeMap<String, IdleSleepNodeConfig>,
}

impl Default for IdleSleepConfig {
    fn default() -> Self {
        Self {
            enabled: false, idle_timeout_s: 900.0, drain_timeout_s: 15.0, wake_timeout_s: 60.0,
            poll_interval_s: 5.0, broadcast_addr: None, wake_on_request: true,
            allow_without_latch_guard: false, nodes: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClusterConfig {
    pub enabled: bool,
    pub layout_dir: String,
    pub internal_key_file: Option<String>,
    #[serde(default)]
    pub cache_transfer_key_file: Option<String>,
    #[serde(default)]
    pub backend_api_key_file: Option<String>,
    pub members: BTreeMap<String, Vec<String>>,
    pub node_addrs: BTreeMap<String, String>,
    pub rdma_links: Vec<RdmaLinkConfig>,
    pub window_ports: Vec<u16>,
    pub peer_fetch: PeerFetchConfig,
    pub mover: MoverConfig,
    pub switcher: SwitcherConfig,
    pub watchdog: WatchdogConfig,
    #[serde(default)]
    pub idle_sleep: IdleSleepConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RdmaLinkConfig {
    pub a: String,
    pub a_dev: String,
    pub a_ip: String,
    pub b: String,
    pub b_dev: String,
    pub b_ip: String,
    #[serde(default)]
    pub preferred: bool,
}

/// Per-port Thunderbolt RDMA hardware identity reported by `mlx-router agent`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RdmaPortTopology {
    pub dev: String,
    pub local_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ipv4: Option<String>,
}

impl RdmaLinkConfig {
    /// Returns `(src_dev, src_ip, dst_dev, dst_ip)` if this link connects `src_box` and `dst_box`.
    pub fn match_pair(&self, src_box: &str, dst_box: &str) -> Option<(&str, &str, &str, &str)> {
        if self.a == src_box && self.b == dst_box {
            Some((&self.a_dev, &self.a_ip, &self.b_dev, &self.b_ip))
        } else if self.b == src_box && self.a == dst_box {
            Some((&self.b_dev, &self.b_ip, &self.a_dev, &self.a_ip))
        } else {
            None
        }
    }

    /// Returns all matching links between `src_box` and `dst_box`, ordered with `preferred: true`
    /// links first (preserving config order within each tier) and deduplicated by `(src_dev, dst_dev)`.
    pub fn match_all_for_pair<'a>(
        links: &'a [RdmaLinkConfig],
        src_box: &str,
        dst_box: &str,
    ) -> Vec<(&'a str, &'a str, &'a str, &'a str)> {
        let mut preferred = Vec::new();
        let mut standard = Vec::new();
        for link in links {
            if let Some(m) = link.match_pair(src_box, dst_box) {
                if link.preferred {
                    preferred.push(m);
                } else {
                    standard.push(m);
                }
            }
        }
        let mut out = Vec::with_capacity(preferred.len() + standard.len());
        for m in preferred.into_iter().chain(standard) {
            if !out.iter().any(|&(sd, _, dd, _)| sd == m.0 && dd == m.2) {
                out.push(m);
            }
        }
        out
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransportMode {
    Auto,
    Rdma,
    Relay,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PeerFetchConfig {
    pub enabled: bool,
    pub transport: TransportMode,
    pub timeout_s: f64,
    pub offer_grace_ms: u64,
    pub min_bytes_per_s: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MoverConfig {
    pub enabled: bool,
    pub interval_s: f64,
    pub max_concurrent: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SwitcherConfig {
    pub enabled: bool,
    pub leader: Option<String>,
    pub up_stable_s: f64,
    pub calm_s: f64,
    /// Shorter TP1 cooldown after a `"prompt"` step-down (oversized uncached prompt or ablation).
    #[serde(default = "default_prompt_calm_s")]
    pub prompt_calm_s: f64,
    pub backoff_s: f64,
    pub hold_max_s: f64,
    pub down_drain_s: f64,
    pub recover_hold_s: f64,
    pub recover_hold_max: usize,
    pub tp4_floor_mib: u64,
    /// Seconds the demand-driven layout must stay unchanged before a width change (3-state mode).
    #[serde(default = "default_hold_s")]
    pub hold_s: f64,
    #[serde(default = "default_tp2_floor_mib")]
    pub tp2_floor_mib: u64,
    /// Minimum demand-driven TP group width (`1`, `2`, or `4`). Setting `2` keeps 2+ concurrent
    /// sessions on `2xTP2` instead of stepping down to `4xTP1` (while preserving safety/manual `tp1`).
    #[serde(default = "default_min_group_size")]
    pub min_group_size: u32,
    /// Width floor while a long prefill runs beside other generations (`1`, `2`, or `4`). `2` keeps
    /// `2xTP2` instead of `4xTP1` so prefill and decode do not share a box.
    #[serde(default = "default_min_group_size")]
    pub mixed_min_group_size: u32,
    /// Fixed TP groups. `None` keeps the 2-state `4xTP1 <-> TP4` controller.
    #[serde(default)]
    pub groups: Option<BTreeMap<String, SwitchGroupConfig>>,
    #[serde(default)]
    pub solver: crate::solver::SolverConfig,
}

pub fn default_prompt_calm_s() -> f64 {
    15.0
}

pub fn default_hold_s() -> f64 {
    30.0
}

pub fn default_tp2_floor_mib() -> u64 {
    16384
}

pub fn default_min_group_size() -> u32 {
    1
}

/// One fixed TP group: `members` are backend names in rank order (rank 0 leads).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SwitchGroupConfig {
    pub members: Vec<String>,
    pub coordinator: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WatchdogConfig {
    pub enabled: bool,
    pub poll_s: f64,
    pub stall_s: f64,
    pub prefill_stall_s: f64,
}

/// Immutable endpoint descriptor shared across router, sampler, direct cache, and cluster modules.
#[derive(Debug, Clone, PartialEq)]
pub struct BackendSpec {
    pub name: String,
    pub url: String,
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub box_name: String,
    pub mem_total_gb: Option<f64>,
    pub chip: Option<String>,
    pub cpu_cores: Option<u32>,
    pub gpu_cores: Option<u32>,
}

impl BackendSpec {
    pub fn from_config(cfg: &BackendConfig) -> Result<Self, String> {
        let parsed = crate::util::parse_http_url(&cfg.url)
            .map_err(|e| format!("invalid backend url {:?}: {}", cfg.url, e))?;
        Ok(Self {
            name: cfg.name.clone(),
            url: cfg.url.clone(),
            scheme: parsed.scheme,
            host: parsed.host,
            port: parsed.port,
            box_name: cfg.box_name.clone(),
            mem_total_gb: cfg.mem_total_gb,
            chip: cfg.chip.clone(),
            cpu_cores: cfg.cpu_cores,
            gpu_cores: cfg.gpu_cores,
        })
    }

    pub fn addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Metrics returned by `SamplerApi::node_metrics(box)` for `DisplayService` (docs/plan.md §6).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NodeMetrics {
    pub fetched_at: Option<f64>,
    pub ok: bool,
    pub gpu_pct: Option<f64>,
    pub mem_gb: Option<f64>,
    pub mem_total_gb: Option<f64>,
    pub decode_tps: Option<f64>,
    pub prefill_tps: Option<f64>,
    pub decode_last: Option<f64>,
    pub prefill_last: Option<f64>,
    pub decode_last_age: Option<f64>,
    pub prefill_last_age: Option<f64>,
    pub busy: bool,
}

/// Raw progress counters exposed by `SamplerApi` for `ProgressWatchdog` (Carbon finding #6).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RawProgressCounters {
    pub fetched_at: f64,
    pub inflight: u64,
    pub prefilling: u64,
    pub progress_sum: u64,
}

/// Sampler boundary implemented by V2-U4 (`src/sampler.rs`), consumed by V2-U2 (`proxy`), V2-U5 (`display`), and V2-U7 (`watchdog`).
pub trait SamplerApi: Send + Sync {
    fn snapshot(&self) -> Value;
    fn node_metrics(&self, box_name: &str) -> Option<NodeMetrics>;
    fn raw_progress(&self, backend_name: &str) -> Option<RawProgressCounters>;
    fn primary_loaded_model(&self) -> Option<String> {
        None
    }
}

/// Request scheduling priority parsed from the `X-Priority` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RequestPriority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
}

impl RequestPriority {
    pub fn parse_header(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "low" | "lowest" | "background" | "batch" => Self::Low,
            "high" | "interactive" => Self::High,
            _ => Self::Normal,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Display boundary implemented by V2-U5 (`src/display/service.rs`), consumed by V2-U2 (`proxy`).
pub trait DisplayApi: Send + Sync {
    fn layouts(&self) -> Vec<&'static str>;
    fn state(&self, private: bool) -> Value;
    fn frame_rgb(&self, layout: Option<&str>) -> Result<Vec<u8>, String>;
    fn frame_png(&self, layout: Option<&str>) -> Result<Vec<u8>, String>;
    fn select(&self, layout: &str) -> Result<Value, String>;
    fn set_mirror(&self, enabled: bool) -> Value;
    fn ingest(&self, payload: &Value) -> Result<(), String>;
    fn ingest_key(&self) -> Option<String>;
    fn load_5m_summary(&self) -> Option<Value> {
        None
    }
}

/// Direct TB5 RDMA offer / pull wire payloads (docs/plan-v2.md §3.3).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RdmaRegion {
    pub addr: u64,
    pub rkey: u32,
    pub len: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RdmaOffer {
    pub transfer_id: String,
    #[serde(alias = "build_id")]
    pub server_version: String,
    pub byte_len: u64,
    pub import_peak: Option<u64>,
    pub token_count: Option<u64>,
    pub rdma_dev: String,
    #[serde(default)]
    pub qp_mode: Option<String>,
    #[serde(default)]
    pub gid: Option<String>,
    #[serde(default)]
    pub qpn: Option<u32>,
    #[serde(default)]
    pub psn: Option<u32>,
    #[serde(default)]
    pub regions: Vec<RdmaRegion>,
    #[serde(default)]
    pub metadata_b64: Option<String>,
    pub expires_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RdmaPullResult {
    pub status: String,
    pub bytes: u64,
    pub rdma_ms: Option<f64>,
    pub attach_ms: Option<f64>,
}

/// Outcome of a single peer KV-cache fetch attempt (RDMA or Relay).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerFetchResult {
    pub ok: bool,
    pub transport: String,
    pub stage: Option<String>,
    pub outcome: String,
    pub message: String,
    pub bytes: u64,
    pub offer_ms: Option<f64>,
    pub transfer_ms: Option<f64>,
    pub attach_ms: Option<f64>,
    pub total_ms: f64,
    /// True for terminal errors (import_no_room, cache_miss, 422, 409, mixed_build, deadline) that MUST NOT fall back.
    pub terminal: bool,
    /// True if dst reported memory refusal (import_no_room / 507 / memory_refused).
    pub memory_refused: bool,
    /// True if dst reported duplicate session (409) -> Mover flips mapping.
    pub duplicate: bool,
}

/// Normalized `/v1/internal/mode` report from a backend (ds41-router.py:2800-2822).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModeReport {
    pub mode: String,
    pub n: u64,
    pub high_water: u64,
    pub state: String,
    pub role: String,
    pub peers: u64,
    pub progress: Option<u64>,
    pub quarantined: bool,
    pub admitting: bool,
    pub in_flight: u64,
    pub stalled_ms: u64,
    pub failure: String,
    pub failure_rank: Option<i64>,
    pub clock_ms: Option<i64>,
    pub room_mib: Option<u64>,
    pub build_id: Option<String>,
    pub cache_rdma: bool,
    /// Configured group this box is formed into (absent on 2-state servers).
    #[serde(default)]
    pub group: Option<String>,
    /// Width of that group (1 when plain TP1).
    #[serde(default)]
    pub size: Option<u32>,
}

/// Abstract internal HTTP client (`/v1/internal/*`) implemented by V2-U7, shared with V2-U6 (`PeerFetch` fresh build_id).
#[async_trait]
pub trait InternalApi: Send + Sync {
    async fn call(
        &self,
        backend: &BackendSpec,
        method: &str,
        path: &str,
        payload: Option<&Value>,
        timeout: Duration,
    ) -> (u16, Option<Value>, Option<String>);

    fn current_key(&self) -> Option<String>;
}

/// Abstract cache transfer transport implemented by V2-U6 (`RdmaTransport`, `RelayTransport`, `AutoTransport`).
#[async_trait]
pub trait CacheTransport: Send + Sync {
    fn name(&self) -> &'static str;

    async fn transfer(
        &self,
        src: &BackendSpec,
        dst: &BackendSpec,
        session_key: &str,
        auth_headers: &HeaderMap,
        deadline: tokio::time::Instant,
    ) -> PeerFetchResult;
}

/// Cluster hooks consumed by V2-U2 (`proxy`/`router`) and implemented by V2-U6/V2-U7 (`cluster`).
#[async_trait]
pub trait ClusterApi: Send + Sync {
    /// Scan layout_dir drains/borrows (called on `/router.json` and periodically).
    fn scan_drains(&self) {}

    /// Returns `(mode, N)` e.g. `("tp1", 0)` or `("tp4", 4)`.
    fn layout_mode_n(&self) -> (String, u64) {
        ("tp1".to_string(), 0)
    }

    /// True if backend is drained or borrowed.
    fn is_drained(&self, _backend_name: &str) -> bool {
        false
    }

    /// Name of the TP4 leader backend, if switching is enabled.
    fn leader_name(&self) -> Option<String> {
        None
    }

    /// Leader whose prompt credit applies to a request homed on `home`: the leader of the
    /// group that will serve it. Defaults to the single 2-state leader.
    fn candidate_leader(&self, _home: Option<&str>) -> Option<String> {
        self.leader_name()
    }

    /// True if backend is allowed to admit requests (`SwitchController::admits`).
    fn admits(&self, _backend_name: &str) -> bool {
        true
    }

    /// True if `backend_name` is transiently reserved for an active transition or formation drain.
    fn is_home_reserved(&self, _backend_name: &str) -> bool {
        false
    }

    /// Formed TP width served by `backend_name` (e.g. `2` for a formed TP2 leader, `4` for TP4, `1` for TP1).
    fn serving_width(&self, _backend_name: &str) -> u32 {
        1
    }

    /// True if peer KV transfer is currently open for `backend_name`.
    fn transfer_open(&self, _backend_name: &str) -> bool {
        true
    }

    /// Admitting backends this one request must still not reach: leaders of formed groups
    /// whose prompt cap it exceeds. Applies to every pick, so a retry cannot bypass the cap.
    fn barred_backends(
        &self,
        _home: Option<&str>,
        _prompt_tokens: usize,
        _uncached_tokens: usize,
        _tp1_only: Option<&str>,
    ) -> Vec<String> {
        Vec::new()
    }

    /// True if cluster switching is active (strict admission: never fall back to drained/down/non-admitting).
    fn switcher_active(&self) -> bool {
        false
    }

    /// Borrow metadata map per backend for `/stats.json["layout"]`.
    fn layout_stats(&self) -> Value {
        Value::Object(serde_json::Map::new())
    }

    /// Cluster summary `{mode, N, boxes, switch, mover, peer_fetch}` for `/stats.json["cluster"]`.
    fn cluster_stats(&self) -> Value {
        Value::Null
    }

    /// Full solver diagnostics for authenticated `/stats.json` only; never part of
    /// `cluster_stats()`, which feeds the unauthenticated `/router.json`.
    fn cluster_solver_detail(&self) -> Option<Value> {
        None
    }

    /// Wait for admission during a TP1 <-> TP4 switch (returns `held_ms` or error reason).
    async fn wait_admission(
        &self,
        _prompt_tokens: usize,
        _uncached_tokens: usize,
        _tp1_only: Option<&str>,
        _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        _max_wait: Duration,
    ) -> Result<u64, String> {
        Ok(0)
    }

    /// `wait_admission` for a request whose sticky home is `home`, so a member-scoped
    /// transition holds only requests bound for the members it touches.
    async fn wait_admission_for(
        &self,
        _home: Option<&str>,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        max_wait: Duration,
    ) -> Result<u64, String> {
        self.wait_admission(prompt_tokens, uncached_tokens, tp1_only, cancel_rx, max_wait)
            .await
    }

    /// True if cluster is switching or recovering and can hold requests for recovery.
    fn should_hold_recovery(&self) -> bool {
        false
    }

    /// Wait in Tier-3 recovery hold (`ReqKind::Recovery`).
    async fn wait_recovery(
        &self,
        _cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        Err("no_recovery".to_string())
    }

    /// Notify cluster Mover that a sticky-key request started.
    fn begin_key_request(&self, _key: &str, _exportable: bool) {}

    /// Notify cluster Mover that a sticky-key request finished.
    fn finish_key_request(&self, _key: &str) {}

    /// True if peer cache fetch is currently enabled (`fetch.on` + config + TP1 mode).
    fn fetch_enabled(&self) -> bool {
        false
    }

    /// Execute or join a single-flight peer KV-cache fetch from `src` to `dst`.
    async fn peer_fetch(
        &self,
        _key: &str,
        _sid: &str,
        _src: &BackendSpec,
        _dst: &BackendSpec,
        _auth_headers: &HeaderMap,
    ) -> Option<PeerFetchResult> {
        None
    }

    /// Resolve `/metrics.json?node=<box>` for TP workers (`404 follows`) or borrowed `window_ports`.
    async fn node_metrics_override(&self, _box_name: &str) -> Option<(u16, Vec<u8>, String)> {
        None
    }

    /// Notify switcher that the TP4 leader stalled (from `ProgressWatchdog`).
    fn leader_stalled(&self, _reason: &str) {}

    /// Notify `Mover` that the proxy moved `key` to another backend, preventing rebalance ping-pong.
    fn note_route_move(&self, _key: &str) {}

    /// Operator manual cluster TP mode override (`"auto"`, `"tp1"`, `"tp2"`, `"tp4"`, ...).
    fn set_cluster_mode(&self, _mode: &str) -> Result<Value, (u16, String)> {
        Err((404, "cluster switcher not enabled".to_string()))
    }

    /// True if UI node leasing (`ds41-tp2x2.sh borrow`) is available on this router.
    fn lease_enabled(&self) -> bool {
        false
    }

    /// Acquire or release a Latch/borrow lease for `node` (`"acquire"` | `"release"`).
    fn control_lease(
        &self,
        _action: &str,
        _node: &str,
        _owner: Option<&str>,
        _duration_s: Option<u64>,
    ) -> Result<Value, (u16, String)> {
        Err((404, "node leasing not enabled".to_string()))
    }

    /// Box names actively serving a request routed to `backend_name` (all formed TP group boxes, or empty for fallback).
    fn serving_nodes(&self, _backend_name: &str) -> Vec<String> {
        Vec::new()
    }

    /// Synchronously evacuate active sticky KV sessions off `backend_name` up to `budget`
    /// (used before sidecar flips unload the primary model so RDMA offer succeeds while loaded).
    /// Returns the number of sessions moved off `backend_name`.
    async fn evacuate_backend(&self, _backend_name: &str, _budget: Duration) -> usize {
        0
    }

    fn sleeping_backends(&self) -> Vec<String> { Vec::new() }
    fn wake_for_request(&self, _target: Option<&str>) {}
    /// Non-forced request-triggered wake for one target (used by sidecar auto-wake).
    async fn wake_sleeping_for_request(&self, _target: &str) -> bool { false }
    async fn control_sleep(&self, _action: &str, _target: Option<&str>, _wait: bool) -> Result<Value, (u16, String)> {
        Err((404, "cluster idle_sleep not enabled".into()))
    }
}

/// No-op cluster controller used when `cluster.enabled == false` (pure v1 mode).
#[derive(Debug, Default)]
pub struct NoopCluster;

#[async_trait]
impl ClusterApi for NoopCluster {}

/// Prompt credit with monotonic generation to prevent ABA bugs on invalidation (Carbon finding #6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromptCredit {
    pub tokens: usize,
    pub gen: u64,
}

/// Feed snapshot payload returned by `GET /requests.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedSnapshot {
    pub inflight: Vec<Value>,
    pub recent: Vec<Value>,
    pub seeded: usize,
}

/// Direct rows report per backend returned inside `/requests.json["direct"]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectReport {
    pub at: String,
    pub available: bool,
    pub note: String,
    pub rows: Vec<Value>,
    pub via_router: usize,
    pub total: usize,
}
