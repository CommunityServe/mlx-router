//! Server wiring: WiredFeed, WiredCluster, and run_server lifecycle (owned by V2-U8).

use std::collections::HashSet;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use http::{HeaderMap, HeaderValue};
use serde_json::{json, Map, Value};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::admission::AdmissionQueue;
use crate::cluster::internal::InternalClient;
use crate::cluster::layout::{
    fetch_on, is_drained, layout_stats_map, resolve_members, WindowProber,
};
use crate::cluster::mover::{
    BackendMoverSnapshot, CoordinatorMoveExecutor, IdleCandidate, MoveTransferExecutor, Mover,
    MoverHost,
};
use crate::cluster::peer_fetch::{
    AutoTransport, BackendFailureHook, FetchOutcome, InflightTracker, PeerFetchCoordinator,
    PeerFetchLogFn, RdmaTransport, RelayTransport,
};
use crate::cluster::rdma_topology::RdmaTopologyStore;
use crate::cluster::switcher::{SwitchController, SwitchHost};
use crate::cluster::watchdog::{ProgressWatchdog, WatchdogHost};
use crate::config::{resolve_api_key, resolve_backend_api_key, resolve_cache_transfer_key};
use crate::display::service::DisplayService;
use crate::feed::direct::{DirectCache, DIRECT_DEADLINE_S, DIRECT_TIMEOUT_S};
use crate::feed::tail::prompt_tail;
use crate::feed::{RequestFeed, RequestLog};
use crate::proxy::{serve_listener, FeedApi, ProxyState};
use crate::router::sticky::StickyStore;
use crate::router::{Router, ACTIVE_S};
use crate::sampler::BackendSampler;
use crate::sidecar::SidecarPool;
use crate::stats::StatsStore;
use crate::types::{
    unix_now_s, AppConfig, BackendSpec, ClusterApi, DisplayApi, NoopCluster, PeerFetchResult,
    PromptCredit, SamplerApi, TransportMode,
};
use crate::util::{emit_structured_log, expand_tilde, parse_listen};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Production `FeedApi` wrapping `RequestFeed`, optional `0600` `RequestLog` (seeded at boot),
/// `DirectCache`, and `O(tail)` `prompt_tail`.
pub struct WiredFeed {
    feed: Arc<RequestFeed>,
    log: Option<Arc<RequestLog>>,
    direct: Option<Arc<DirectCache>>,
}

impl WiredFeed {
    /// Construct a `WiredFeed`, seeding `RequestFeed` from `request_log.path` if configured.
    pub fn new(cfg: &AppConfig, specs: Vec<BackendSpec>, api_key: Option<String>) -> Arc<Self> {
        let feed = Arc::new(RequestFeed::new(cfg.feed.size));
        let log = cfg.request_log.path.as_deref().map(|raw_path| {
            let expanded = expand_tilde(raw_path);
            let rlog = Arc::new(RequestLog::new(&expanded, cfg.request_log.max_mb));
            feed.seed(&expanded);
            rlog
        });
        let direct = Some(Arc::new(DirectCache::with_options(
            specs,
            api_key,
            cfg.probe_ttl_s,
            Duration::from_secs_f64(DIRECT_TIMEOUT_S),
            Duration::from_secs_f64(DIRECT_DEADLINE_S),
        )));
        Arc::new(Self { feed, log, direct })
    }

    /// Return a `RequestLog` stats closure suitable for `Router::set_request_log_stats_fn`.
    pub fn request_log_stats_fn(&self) -> Option<Arc<dyn Fn() -> Option<Value> + Send + Sync>> {
        self.log.as_ref().map(|l| {
            let log_ref = Arc::clone(l);
            let f: Arc<dyn Fn() -> Option<Value> + Send + Sync> =
                Arc::new(move || Some(log_ref.stats()));
            f
        })
    }
}

#[async_trait]
impl FeedApi for WiredFeed {
    fn begin(&self, rid: &str, row: Value) {
        self.feed.begin(rid, row);
    }

    fn update(&self, rid: &str, patch: Value) {
        self.feed.update(rid, patch);
    }

    fn finish(&self, rid: &str, entry: Value) {
        self.feed.finish(rid, entry);
    }

    fn end(&self, rid: &str) {
        self.feed.end(rid);
    }

    fn write_log(&self, entry: &Value) {
        if let Some(ref log) = self.log {
            log.write(entry);
        }
    }

    fn request_log_stats(&self) -> Option<Value> {
        self.log.as_ref().map(|l| l.stats())
    }

    async fn requests_report(&self, limit: usize) -> Value {
        let now = (unix_now_s() * 1000.0).round() / 1000.0;
        let snap = self.feed.snapshot(limit);
        let direct = match self.direct {
            Some(ref dc) => serde_json::to_value(dc.snapshot().await).unwrap_or_else(|_| json!({})),
            None => json!({}),
        };
        json!({
            "now": now,
            "inflight": snap.inflight,
            "recent": snap.recent,
            "seeded": snap.seeded,
            "direct": direct,
        })
    }

    fn extract_prompt_tail(&self, req: Option<&Value>, limit: usize) -> Option<String> {
        req.and_then(|r| prompt_tail(r, limit))
    }
}

/// Take `src`'s slot, then judge the transfer. A layout transition reserves a box and then
/// reads its slots, so with the slot taken first either `judge` sees the reservation or the
/// transition sees the slot. The request already holds the destination's slot.
fn source_slot_then<T>(
    router: &Arc<Router>,
    src: &str,
    judge: impl FnOnce() -> T,
) -> (Option<crate::router::InflightGuard>, T) {
    let slot = router.inflight_guard(src);
    (slot, judge())
}

struct RouterInflightTracker {
    router: Arc<Router>,
}

impl InflightTracker for RouterInflightTracker {
    fn acquire(&self, backend_name: &str) {
        let _ = self.router.acquire_inflight(backend_name);
    }

    fn release(&self, backend_name: &str) {
        let _ = self.router.release_inflight(backend_name);
    }
}

struct ClusterSwitchHost {
    router: Arc<Router>,
    layout_dir: PathBuf,
    mover: OnceLock<Weak<Mover>>,
    sidecar: Option<Arc<SidecarPool>>,
}

impl ClusterSwitchHost {
    async fn preimport_scoped(&self, leader: &BackendSpec, sources: Option<&[String]>, budget_s: f64) -> Value {
        let Some(mover) = self.mover.get().and_then(Weak::upgrade) else {
            return json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0});
        };
        let budget = crate::util::safe_duration_secs(
            budget_s,
            0.1,
            crate::util::MAX_SAFE_DURATION_SECS,
        );
        let rep = mover.preimport_from(&leader.name, sources, budget).await;
        serde_json::to_value(rep)
            .unwrap_or_else(|_| json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0}))
    }
}

#[async_trait]
impl SwitchHost for ClusterSwitchHost {
    fn total_inflight(&self) -> u64 {
        self.router.total_inflight()
    }

    fn take_generation_peak(&self) -> u64 {
        self.router.take_generation_peak() as u64
    }

    fn active_sessions(&self) -> u64 {
        self.router.active_session_total()
    }

    fn active_generations(&self) -> u64 {
        self.router.active_generations()
    }

    fn inflight_of(&self, backend_names: &[String]) -> u64 {
        self.router.inflight_of(backend_names)
    }

    fn is_borrowed_or_drained(&self, backend_name: &str) -> bool {
        is_drained(&self.layout_dir, backend_name)
            || self
                .sidecar
                .as_ref()
                .is_some_and(|s| s.is_sidecar_owned(backend_name))
    }

    fn is_backend_down(&self, backend_name: &str) -> bool {
        let rep = self.router.report(&NoopCluster);
        rep.get("groups")
            .and_then(|g| g.get(backend_name))
            .and_then(|b| b.get("down"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    }

    fn mark_backend_down(&self, backend_name: &str) {
        let _ = self.router.mark_down(backend_name, "switcher: no release report");
    }

    fn invalidate_prompt_credits(&self, backend_names: &[String]) {
        let boxes: Vec<String> = backend_names
            .iter()
            .filter_map(|name| self.router.backend_by_name(name).map(|b| b.box_name))
            .filter(|bx| !bx.is_empty())
            .collect();
        let box_refs: Vec<&str> = boxes.iter().map(String::as_str).collect();
        self.router.invalidate_prompt_credit(&box_refs);
    }

    async fn preimport(&self, leader: &BackendSpec, budget_s: f64) -> Value {
        self.preimport_scoped(leader, None, budget_s).await
    }

    async fn preimport_from(&self, leader: &BackendSpec, sources: &[String], budget_s: f64) -> Value {
        self.preimport_scoped(leader, Some(sources), budget_s).await
    }

    fn log_event(&self, event: Value) {
        emit_structured_log(&event);
    }
}

struct ClusterMoverHost {
    router: Arc<Router>,
    layout_dir: PathBuf,
    peer_fetch_enabled: bool,
    switcher_enabled: bool,
    switcher: Arc<SwitchController>,
    backend_api_key: Option<String>,
    fallback_api_key: Option<String>,
    sidecar: Option<Arc<SidecarPool>>,
}

impl MoverHost for ClusterMoverHost {
    fn layout_dir(&self) -> &Path {
        &self.layout_dir
    }

    fn fetch_enabled(&self) -> bool {
        let per_box = !self.switcher_enabled || self.switcher.grouped();
        let mode_tp1 = per_box || self.switcher.layout_mode_n().0 == "tp1";
        self.peer_fetch_enabled && fetch_on(&self.layout_dir) && mode_tp1
    }

    fn transfer_open(&self, backend_name: &str) -> bool {
        !self.switcher_enabled || self.switcher.transfer_open(backend_name)
    }

    fn preimport_open(&self, backend_name: &str) -> bool {
        !self.switcher_enabled || self.switcher.preimport_open(backend_name)
    }

    fn backends(&self) -> Vec<BackendMoverSnapshot> {
        let specs = self.router.backend_specs();
        let report = self.router.report(&NoopCluster);
        let groups = report.get("groups").and_then(|v| v.as_object());
        let (_, meta_map) = self.router.key_meta_snapshot();
        let now = unix_now_s();

        specs
            .into_iter()
            .map(|spec| {
                let g = groups.and_then(|m| m.get(&spec.name));
                let inflight = g
                    .and_then(|o| o.get("inflight"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize;
                let routed = g
                    .and_then(|o| o.get("routed"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let down = g
                    .and_then(|o| o.get("down"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let drained = is_drained(&self.layout_dir, &spec.name)
                    || self
                        .sidecar
                        .as_ref()
                        .is_some_and(|s| s.is_sidecar_owned(&spec.name));
                let admits = !self.switcher_enabled || self.switcher.admits(&spec.name);
                let tp_width = if self.switcher_enabled {
                    self.switcher.serving_width(&spec.name)
                } else {
                    1
                };
                let active_sessions = meta_map
                    .values()
                    .filter(|m| m.group == spec.name && now - m.last <= ACTIVE_S)
                    .count();
                BackendMoverSnapshot {
                    spec,
                    down,
                    drained,
                    admits,
                    tp_width,
                    inflight,
                    routed,
                    active_sessions,
                }
            })
            .collect()
    }

    fn table_home(&self, key: &str) -> Option<String> {
        self.router
            .sticky_table_snapshot()
            .into_iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    fn export_sid(&self, key: &str) -> Option<String> {
        let (_, meta) = self.router.key_meta_snapshot();
        meta.get(key)
            .and_then(|m| m.sid.clone())
            .or_else(|| self.router.export_sid(key))
    }

    fn session_size(&self, key: &str) -> Option<u64> {
        let (_, meta) = self.router.key_meta_snapshot();
        meta.get(key).and_then(|m| m.tokens)
    }

    fn active_session_keys(&self, backend_name: &str, max_age_s: f64) -> Vec<String> {
        let table = self.router.sticky_table_snapshot();
        let (_, meta) = self.router.key_meta_snapshot();
        let now = unix_now_s();
        table
            .into_iter()
            .filter(|(k, home)| {
                home == backend_name
                    && meta
                        .get(k)
                        .is_some_and(|m| m.sid.is_some() && now - m.last <= max_age_s)
            })
            .map(|(k, _)| k)
            .collect()
    }

    fn idle_candidates(
        &self,
        backend_name: &str,
        max_age_s: f64,
        exclude: &HashSet<String>,
    ) -> Vec<IdleCandidate> {
        let table = self.router.sticky_table_snapshot();
        let (_, meta) = self.router.key_meta_snapshot();
        let now = unix_now_s();
        table
            .into_iter()
            .filter_map(|(k, home)| {
                if home != backend_name || exclude.contains(&k) {
                    return None;
                }
                let m = meta.get(&k)?;
                if m.sid.is_none() || now - m.last > max_age_s {
                    return None;
                }
                Some(IdleCandidate {
                    key: k,
                    tokens: m.tokens,
                    last: m.last,
                })
            })
            .collect()
    }

    fn preimport_candidates(
        &self,
        leader_name: &str,
        max_age_s: f64,
    ) -> (Vec<(String, IdleCandidate)>, usize) {
        let table = self.router.sticky_table_snapshot();
        let (_, meta) = self.router.key_meta_snapshot();
        let now = unix_now_s();
        let mut tagged = Vec::new();
        let mut untagged = 0usize;
        for (k, home) in table {
            if home == leader_name {
                continue;
            }
            if let Some(m) = meta.get(&k) {
                if now - m.last <= max_age_s {
                    if m.sid.is_some() {
                        tagged.push((
                            home,
                            IdleCandidate {
                                key: k,
                                tokens: m.tokens,
                                last: m.last,
                            },
                        ));
                    } else {
                        untagged += 1;
                    }
                }
            }
        }
        (tagged, untagged)
    }

    fn acquire_inflight(&self, backend_name: &str) {
        let _ = self.router.acquire_inflight(backend_name);
    }

    fn release_inflight(&self, backend_name: &str) {
        let _ = self.router.release_inflight(backend_name);
    }

    fn snapshot_credit(&self, key: &str, sid: &str, src: &str) -> Option<PromptCredit> {
        let src_b = self.router.backend_by_name(src)?;
        self.router.prompt_credit(key, sid, &src_b.box_name)
    }

    fn commit_flip(
        &self,
        key: &str,
        src: &str,
        dst: &str,
        sid: &str,
        credit: Option<PromptCredit>,
    ) -> bool {
        if !self.router.flip_sticky_key(key, src, dst) {
            return false;
        }
        if let (Some(cr), Some(src_b), Some(dst_b)) = (
            credit,
            self.router.backend_by_name(src),
            self.router.backend_by_name(dst),
        ) {
            self.router
                .remember_imported_prompt(key, sid, &src_b.box_name, &dst_b.box_name, cr);
        }
        true
    }

    fn auth_headers(&self) -> HeaderMap {
        let mut hdrs = HeaderMap::new();
        if let Some(ref key) = self.backend_api_key.as_ref().or(self.fallback_api_key.as_ref()) {
            if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {key}")) {
                hdrs.insert(http::header::AUTHORIZATION, hv);
            }
        }
        hdrs
    }

    fn log_event(&self, entry: Value) {
        emit_structured_log(&entry);
    }
}

struct ClusterWatchdogHost {
    router: Arc<Router>,
}

impl ClusterWatchdogHost {
    fn new(router: Arc<Router>) -> Self {
        Self { router }
    }
}

impl WatchdogHost for ClusterWatchdogHost {
    fn mark_down(&self, backend_name: &str) {
        let _ = self.router.mark_down(backend_name, "watchdog: no progress");
    }

    fn invalidate_prompt_credit(&self, backend_name: &str) {
        if let Some(b) = self.router.backend_by_name(backend_name) {
            if !b.box_name.is_empty() {
                self.router.invalidate_prompt_credit(&[&b.box_name]);
            }
        }
    }

    fn on_leader_stalled(&self, _reason: &str) {}

    fn log_event(&self, event: Value) {
        emit_structured_log(&event);
    }
}

fn transport_mode_str(mode: TransportMode) -> &'static str {
    match mode {
        TransportMode::Auto => "auto",
        TransportMode::Rdma => "rdma",
        TransportMode::Relay => "relay",
    }
}

/// Production `ClusterApi` integrating `Layout` / `WindowProber`, `InternalClient`,
/// `PeerFetchCoordinator` (RDMA + Relay), `Mover`, `AdmissionQueue`, `SwitchController`, and `ProgressWatchdog`.
pub struct WiredCluster {
    router: Arc<Router>,
    layout_dir: PathBuf,
    group_names: Vec<String>,
    transport_mode: TransportMode,
    rdma_topology: Arc<RdmaTopologyStore>,
    peer_fetch_enabled: bool,
    peer_fetch_timeout_s: f64,
    mover_enabled: bool,
    switcher_enabled: bool,
    watchdog_enabled: bool,
    watchdog_poll_s: f64,
    watchdog_stall_s: f64,
    watchdog_prefill_stall_s: f64,
    window_prober: WindowProber,
    peer_fetch: Arc<PeerFetchCoordinator>,
    mover: Arc<Mover>,
    admission: Arc<AdmissionQueue>,
    switcher: Arc<SwitchController>,
    watchdog: Arc<ProgressWatchdog>,
}

impl WiredCluster {
    /// Wire all cluster subsystems from validated `AppConfig`, `Router`, and optional `SamplerApi`.
    pub fn new(
        cfg: &AppConfig,
        router: Arc<Router>,
        sampler: Option<Arc<dyn SamplerApi>>,
        api_key: Option<String>,
    ) -> Result<Arc<Self>, String> {
        Self::new_with_sidecar(cfg, router, sampler, api_key, None)
    }

    pub fn new_with_sidecar(
        cfg: &AppConfig,
        router: Arc<Router>,
        sampler: Option<Arc<dyn SamplerApi>>,
        api_key: Option<String>,
        sidecar: Option<Arc<SidecarPool>>,
    ) -> Result<Arc<Self>, String> {
        let cluster_cfg = &cfg.cluster;
        let specs = router.backend_specs();
        let group_names: Vec<String> = specs.iter().map(|b| b.name.clone()).collect();
        let layout_dir = expand_tilde(&cluster_cfg.layout_dir);
        let members = resolve_members(cluster_cfg, &specs);

        let window_prober = WindowProber::new(
            layout_dir.clone(),
            members.clone(),
            cluster_cfg.node_addrs.clone(),
            cluster_cfg.window_ports.clone(),
            specs.clone(),
            api_key.clone(),
        );

        let internal_key_path = cluster_cfg.internal_key_file.as_deref().map(expand_tilde);
        let internal: Arc<dyn crate::types::InternalApi> =
            Arc::new(InternalClient::new(internal_key_path));
        let cache_transfer_key = resolve_cache_transfer_key(cfg).map_err(|e| e.to_string())?;
        let backend_api_key = resolve_backend_api_key(cfg).map_err(|e| e.to_string())?;

        let failure_hook: BackendFailureHook = {
            let r = Arc::clone(&router);
            Arc::new(move |name: &str, reason: &str| {
                let _ = r.failed(name, reason);
            })
        };

        let rdma_topology = Arc::new(RdmaTopologyStore::new(cluster_cfg.rdma_links.clone()));

        let rdma = RdmaTransport::with_topology(
            Arc::clone(&rdma_topology),
            Some(Arc::clone(&internal)),
            cluster_cfg.peer_fetch.offer_grace_ms,
        )
        .with_backend_api_key(backend_api_key.clone())
        .with_cache_transfer_key(cache_transfer_key.clone())
        .with_failure_hook(Arc::clone(&failure_hook));

        let relay = RelayTransport::new(
            Some(Arc::clone(&internal)),
            cluster_cfg.peer_fetch.min_bytes_per_s,
        )
        .with_backend_api_key(backend_api_key.clone())
        .with_cache_transfer_key(cache_transfer_key.clone())
        .with_failure_hook(failure_hook);

        let auto_transport = Arc::new(AutoTransport::new(
            cluster_cfg.peer_fetch.transport,
            rdma,
            relay,
        ));

        let inflight_tracker: Arc<dyn InflightTracker> = Arc::new(RouterInflightTracker {
            router: Arc::clone(&router),
        });
        let log_fn: PeerFetchLogFn = Arc::new(|event| emit_structured_log(&event));

        let peer_fetch = Arc::new(
            PeerFetchCoordinator::new(auto_transport, cluster_cfg.peer_fetch.timeout_s)
                .with_inflight_tracker(inflight_tracker)
                .with_log_fn(log_fn),
        );

        let admission = Arc::new(AdmissionQueue::from_config(&cluster_cfg.switcher)?);
        let switch_host = Arc::new(ClusterSwitchHost {
            router: Arc::clone(&router),
            layout_dir: layout_dir.clone(),
            mover: OnceLock::new(),
            sidecar: sidecar.clone(),
        });

        let switcher = Arc::new(
            SwitchController::new(
                specs.clone(),
                layout_dir.clone(),
                cluster_cfg.switcher.clone(),
                members.clone(),
                Arc::clone(&internal),
                Arc::clone(&admission),
                Arc::clone(&switch_host) as Arc<dyn SwitchHost>,
            )
            .with_cache_transfer_key(cache_transfer_key)
            .with_rdma_topology(Arc::clone(&rdma_topology)),
        );
        switcher.load_switch_n();

        let mover_host = Arc::new(ClusterMoverHost {
            router: Arc::clone(&router),
            layout_dir: layout_dir.clone(),
            peer_fetch_enabled: cluster_cfg.peer_fetch.enabled,
            switcher_enabled: cluster_cfg.switcher.enabled,
            switcher: Arc::clone(&switcher),
            backend_api_key,
            fallback_api_key: api_key.clone(),
            sidecar,
        });
        let move_executor: Arc<dyn MoveTransferExecutor> =
            Arc::new(CoordinatorMoveExecutor::new(Arc::clone(&peer_fetch)));
        let mover = Arc::new(Mover::new(
            cluster_cfg.mover.clone(),
            mover_host,
            move_executor,
        ));
        let _ = switch_host.mover.set(Arc::downgrade(&mover));

        let watchdog_host = Arc::new(ClusterWatchdogHost::new(Arc::clone(&router)));
        let watchdog = Arc::new(ProgressWatchdog::new(
            specs,
            layout_dir.clone(),
            members,
            cluster_cfg.watchdog.clone(),
            sampler,
            cluster_cfg
                .switcher
                .enabled
                .then(|| Arc::clone(&switcher)),
            Arc::clone(&watchdog_host) as Arc<dyn WatchdogHost>,
            api_key,
        ));

        Ok(Arc::new(Self {
            router,
            layout_dir,
            group_names,
            transport_mode: cluster_cfg.peer_fetch.transport,
            rdma_topology,
            peer_fetch_enabled: cluster_cfg.peer_fetch.enabled,
            peer_fetch_timeout_s: cluster_cfg.peer_fetch.timeout_s,
            mover_enabled: cluster_cfg.mover.enabled,
            switcher_enabled: cluster_cfg.switcher.enabled,
            watchdog_enabled: cluster_cfg.watchdog.enabled,
            watchdog_poll_s: cluster_cfg.watchdog.poll_s,
            watchdog_stall_s: cluster_cfg.watchdog.stall_s,
            watchdog_prefill_stall_s: cluster_cfg.watchdog.prefill_stall_s,
            window_prober,
            peer_fetch,
            mover,
            admission,
            switcher,
            watchdog,
        }))
    }

    /// Shared live RDMA topology store (updated from agent `/ingest` reports).
    pub fn rdma_topology(&self) -> Arc<RdmaTopologyStore> {
        Arc::clone(&self.rdma_topology)
    }

    /// Run one bounded startup poll + layout adoption before accepting HTTP traffic.
    pub async fn prime_switcher(&self) {
        if self.switcher_enabled {
            self.switcher.prime_adopt(Duration::from_secs(2)).await;
        }
    }

    /// Spawn enabled background cluster tasks (`SwitchController`, `Mover`, `ProgressWatchdog`).
    pub fn start_loops(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        if self.switcher_enabled {
            let sw = Arc::clone(&self.switcher);
            let rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                sw.run_until(rx).await;
            }));
        }
        if self.mover_enabled {
            let mv = Arc::clone(&self.mover);
            let rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                mv.run(rx).await;
            }));
        }
        if self.watchdog_enabled {
            let wd = Arc::clone(&self.watchdog);
            handles.push(tokio::spawn(async move {
                wd.run_until(shutdown).await;
            }));
        }
        handles
    }

    /// Secret-free `/stats.json["cluster"]` snapshot.
    pub fn stats(&self) -> Value {
        let mut sw_stats = self.switcher.stats();
        if let Some(obj) = sw_stats.as_object_mut() {
            obj.insert("enabled".to_string(), json!(self.switcher_enabled));
            if !self.switcher_enabled {
                obj.insert("available_modes".to_string(), json!([]));
            }
        }

        let (mode, n) = if self.switcher_enabled {
            self.switcher.layout_mode_n()
        } else {
            ("tp1".to_string(), 0)
        };
        let state = sw_stats
            .get("state")
            .cloned()
            .unwrap_or_else(|| json!("idle"));
        let leader = sw_stats.get("leader").cloned().unwrap_or(Value::Null);
        let up_blocker = if self.switcher_enabled {
            sw_stats.get("up_blocker").cloned().unwrap_or(Value::Null)
        } else {
            json!("off")
        };

        let mut pf_stats = self.peer_fetch.stats();
        if let Some(obj) = pf_stats.as_object_mut() {
            obj.insert("enabled".to_string(), json!(self.fetch_enabled()));
            obj.insert(
                "transport".to_string(),
                json!(transport_mode_str(self.transport_mode)),
            );
        }

        let watchdog_stats = json!({
            "enabled": self.watchdog_enabled,
            "poll_s": self.watchdog_poll_s,
            "stall_s": self.watchdog_stall_s,
            "prefill_stall_s": self.watchdog_prefill_stall_s,
            "stalls": self.watchdog.stalls(),
            "leader_stalls": self.watchdog.leader_stalls(),
            "restarts": self.watchdog.restarts(),
        });

        let layout = layout_stats_map(&self.layout_dir, &self.group_names);

        let mut out = Map::new();
        out.insert("enabled".into(), json!(true));
        out.insert("mode".into(), json!(mode));
        out.insert("N".into(), json!(n));
        out.insert("state".into(), state);
        out.insert("leader".into(), leader);
        out.insert("up_blocker".into(), up_blocker);
        out.insert(
            "transport".into(),
            json!(transport_mode_str(self.transport_mode)),
        );
        let topo = self.rdma_topology.snapshot();
        out.insert("rdma_links".into(), json!(topo.links.len()));
        out.insert("rdma_pairs".into(), json!(topo.link_pairs()));
        out.insert("rdma_link_specs".into(), json!(topo.link_specs_json()));
        out.insert("rdma_topology_source".into(), json!(topo.source));
        out.insert("fetch_enabled".into(), json!(self.fetch_enabled()));
        if let Some(boxes) = sw_stats.get("boxes") {
            out.insert("boxes".into(), boxes.clone());
        }
        out.insert("switcher".into(), sw_stats);
        out.insert("admission".into(), self.admission.stats());
        out.insert("peer_fetch".into(), pf_stats);
        out.insert("mover".into(), self.mover.stats());
        out.insert("watchdog".into(), watchdog_stats);
        out.insert("layout".into(), layout);
        Value::Object(out)
    }
}

#[async_trait]
impl ClusterApi for WiredCluster {
    fn scan_drains(&self) {
        if self.mover_enabled {
            self.mover.scan_drains();
        }
    }

    async fn evacuate_backend(&self, backend_name: &str, budget: Duration) -> usize {
        if self.mover_enabled {
            self.mover.evacuate_backend(backend_name, budget).await
        } else {
            0
        }
    }

    fn layout_mode_n(&self) -> (String, u64) {
        if self.switcher_enabled {
            self.switcher.layout_mode_n()
        } else {
            ("tp1".to_string(), 0)
        }
    }

    fn is_drained(&self, backend_name: &str) -> bool {
        is_drained(&self.layout_dir, backend_name)
            || (self.switcher_enabled
                && (!self.switcher.admits(backend_name)
                    || self.switcher.is_follower(backend_name)))
    }

    fn leader_name(&self) -> Option<String> {
        if self.switcher_enabled {
            Some(self.switcher.leader_name().to_string())
        } else {
            None
        }
    }

    fn candidate_leader(&self, home: Option<&str>) -> Option<String> {
        self.switcher_enabled
            .then(|| self.switcher.candidate_leader(home))
    }

    fn admits(&self, backend_name: &str) -> bool {
        !self.switcher_enabled || self.switcher.admits(backend_name)
    }

    fn is_home_reserved(&self, backend_name: &str) -> bool {
        self.switcher_enabled && self.switcher.is_reserved(backend_name)
    }

    fn serving_width(&self, backend_name: &str) -> u32 {
        if self.switcher_enabled {
            self.switcher.serving_width(backend_name)
        } else {
            1
        }
    }

    fn barred_backends(
        &self,
        home: Option<&str>,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
    ) -> Vec<String> {
        if !self.switcher_enabled {
            return Vec::new();
        }
        self.switcher
            .barred_leaders(home, prompt_tokens, uncached_tokens, tp1_only.is_some())
    }

    fn switcher_active(&self) -> bool {
        self.switcher_enabled
    }

    fn layout_stats(&self) -> Value {
        layout_stats_map(&self.layout_dir, &self.group_names)
    }

    fn cluster_stats(&self) -> Value {
        self.stats()
    }

    async fn wait_admission(
        &self,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        max_wait: Duration,
    ) -> Result<u64, String> {
        self.wait_admission_for(None, prompt_tokens, uncached_tokens, tp1_only, cancel_rx, max_wait)
            .await
    }

    async fn wait_admission_for(
        &self,
        home: Option<&str>,
        _prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        max_wait: Duration,
    ) -> Result<u64, String> {
        if !self.switcher_enabled {
            return Ok(0);
        }
        let wait_fut = self
            .switcher
            .wait_admission_for_uncached(home, uncached_tokens, tp1_only, cancel_rx);
        match tokio::time::timeout(max_wait, wait_fut).await {
            Ok(res) => res,
            Err(_) => Err("hold_timeout".to_string()),
        }
    }

    fn should_hold_recovery(&self) -> bool {
        self.switcher_enabled && self.switcher.recovery_possible()
    }

    async fn wait_recovery(
        &self,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        if !self.switcher_enabled {
            return Err("no_recovery".to_string());
        }
        self.switcher.wait_recovery(cancel_rx).await
    }

    fn begin_key_request(&self, key: &str, exportable: bool) {
        if self.mover_enabled {
            self.mover.begin_key_request(key, exportable);
        }
    }

    fn finish_key_request(&self, key: &str) {
        if self.mover_enabled {
            self.mover.finish_key_request(key);
        }
    }

    fn fetch_enabled(&self) -> bool {
        let per_box = self.switcher_enabled && self.switcher.grouped();
        self.peer_fetch_enabled
            && fetch_on(&self.layout_dir)
            && (per_box || self.layout_mode_n().0 == "tp1")
    }

    async fn peer_fetch(
        &self,
        key: &str,
        sid: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        auth_headers: &HeaderMap,
    ) -> Option<PeerFetchResult> {
        if !self.fetch_enabled() {
            return None;
        }
        let closed = |name: &str| self.switcher_enabled && !self.switcher.transfer_open(name);
        let judge = || {
            if self.switcher_enabled && self.switcher.is_follower(&src.name) {
                Some(("follower", "src is a formed TP follower"))
            } else if closed(&src.name) && closed(&dst.name) {
                Some(("closed", "both src and dst not transfer_open"))
            } else if closed(&src.name) {
                Some(("closed", "src not transfer_open"))
            } else if closed(&dst.name) {
                Some(("closed", "dst not transfer_open"))
            } else if self.router.is_down(&src.name) {
                Some(("down", "src backend down"))
            } else {
                None
            }
        };
        let grouped = self.switcher_enabled && self.switcher.grouped();
        let (_source_slot, skip_reason) = if grouped {
            source_slot_then(&self.router, &src.name, judge)
        } else {
            (None, judge())
        };
        if let Some((reason, detail)) = skip_reason {
            return Some(PeerFetchResult {
                ok: false,
                transport: "none".to_string(),
                stage: Some("skipped".to_string()),
                outcome: format!("skipped:{reason}"),
                message: format!("peer fetch skipped ({reason}): {detail}"),
                bytes: 0,
                offer_ms: None,
                transfer_ms: None,
                attach_ms: None,
                total_ms: 0.0,
                terminal: true,
                memory_refused: false,
                duplicate: false,
            });
        }
        let outcome = self
            .peer_fetch
            .fetch_or_wait(key, sid, src, dst, auth_headers, None, false)
            .await;
        match outcome {
            FetchOutcome::Leader(res) | FetchOutcome::WaitedImported(res) => Some(res),
            FetchOutcome::WaitedFailed { result, .. } => Some(result),
            FetchOutcome::WaitedTimeout => Some(PeerFetchResult {
                ok: false,
                transport: "coordinator".to_string(),
                stage: Some("import".to_string()),
                outcome: "import_timeout".to_string(),
                message: "peer fetch waiter timed out".to_string(),
                bytes: 0,
                offer_ms: None,
                transfer_ms: None,
                attach_ms: None,
                total_ms: self.peer_fetch_timeout_s * 1000.0,
                terminal: true,
                memory_refused: false,
                duplicate: false,
            }),
        }
    }

    async fn node_metrics_override(&self, box_name: &str) -> Option<(u16, Vec<u8>, String)> {
        Some(self.window_prober.resolve_node_metrics(box_name).await)
    }

    fn leader_stalled(&self, reason: &str) {
        if self.switcher_enabled {
            self.switcher.leader_stalled(reason);
        }
    }

    fn set_cluster_mode(&self, mode: &str) -> Result<Value, (u16, String)> {
        if !self.switcher_enabled {
            return Err((404, "cluster switcher not enabled".to_string()));
        }
        self.switcher
            .set_manual_mode(mode)
            .map_err(|err| (400, err))
    }

    fn serving_nodes(&self, backend_name: &str) -> Vec<String> {
        let members = if self.switcher_enabled {
            self.switcher.serving_members(backend_name)
        } else {
            vec![backend_name.to_string()]
        };
        let mut boxes = Vec::with_capacity(members.len());
        for m in members {
            if let Some(spec) = self.router.backend_by_name(&m) {
                if !spec.box_name.is_empty() {
                    boxes.push(spec.box_name);
                }
            }
        }
        boxes
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        let mut sigint = signal(SignalKind::interrupt()).expect("install SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn format_bind_addr(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Run the full `mlx-router` v2 server until SIGTERM or SIGINT, flushing state on shutdown.
pub async fn run_server(cfg: AppConfig) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let api_key = resolve_api_key(&cfg)?;
    let _cache_transfer_key = resolve_cache_transfer_key(&cfg)?;

    let mut specs = Vec::with_capacity(cfg.backends.len());
    for b in &cfg.backends {
        specs.push(BackendSpec::from_config(b)?);
    }

    let (host, req_port) = parse_listen(&cfg.listen)?;
    let bind_addr = format_bind_addr(&host, req_port);

    let router = Router::builder(specs.clone())
        .title(cfg.title.clone())
        .api_key(api_key.clone())
        .probe_ttl(cfg.probe_ttl_s)
        .sticky_size(cfg.sticky.table_size)
        .build();

    let wired_feed = WiredFeed::new(&cfg, specs.clone(), api_key.clone());
    if let Some(stats_fn) = wired_feed.request_log_stats_fn() {
        router.set_request_log_stats_fn(stats_fn);
    }

    let sticky_store = cfg.sticky.file.as_deref().map(|raw_path| {
        let store = StickyStore::new(Arc::clone(&router), expand_tilde(raw_path));
        store.load();
        router.set_sticky_store(Arc::clone(&store));
        store
    });

    let sampler = BackendSampler::new(
        specs.clone(),
        api_key.clone(),
        cfg.sampler.interval_s,
        cfg.sampler.history,
    );
    let sampler_api: Arc<dyn SamplerApi> = Arc::clone(&sampler) as Arc<dyn SamplerApi>;

    let display: Option<Arc<DisplayService>> = if cfg.display.enabled {
        Some(DisplayService::new(
            cfg.display.clone(),
            Some(Arc::clone(&sampler_api)),
        )?)
    } else {
        None
    };

    let stats_store: Option<Arc<StatsStore>> = if cfg.stats.enabled {
        let resolved_db: Option<PathBuf> = cfg.stats.db_path.as_deref().map(expand_tilde);
        match StatsStore::open(resolved_db.as_deref(), cfg.stats.electricity_usd_per_kwh) {
            Ok(store) => {
                if let Some(raw_log) = cfg.request_log.path.as_deref() {
                    let expanded = expand_tilde(raw_log);
                    store.schedule_backfill(&expanded);
                }
                if let Some(ref disp) = display {
                    disp.set_stats_store(Arc::clone(&store));
                }
                Some(store)
            }
            Err(err) => {
                emit_structured_log(&json!({
                    "event": "stats_db_open_failed",
                    "path": resolved_db.as_ref().map(|p| p.to_string_lossy().to_string()),
                    "error": err,
                }));
                None
            }
        }
    } else {
        None
    };

    let sidecar_pool: Option<Arc<SidecarPool>> = if cfg.sidecar.enabled {
        let sc_key = resolve_backend_api_key(&cfg)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?
            .or_else(|| api_key.clone());
        let pool = SidecarPool::new(cfg.sidecar.clone(), &specs, sc_key)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        pool.reconcile_on_startup().await;
        Some(pool)
    } else {
        None
    };

    let wired_cluster: Option<Arc<WiredCluster>> = if cfg.cluster.enabled {
        Some(WiredCluster::new_with_sidecar(
            &cfg,
            Arc::clone(&router),
            Some(Arc::clone(&sampler_api)),
            api_key,
            sidecar_pool.clone(),
        )?)
    } else {
        None
    };
    if let (Some(ref disp), Some(ref wired)) = (&display, &wired_cluster) {
        disp.set_rdma_topology(wired.rdma_topology());
    }
    let cluster_api: Arc<dyn ClusterApi> = match wired_cluster {
        Some(ref wired) => Arc::clone(wired) as Arc<dyn ClusterApi>,
        None => Arc::new(NoopCluster),
    };

    // Bind the listening socket BEFORE spawning background threads/tasks so bind errors
    // never leak running background loops or threads.
    let listener = TcpListener::bind(&bind_addr).await?;
    let bound_addr: SocketAddr = listener.local_addr()?;
    let listen_disp = format_bind_addr(&host, bound_addr.port());

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut bg_handles: Vec<JoinHandle<()>> = Vec::new();

    if let Some(ref store) = sticky_store {
        store.start();
    }
    bg_handles.push(sampler.start(shutdown_rx.clone()));
    if let Some(ref svc) = display {
        bg_handles.push(svc.start(shutdown_rx.clone()));
    }
    if let Some(ref wired) = wired_cluster {
        wired.prime_switcher().await;
        bg_handles.extend(wired.start_loops(shutdown_rx.clone()));
    }

    let read_timeout = crate::util::safe_duration_secs(
        cfg.read_timeout_s,
        0.1,
        crate::util::MAX_SAFE_DURATION_SECS,
    );
    let mut state = ProxyState::new(Arc::clone(&router))
        .with_sampler(sampler_api)
        .with_cluster(cluster_api)
        .with_feed(wired_feed as Arc<dyn FeedApi>)
        .with_read_timeout(read_timeout)
        .with_prompt_tail_chars(cfg.feed.prompt_tail_chars);
    if let Some(ref disp) = display {
        state = state.with_display(Arc::clone(disp) as Arc<dyn DisplayApi>);
    }
    if let Some(ref st) = stats_store {
        state = state.with_stats_store(Arc::clone(st));
    }
    if let Some(ref sc) = sidecar_pool {
        state = state.with_sidecar(Arc::clone(sc));
    }
    let state = Arc::new(state);

    println!(
        "mlx-router {} listening on {} ({} backends)",
        crate::VERSION,
        listen_disp,
        specs.len()
    );
    let _ = std::io::stdout().flush();

    let server_fut = serve_listener(listener, state, shutdown_rx);
    tokio::pin!(server_fut);
    let sig_fut = wait_for_shutdown_signal();
    tokio::pin!(sig_fut);

    let server_res = tokio::select! {
        res = &mut server_fut => {
            let _ = shutdown_tx.send(true);
            res
        }
        _ = &mut sig_fut => {
            let _ = shutdown_tx.send(true);
            server_fut.await
        }
    };

    let drain_deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
    for mut handle in bg_handles {
        let now = tokio::time::Instant::now();
        if now >= drain_deadline {
            handle.abort();
            continue;
        }
        tokio::select! {
            _ = &mut handle => {}
            _ = tokio::time::sleep_until(drain_deadline) => {
                handle.abort();
            }
        }
    }

    if let Some(disp) = display {
        disp.save_state();
    }
    if let Some(st) = stats_store {
        let st_ref = Arc::clone(&st);
        match tokio::task::spawn_blocking(move || st.shutdown_checked()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                let (gap_reqs, gap_pwr, write_errs) = st_ref.gap_snapshot();
                emit_structured_log(&json!({
                    "event": "stats_db_shutdown_error",
                    "error": err,
                    "unpersisted_gap_requests": gap_reqs,
                    "unpersisted_gap_power_deltas": gap_pwr,
                    "write_errors": write_errs,
                }));
            }
            Err(err) => {
                let (gap_reqs, gap_pwr, write_errs) = st_ref.gap_snapshot();
                emit_structured_log(&json!({
                    "event": "stats_db_shutdown_error",
                    "error": format!("join error: {err}"),
                    "unpersisted_gap_requests": gap_reqs,
                    "unpersisted_gap_power_deltas": gap_pwr,
                    "write_errors": write_errs,
                }));
            }
        }
    }
    if let Some(store) = sticky_store {
        let _ = tokio::task::spawn_blocking(move || store.stop()).await;
    }

    server_res?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::test_support::make_spec;
    use crate::types::{
        DisplayConfig, FeedConfig, MirrorConfig, MoverConfig, PeerFetchConfig, RequestLogConfig,
        SamplerConfig, StickyConfig, SwitcherConfig, WatchdogConfig,
    };
    use tempfile::TempDir;

    fn test_cfg(layout_dir: &Path) -> AppConfig {
        AppConfig {
            listen: "127.0.0.1:0".to_string(),
            title: "test".to_string(),
            api_key_env: None,
            api_key_file: None,
            read_timeout_s: 30.0,
            probe_ttl_s: 3.0,
            backends: vec![
                crate::types::BackendConfig {
                    name: "S1".to_string(),
                    url: "http://127.0.0.1:11301".to_string(),
                    box_name: "studio1".to_string(),
                    mem_total_gb: Some(256.0),
                    chip: None,
                    cpu_cores: None,
                    gpu_cores: None,
                },
                crate::types::BackendConfig {
                    name: "S2".to_string(),
                    url: "http://127.0.0.1:11302".to_string(),
                    box_name: "studio2".to_string(),
                    mem_total_gb: Some(256.0),
                    chip: None,
                    cpu_cores: None,
                    gpu_cores: None,
                },
            ],
            sticky: StickyConfig {
                table_size: 128,
                file: None,
            },
            request_log: RequestLogConfig {
                path: None,
                max_mb: 10.0,
            },
            feed: FeedConfig {
                size: 100,
                prompt_tail_chars: 200,
            },
            sampler: SamplerConfig {
                interval_s: 1.0,
                history: 10,
            },
            display: DisplayConfig {
                enabled: false,
                nodes: vec![],
                layout: "auto".to_string(),
                rotate_s: 10.0,
                ttl_s: 30.0,
                ingest_key_file: None,
                state_file: None,
                dim: None,
                tz: "UTC".to_string(),
                ha_dim: None,
                mirror: MirrorConfig {
                    enabled: false,
                    url: None,
                    key_file: None,
                },
            },
            cluster: crate::types::ClusterConfig {
                enabled: true,
                layout_dir: layout_dir.to_string_lossy().to_string(),
                internal_key_file: None,
                cache_transfer_key_file: None,
                backend_api_key_file: None,
                members: Default::default(),
                node_addrs: Default::default(),
                rdma_links: vec![],
                window_ports: vec![],
                peer_fetch: PeerFetchConfig {
                    enabled: true,
                    transport: TransportMode::Auto,
                    timeout_s: 5.0,
                    offer_grace_ms: 5000,
                    min_bytes_per_s: 1_000_000,
                },
                mover: MoverConfig {
                    enabled: true,
                    interval_s: 1.0,
                    max_concurrent: 1,
                },
                switcher: SwitcherConfig {
                    enabled: true,
                    leader: Some("S1".to_string()),
                    up_stable_s: 1.0,
                    calm_s: 10.0,
                    backoff_s: 10.0,
                    hold_max_s: 2.0,
                    down_drain_s: 5.0,
                    recover_hold_s: 10.0,
                    recover_hold_max: 8,
                    tp4_floor_mib: 16384,
                    hold_s: 30.0,
                    tp2_floor_mib: 16384,
                    groups: None,
                },
                watchdog: WatchdogConfig {
                    enabled: true,
                    poll_s: 1.0,
                    stall_s: 10.0,
                    prefill_stall_s: 20.0,
                },
            },
            stats: crate::types::StatsConfig {
                enabled: false,
                db_path: None,
                electricity_usd_per_kwh: 0.15,
            },
            sidecar: crate::types::SidecarConfig::default(),
        }
    }

    #[tokio::test]
    async fn wired_cluster_exposes_restarts_skipped_down_and_switch_peak() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("fetch.on"), "").unwrap();
        let cfg = test_cfg(dir.path());
        let specs = vec![
            make_spec("S1", 11301, "studio1"),
            make_spec("S2", 11302, "studio2"),
        ];
        let router = Router::builder(specs.clone()).build();
        let wired = WiredCluster::new(&cfg, Arc::clone(&router), None, None).unwrap();

        // Watchdog stats expose restarts/stalls/leader_stalls directly from ProgressWatchdog
        let wd = &wired.stats()["watchdog"];
        assert_eq!(wd["restarts"], json!(0));
        assert_eq!(wd["stalls"], json!(0));
        assert_eq!(wd["leader_stalls"], json!(0));

        // SwitchHost peak tracking
        let sh = ClusterSwitchHost {
            router: Arc::clone(&router),
            layout_dir: dir.path().to_path_buf(),
            mover: OnceLock::new(),
            sidecar: None,
        };
        {
            let _g1 = router.generation_guard();
            let _g2 = router.generation_guard();
        }
        assert_eq!(sh.take_generation_peak(), 2);
        assert_eq!(sh.take_generation_peak(), 0);

        // peer_fetch when src is down returns skipped:down
        router.mark_down("S1", "test");
        let pf = wired
            .peer_fetch("k", "sid", &specs[0], &specs[1], &HeaderMap::new())
            .await
            .expect("peer_fetch should return skipped result");
        assert!(!pf.ok);
        assert_eq!(pf.outcome, "skipped:down");

        // A transfer is judged only once its source slot is held, and the slot outlives the verdict.
        let (slot, held_while_judged) =
            source_slot_then(&router, "S2", || router.inflight_of(&["S2".to_string()]));
        assert_eq!(held_while_judged, 1);
        assert_eq!(router.inflight_of(&["S2".to_string()]), 1);
        drop(slot);
        assert_eq!(router.inflight_of(&["S2".to_string()]), 0);

        // Switcher not yet polled -> admits false and is_drained true
        assert!(!wired.admits("S1"));

        // Switcher disabled -> set_cluster_mode returns 404 and stats expose empty available_modes
        let mut cfg_off = test_cfg(dir.path());
        cfg_off.cluster.switcher.enabled = false;
        let wired_off = WiredCluster::new(&cfg_off, Arc::clone(&router), None, None).unwrap();
        assert_eq!(wired_off.stats()["switcher"]["available_modes"], json!([]));
        let err = wired_off
            .set_cluster_mode("tp1")
            .expect_err("disabled switcher must reject mode changes");
        assert_eq!(err.0, 404);
        assert!(wired.is_drained("S1"));
    }
}
