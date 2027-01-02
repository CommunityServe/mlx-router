//! Server wiring: WiredFeed, WiredCluster, and run_server lifecycle (owned by V2-U8).

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, TryRecvError, TrySendError};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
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
use crate::cluster::rdma_topology::{RdmaTopologyStore, TopologyOrigin};
use crate::cluster::sleep::{IdleSleepController, SleepHost, SystemSleepTransport};
use crate::cluster::switcher::{
    SolverReleaseOutcome, SwitchController, SwitchHost, SwitchSolverSnapshot,
};
use crate::cluster::watchdog::{ProgressWatchdog, WatchdogHost};
use crate::config::{
    resolve_api_key, resolve_backend_api_key, resolve_cache_transfer_key, resolve_client_keys_store,
};
use crate::display::service::DisplayService;
use crate::feed::direct::{DirectCache, DIRECT_DEADLINE_S, DIRECT_TIMEOUT_S};
use crate::feed::{RequestFeed, RequestLog};
use crate::proxy::{serve_listener, FeedApi, ProxyState, SolverCompletionHook, SolverCompletionReport};
use crate::router::sticky::StickyStore;
use crate::router::{Router, RouterSolverSnapshot, ACTIVE_S};
use crate::sampler::{BackendSampler, RawBackendPoll, SolverPollFailureHook, SolverPollHook};
use crate::sidecar::SidecarPool;
use crate::solver::model::{
    CompletionObs, ObsRejectReason, PollSample, SessionPhase, SessionPoll,
};
use crate::solver::policy::WaiterSnapshot;
use crate::solver::signature::{
    classify_topology_snapshot, sanitize_engine_build, NodeHwProfile, TopologyClass, UnitSignature,
};
use crate::solver::sim::{
    generate_candidates, GroupSpec, Partition, RoutingPolicy, SimJob, TransitionParams,
};
use crate::solver::{
    SolverConfig, SolverEngine, SolverObs, SolverPolicy, TickDecision, WorkloadSnapshot,
};
use crate::stats::{MetaKey, StatsStore, MAX_META_VALUE_BYTES};
use crate::types::{
    unix_now_s, AppConfig, BackendSpec, ClusterApi, ClusterConfig, DisplayApi, NoopCluster,
    PeerFetchResult, PromptCredit, SamplerApi, TransportMode,
};
use crate::util::{emit_structured_log, expand_tilde, parse_listen};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
const SOLVER_OBS_CHANNEL_CAP: usize = 512;
const SOLVER_TICK_INTERVAL: Duration = Duration::from_secs(1);
const SOLVER_FLUSH_INTERVAL_S: f64 = 60.0;

/// Production `FeedApi` wrapping `RequestFeed`, optional `0600` `RequestLog` (seeded at boot),
/// and `DirectCache`.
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
    fn rows(&self) -> &RequestFeed {
        &self.feed
    }

    fn write_log(&self, entry: &Value) {
        if let Some(ref log) = self.log {
            log.write(entry);
        }
    }

    async fn direct_report(&self) -> Value {
        match self.direct {
            Some(ref dc) => serde_json::to_value(dc.snapshot().await).unwrap_or_else(|_| json!({})),
            None => json!({}),
        }
    }
}

/// Drained by a layout marker, borrowed by the sidecar pool, or sleeping/draining for idle sleep.
fn borrowed_or_drained(
    layout_dir: &Path,
    sidecar: Option<&Arc<SidecarPool>>,
    idle_sleep: Option<&Arc<IdleSleepController>>,
    backend_name: &str,
) -> bool {
    is_drained(layout_dir, backend_name)
        || sidecar.is_some_and(|s| s.is_sidecar_owned(backend_name))
        || idle_sleep.is_some_and(|s| s.is_barred(backend_name))
}

/// Peer fetch is per box under grouped switching or with the switcher off; otherwise TP1 only.
fn peer_fetch_open(cfg: &ClusterConfig, switcher: &SwitchController, layout_dir: &Path) -> bool {
    cfg.peer_fetch.enabled
        && fetch_on(layout_dir)
        && (!cfg.switcher.enabled || switcher.grouped() || switcher.layout_mode_n().0 == "tp1")
}

/// Take `src`'s slot, then judge the transfer. A layout transition reserves a box and then
/// reads its slots, so with the slot taken first either `judge` sees the reservation or the
/// transition sees the slot. The request already holds the destination's slot.
fn source_slot_then<T>(
    router: &Arc<Router>,
    src: &str,
    judge: impl FnOnce() -> T,
) -> (Option<crate::router::InflightGuard>, T) {
    let slot = router.transfer_inflight_guard(src);
    (slot, judge())
}

struct RouterInflightTracker {
    router: Arc<Router>,
}

impl InflightTracker for RouterInflightTracker {
    fn acquire(&self, backend_name: &str) {
        let _ = self.router.acquire_transfer_inflight(backend_name);
    }

    fn release(&self, backend_name: &str) {
        let _ = self.router.release_transfer_inflight(backend_name);
    }
}

struct ClusterSwitchHost {
    router: Arc<Router>,
    layout_dir: PathBuf,
    mover: OnceLock<Weak<Mover>>,
    sidecar: Option<Arc<SidecarPool>>,
    idle_sleep: OnceLock<Weak<IdleSleepController>>,
}

impl ClusterSwitchHost {
    async fn preimport_scoped(
        &self,
        leader: &BackendSpec,
        sources: Option<&[String]>,
        budget_s: f64,
        max_fraction: Option<f64>,
    ) -> Value {
        let Some(mover) = self.mover.get().and_then(Weak::upgrade) else {
            return json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0});
        };
        let budget =
            crate::util::safe_duration_secs(budget_s, 0.1, crate::util::MAX_SAFE_DURATION_SECS);
        let rep = match max_fraction {
            Some(fraction) => {
                mover
                    .preimport_from_fraction(&leader.name, sources, budget, fraction)
                    .await
            }
            None => mover.preimport_from(&leader.name, sources, budget).await,
        };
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

    fn long_prefills(&self) -> u64 {
        self.router.long_prefills()
    }

    fn inflight_of(&self, backend_names: &[String]) -> u64 {
        self.router.inflight_of(backend_names)
    }

    fn is_borrowed_or_drained(&self, backend_name: &str) -> bool {
        let sleep = self.idle_sleep.get().and_then(Weak::upgrade);
        borrowed_or_drained(&self.layout_dir, self.sidecar.as_ref(), sleep.as_ref(), backend_name)
    }

    fn is_sleeping(&self, backend_name: &str) -> bool {
        self.idle_sleep
            .get()
            .and_then(Weak::upgrade)
            .is_some_and(|s| s.is_sleeping_or_waking(backend_name))
    }

    fn is_backend_down(&self, backend_name: &str) -> bool {
        self.router.is_down(backend_name)
    }

    fn mark_backend_down(&self, backend_name: &str) {
        let _ = self
            .router
            .mark_down(backend_name, "switcher: no release report");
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
        self.preimport_scoped(leader, None, budget_s, None).await
    }

    async fn preimport_from(
        &self,
        leader: &BackendSpec,
        sources: &[String],
        budget_s: f64,
    ) -> Value {
        self.preimport_scoped(leader, Some(sources), budget_s, None)
            .await
    }

    async fn preimport_from_fraction(
        &self,
        leader: &BackendSpec,
        sources: &[String],
        budget_s: f64,
        fraction: f64,
    ) -> Value {
        self.preimport_scoped(leader, Some(sources), budget_s, Some(fraction))
            .await
    }

    fn log_event(&self, event: Value) {
        emit_structured_log(&event);
    }
}

struct ClusterMoverHost {
    router: Arc<Router>,
    layout_dir: PathBuf,
    cfg: ClusterConfig,
    switcher: Arc<SwitchController>,
    api_key: Option<String>,
    sidecar: Option<Arc<SidecarPool>>,
    idle_sleep: Option<Arc<IdleSleepController>>,
}

impl ClusterMoverHost {
    /// `(home, has_sid, candidate)` for every sticky key seen within `max_age_s`.
    fn recent_sessions(&self, max_age_s: f64) -> Vec<(String, bool, IdleCandidate)> {
        let table = self.router.sticky_table_snapshot();
        let (_, meta) = self.router.key_meta_snapshot();
        let now = unix_now_s();
        table
            .into_iter()
            .filter_map(|(key, home)| {
                let m = meta.get(&key).filter(|m| now - m.last <= max_age_s)?;
                let candidate = IdleCandidate {
                    key,
                    tokens: m.tokens,
                    last: m.last,
                };
                Some((home, m.sid.is_some(), candidate))
            })
            .collect()
    }
}

/// Order active rebalance candidates with substantial sessions (`>= 2048` tok) ahead of tiny one-shots.
pub fn order_active_session_keys(mut items: Vec<IdleCandidate>) -> Vec<String> {
    const SUBSTANTIAL_TOKENS: u64 = 2048;
    items.sort_by(|a, b| {
        let a_big = a.tokens.is_some_and(|t| t >= SUBSTANTIAL_TOKENS);
        let b_big = b.tokens.is_some_and(|t| t >= SUBSTANTIAL_TOKENS);
        b_big
            .cmp(&a_big)
            .then_with(|| b.last.total_cmp(&a.last))
    });
    items.into_iter().map(|c| c.key).collect()
}

impl MoverHost for ClusterMoverHost {
    fn layout_dir(&self) -> &Path {
        &self.layout_dir
    }

    fn fetch_enabled(&self) -> bool {
        peer_fetch_open(&self.cfg, &self.switcher, &self.layout_dir)
    }

    fn transfer_open(&self, backend_name: &str) -> bool {
        !self.cfg.switcher.enabled || self.switcher.transfer_open(backend_name)
    }

    fn preimport_open(&self, backend_name: &str) -> bool {
        !self.cfg.switcher.enabled || self.switcher.preimport_open(backend_name)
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
                let drained = borrowed_or_drained(&self.layout_dir, self.sidecar.as_ref(), self.idle_sleep.as_ref(), &spec.name);
                let admits = !self.cfg.switcher.enabled || self.switcher.admits(&spec.name);
                let tp_width = if self.cfg.switcher.enabled {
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
        let items: Vec<IdleCandidate> = self
            .recent_sessions(max_age_s)
            .into_iter()
            .filter(|(home, has_sid, _)| *has_sid && home == backend_name)
            .map(|(_, _, c)| c)
            .collect();
        order_active_session_keys(items)
    }

    fn idle_candidates(
        &self,
        backend_name: &str,
        max_age_s: f64,
        exclude: &HashSet<String>,
    ) -> Vec<IdleCandidate> {
        self.recent_sessions(max_age_s)
            .into_iter()
            .filter(|(home, has_sid, c)| {
                *has_sid && home == backend_name && !exclude.contains(&c.key)
            })
            .map(|(_, _, c)| c)
            .collect()
    }

    fn preimport_candidates(
        &self,
        leader_name: &str,
        max_age_s: f64,
    ) -> (Vec<(String, IdleCandidate)>, usize) {
        let mut tagged = Vec::new();
        let mut untagged = 0usize;
        for (home, has_sid, candidate) in self.recent_sessions(max_age_s) {
            if home == leader_name {
                continue;
            }
            if has_sid {
                tagged.push((home, candidate));
            } else {
                untagged += 1;
            }
        }
        (tagged, untagged)
    }

    fn acquire_inflight(&self, backend_name: &str) {
        let _ = self.router.acquire_transfer_inflight(backend_name);
    }

    fn release_inflight(&self, backend_name: &str) {
        let _ = self.router.release_transfer_inflight(backend_name);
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
        let bearer = |key| HeaderValue::from_str(&format!("Bearer {key}")).ok();
        self.api_key
            .as_ref()
            .and_then(bearer)
            .map(|hv| (http::header::AUTHORIZATION, hv))
            .into_iter()
            .collect()
    }

    fn log_event(&self, entry: Value) {
        emit_structured_log(&entry);
    }
}

struct ClusterSleepHost {
    router: Arc<Router>,
    switcher: Option<Arc<SwitchController>>,
    sidecar: Option<Arc<SidecarPool>>,
    display: Option<Arc<DisplayService>>,
    allow_without_latch_guard: bool,
    layout_dir: PathBuf,
}

impl ClusterSleepHost {
    fn pinned_multi(&self) -> bool {
        self.switcher.as_ref().is_some_and(|s| s.manual_pinned_width().is_some_and(|w| w > 1))
    }
}

impl SleepHost for ClusterSleepHost {
    fn cluster_busy(&self) -> bool {
        self.router.total_inflight() > 0 || self.router.active_generations() > 0 || self.pinned_multi()
    }
    fn node_blocker(&self, backend: &str, bx: &str) -> Option<&'static str> {
        if self.pinned_multi() { Some("cluster manual mode pinned to multi-node TP") }
        else if self.router.inflight_of(&[backend.to_string()]) > 0 { Some("backend has inflight requests") }
        else if self.sidecar.as_ref().is_some_and(|s| s.is_sidecar_owned(backend)) { Some("backend is owned by sidecar") }
        else if is_drained(&self.layout_dir, backend) { Some("backend is borrowed or operator-drained") }
        else if !self.allow_without_latch_guard && self.display.as_ref().is_none_or(|d| d.is_node_latch_busy(bx)) {
            Some("active or unknown Latch state")
        } else { None }
    }
    fn is_in_tp1_idle(&self, backend: &str) -> bool {
        self.router.inflight_of(&[backend.to_string()]) == 0
            && self.switcher.as_ref().is_none_or(|s| {
                !s.is_transitioning() && !s.is_reserved(backend) && !s.is_follower(backend) && s.serving_width(backend) <= 1
            })
    }
    fn other_serving_backends(&self, excluding: &str) -> Vec<String> {
        self.router.backend_specs().into_iter()
            .filter(|b| b.name != excluding && !self.router.is_down(&b.name)
                && !is_drained(&self.layout_dir, &b.name)
                && !self.sidecar.as_ref().is_some_and(|s| s.is_sidecar_owned(&b.name)))
            .map(|b| b.name).collect()
    }
    fn wake_switcher(&self) { if let Some(ref s) = self.switcher { s.wake_loop(); } }
    fn set_backend_sleeping(&self, backend: &str, sleeping: bool) {
        self.router.set_sleeping(backend, sleeping);
    }
    fn is_operator_drained(&self, backend: &str) -> bool {
        is_drained(&self.layout_dir, backend)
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

#[derive(Debug, Clone, Default)]
struct BackendRuntimeMeta {
    model: Option<String>,
    build: Option<String>,
    process_start_s: Option<f64>,
    chip: Option<String>,
    gpu_cores: Option<u32>,
    mem_total_gb: Option<f64>,
    restart_gen: u64,
}

struct QueuedSolverObs {
    obs: SolverObs,
    restart_gen: u64,
}

type BackendMetaCache = BTreeMap<String, BackendRuntimeMeta>;

struct SolverRuntime {
    engine: Arc<SolverEngine>,
    obs_tx: mpsc::SyncSender<QueuedSolverObs>,
    obs_rx: Mutex<mpsc::Receiver<QueuedSolverObs>>,
    stats_store: Option<Arc<StatsStore>>,
    switch_cache: RwLock<Option<Arc<SwitchSolverSnapshot>>>,
    /// Latest sampler-reported model, build, process start, and hardware per backend.
    backend_meta: RwLock<BackendMetaCache>,
    /// Last restart generation seen by `drain_solver_obs` per backend.
    seen_restart_gen: Mutex<BTreeMap<String, u64>>,
    specs: Vec<BackendSpec>,
    sidecar: Option<Arc<SidecarPool>>,
    idle_sleep: Option<Arc<IdleSleepController>>,
    layout_dir: PathBuf,
}

impl SolverRuntime {
    fn new(
        engine: Arc<SolverEngine>,
        stats_store: Option<Arc<StatsStore>>,
        specs: Vec<BackendSpec>,
        sidecar: Option<Arc<SidecarPool>>,
        idle_sleep: Option<Arc<IdleSleepController>>,
        layout_dir: PathBuf,
    ) -> Self {
        let (obs_tx, obs_rx) = mpsc::sync_channel(SOLVER_OBS_CHANNEL_CAP);
        Self {
            engine,
            obs_tx,
            obs_rx: Mutex::new(obs_rx),
            stats_store,
            switch_cache: RwLock::new(None),
            backend_meta: RwLock::new(BTreeMap::new()),
            seen_restart_gen: Mutex::new(BTreeMap::new()),
            specs,
            sidecar,
            idle_sleep,
            layout_dir,
        }
    }

    fn restart_gen_for(&self, backend_name: &str) -> u64 {
        self.backend_meta
            .read()
            .ok()
            .and_then(|m| m.get(backend_name).map(|e| e.restart_gen))
            .unwrap_or(0)
    }

    fn try_send_obs(&self, obs: SolverObs) {
        let restart_gen = match &obs {
            SolverObs::Poll(p) => self.restart_gen_for(&p.instance_id),
            SolverObs::Completion(c) => self.restart_gen_for(&c.instance_id),
            _ => 0,
        };
        if let Err(TrySendError::Full(_)) = self.obs_tx.try_send(QueuedSolverObs { obs, restart_gen }) {
            self.engine.note_obs_dropped();
        }
    }

    fn spec_by_name(&self, name: &str) -> Option<&BackendSpec> {
        self.specs.iter().find(|s| s.name == name)
    }

    fn cached_switch(&self) -> Option<Arc<SwitchSolverSnapshot>> {
        self.switch_cache
            .read()
            .ok()
            .and_then(|g| g.as_ref().map(Arc::clone))
    }

    fn meta_snapshot(&self) -> BackendMetaCache {
        self.backend_meta
            .read()
            .map(|m| m.clone())
            .unwrap_or_default()
    }

    fn record_backend_meta(&self, raw: &RawBackendPoll) -> BackendMetaCache {
        let Ok(mut map) = self.backend_meta.write() else {
            return BackendMetaCache::new();
        };
        let entry = map.entry(raw.backend_name.clone()).or_default();
        let start_changed = match (entry.process_start_s, raw.process_start_s) {
            (Some(prev), Some(cur)) => (prev - cur).abs() > f64::EPSILON,
            (Some(_), None) | (None, Some(_)) => true,
            (None, None) => false,
        };
        if start_changed || raw.restarted {
            entry.build = None;
            entry.restart_gen = entry.restart_gen.wrapping_add(1);
            if raw.model.is_none() {
                entry.model = None;
            }
        }
        entry.process_start_s = raw.process_start_s;
        if raw.engine_build.is_some() {
            entry.build = raw.engine_build.clone();
        }
        if raw.model.is_some() {
            entry.model = raw.model.clone();
        }
        if raw.chip.is_some() {
            entry.chip = raw.chip.clone();
        }
        if raw.gpu_cores.is_some() {
            entry.gpu_cores = raw.gpu_cores;
        }
        if raw.mem_total_gb.is_some() {
            entry.mem_total_gb = raw.mem_total_gb;
        }
        map.clone()
    }

    fn invalidate_backend_build(&self, backend_name: &str) {
        let Ok(mut map) = self.backend_meta.write() else {
            return;
        };
        if let Some(entry) = map.get_mut(backend_name) {
            entry.build = None;
            entry.process_start_s = None;
            entry.restart_gen = entry.restart_gen.wrapping_add(1);
        }
    }
}

struct SolverPersistenceState {
    last_flush_s: f64,
    pending_tombstone_ack: Option<mpsc::Receiver<Result<u64, ()>>>,
    pending_dirty_ack: Option<mpsc::Receiver<Result<u64, ()>>>,
}

impl SolverPersistenceState {
    fn new(now_s: f64) -> Self {
        Self {
            last_flush_s: now_s,
            pending_tombstone_ack: None,
            pending_dirty_ack: None,
        }
    }

    fn poll_ack(
        slot: &mut Option<mpsc::Receiver<Result<u64, ()>>>,
        on_ok: impl FnOnce(u64),
    ) {
        let Some(rx) = slot.as_ref() else {
            return;
        };
        match rx.try_recv() {
            Ok(Ok(acked_gen)) => {
                on_ok(acked_gen);
                *slot = None;
            }
            Ok(Err(())) | Err(TryRecvError::Disconnected) => {
                *slot = None;
            }
            Err(TryRecvError::Empty) => {}
        }
    }

    fn poll(&mut self, engine: &SolverEngine, store: &StatsStore, now_s: f64) {
        Self::poll_ack(&mut self.pending_tombstone_ack, |g| engine.ack_tombstone(g));
        Self::poll_ack(&mut self.pending_dirty_ack, |g| engine.ack_dirty(g));
        if let Some(tgen) = engine.pending_tombstone_gen() {
            if self.pending_tombstone_ack.is_none() {
                let (ack_tx, ack_rx) = mpsc::sync_channel(1);
                if store.upsert_meta_try(MetaKey::SolverPosteriorV1, None, tgen, Some(ack_tx)) {
                    self.pending_tombstone_ack = Some(ack_rx);
                }
            }
            return;
        }
        if self.pending_dirty_ack.is_none()
            && engine.is_dirty()
            && now_s - self.last_flush_s >= SOLVER_FLUSH_INTERVAL_S
        {
            if let Some((dgen, json)) = engine.export_posterior_json(MAX_META_VALUE_BYTES) {
                let (ack_tx, ack_rx) = mpsc::sync_channel(1);
                if store.upsert_meta_try(MetaKey::SolverPosteriorV1, Some(json), dgen, Some(ack_tx))
                {
                    self.pending_dirty_ack = Some(ack_rx);
                    self.last_flush_s = now_s;
                }
            }
        }
    }
}

fn restore_or_fresh_solver(
    solver_cfg: SolverConfig,
    stats_store: Option<&StatsStore>,
    has_db_path: bool,
    now_s: f64,
) -> Result<Arc<SolverEngine>, String> {
    if solver_cfg.policy != SolverPolicy::Legacy && has_db_path {
        if let Some(store) = stats_store {
            if let Some(raw) = store.read_meta_blocking(MetaKey::SolverPosteriorV1) {
                match SolverEngine::from_restored_json(solver_cfg.clone(), &raw, now_s) {
                    Ok(engine) => {
                        emit_structured_log(&json!({
                            "event": "solver_posterior_restored",
                            "policy": solver_cfg.policy.as_str(),
                            "models": engine.snapshot().model_count,
                            "edges": engine.snapshot().edge_count,
                        }));
                        return Ok(Arc::new(engine));
                    }
                    Err(err) => {
                        emit_structured_log(&json!({
                            "event": "solver_posterior_restore_rejected",
                            "policy": solver_cfg.policy.as_str(),
                            "error": err,
                        }));
                    }
                }
            }
        }
    }
    Ok(Arc::new(SolverEngine::new(solver_cfg)?))
}

fn solver_session_phase(raw: &str) -> SessionPhase {
    if raw.eq_ignore_ascii_case("decode") || raw.eq_ignore_ascii_case("generating") {
        SessionPhase::Decode
    } else if raw.eq_ignore_ascii_case("prefill") || raw.eq_ignore_ascii_case("prefilling") {
        SessionPhase::Prefill
    } else {
        SessionPhase::Other
    }
}

fn resolve_model_and_build(
    backend_name: &str,
    meta_map: &BackendMetaCache,
) -> (String, String) {
    let meta = meta_map.get(backend_name);
    let model = meta
        .and_then(|m| m.model.clone())
        .unwrap_or_else(|| "pending".to_string());
    let build = sanitize_engine_build(meta.and_then(|m| m.build.as_deref()), backend_name);
    (model, build)
}

fn resolve_hw_profile(
    spec: &BackendSpec,
    meta_map: &BackendMetaCache,
) -> Option<NodeHwProfile> {
    let meta = meta_map.get(&spec.name);
    let mem_gb = meta.and_then(|m| m.mem_total_gb).or(spec.mem_total_gb);
    let mem_gib = mem_gb
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|g| g.round().clamp(1.0, u32::MAX as f64) as u32);
    NodeHwProfile::from_raw(
        &spec.name,
        meta.and_then(|m| m.chip.as_deref()).or(spec.chip.as_deref()),
        meta.and_then(|m| m.gpu_cores).or(spec.gpu_cores),
        mem_gib,
    )
    .ok()
}

fn build_group_signature(
    rt: &SolverRuntime,
    meta_map: &BackendMetaCache,
    members: &[String],
    leader: &str,
    topology: Option<(TopologyClass, &[Vec<u8>])>,
) -> Option<UnitSignature> {
    let (model_id, build) = resolve_model_and_build(leader, meta_map);
    let profiles: Vec<NodeHwProfile> = members
        .iter()
        .map(|m| rt.spec_by_name(m).and_then(|s| resolve_hw_profile(s, meta_map)))
        .collect::<Option<_>>()?;
    let leader_idx = members.iter().position(|m| m == leader).unwrap_or(0);
    match topology {
        Some((class, matrix)) => {
            UnitSignature::canonicalize(&model_id, &build, leader_idx, profiles, class, matrix).ok()
        }
        // Adopted groups have no authoritative formation matrix and stay Unknown.
        None => UnitSignature::adopted_unknown(&model_id, &build, leader_idx, profiles).ok(),
    }
}

struct SolverBuildCtx<'a> {
    rt: &'a SolverRuntime,
    meta_map: &'a BackendMetaCache,
    cfg: &'a ClusterConfig,
}

struct GroupSpecFlags {
    room_mib: u64,
    transfer_open: bool,
    healthy: bool,
    leased_or_sidecar: bool,
}

fn build_group_spec(
    ctx: &SolverBuildCtx<'_>,
    name: &str,
    members: &[String],
    leader: &str,
    topology: Option<(TopologyClass, &[Vec<u8>])>,
    flags: GroupSpecFlags,
) -> Option<GroupSpec> {
    let signature = build_group_signature(ctx.rt, ctx.meta_map, members, leader, topology)?;
    let floor_mib = if members.len() >= 4 {
        ctx.cfg.switcher.tp4_floor_mib
    } else {
        ctx.cfg.switcher.tp2_floor_mib
    };
    Some(GroupSpec {
        name: name.to_string(),
        members: members.to_vec(),
        leader: leader.to_string(),
        signature,
        width: members.len() as u8,
        max_slots: 32,
        room_mib: flags.room_mib,
        floor_mib,
        transfer_open: flags.transfer_open,
        healthy: flags.healthy,
        leased_or_sidecar: flags.leased_or_sidecar,
    })
}

struct BackendAttribution {
    signature: UnitSignature,
    tenure: u64,
    is_leader: bool,
    unresolved: bool,
    reserved: bool,
    leased_or_sidecar: bool,
}

fn backend_attribution(
    rt: &SolverRuntime,
    sw: &SwitchSolverSnapshot,
    meta_map: &BackendMetaCache,
    backend_name: &str,
) -> Option<BackendAttribution> {
    let b_state = sw.backend_states.get(backend_name);
    let unresolved = b_state.is_some_and(|s| s.unresolved);
    let reserved = b_state.is_some_and(|s| s.reserved);
    let b_parked = b_state.is_some_and(|s| s.leased_or_sidecar);

    if let Some(group) = sw
        .groups
        .iter()
        .find(|g| g.formed && g.members.iter().any(|m| m == backend_name))
    {
        let topo = group
            .formed_topology
            .as_ref()
            .map(|ft| (ft.class, ft.edge_matrix.as_slice()));
        let signature = build_group_signature(rt, meta_map, &group.members, &group.leader, topo)?;
        let tenure = sw.backend_states.get(&group.leader).map_or(0, |s| s.tenure);
        return Some(BackendAttribution {
            signature,
            tenure,
            is_leader: group.leader == backend_name,
            unresolved,
            reserved,
            leased_or_sidecar: group.leased_or_sidecar || b_parked,
        });
    }

    let members = [backend_name.to_string()];
    let single_matrix = [vec![0u8]];
    let signature = build_group_signature(
        rt,
        meta_map,
        &members,
        backend_name,
        Some((TopologyClass::SingleNode, &single_matrix)),
    )?;
    let group_parked = sw
        .groups
        .iter()
        .any(|g| g.formed && g.members.iter().any(|m| m == backend_name) && g.leased_or_sidecar);
    Some(BackendAttribution {
        signature,
        tenure: b_state.map_or(0, |s| s.tenure),
        is_leader: true,
        unresolved,
        reserved,
        leased_or_sidecar: b_parked || group_parked,
    })
}

fn build_poll_sample_from_raw(rt: &SolverRuntime, raw: &RawBackendPoll) -> Option<PollSample> {
    let meta_map = rt.record_backend_meta(raw);
    // Ignore ambiguous pre-first-tick polls until startup adoption/switch snapshot is cached.
    let sw = rt.cached_switch()?;
    let attr = backend_attribution(rt, &sw, &meta_map, &raw.backend_name)?;
    let mut c_dec = 0u32;
    let mut c_pre = 0u32;
    let mut ctx_sum = 0.0_f64;
    let mut covered = 0usize;
    let mut sessions = Vec::with_capacity(raw.sessions.len());
    for s in &raw.sessions {
        let phase = solver_session_phase(&s.phase);
        match phase {
            SessionPhase::Decode => c_dec = c_dec.saturating_add(1),
            SessionPhase::Prefill => c_pre = c_pre.saturating_add(1),
            SessionPhase::Other => {}
        }
        if s.router_id.as_deref().is_some_and(|r| !r.is_empty()) {
            covered += 1;
        }
        ctx_sum += s.context_tokens.max(0) as f64;
        sessions.push(SessionPoll {
            router_id: s.router_id.clone(),
            phase,
            // Preserve missing/null/invalid `generated_tokens` as -1 so `validate_single_poll`
            // rejects the poll and resets the solver window instead of treating it as 0.
            generated_tokens: s.generated_tokens.unwrap_or(-1),
            prefill_done: s.prefill_done,
            context_tokens: s.context_tokens,
        });
    }
    let router_id_coverage_frac = if sessions.is_empty() {
        1.0
    } else {
        covered as f64 / sessions.len() as f64
    };
    let ctx_mean = if sessions.is_empty() {
        0.0
    } else {
        ctx_sum / sessions.len() as f64
    };
    let is_sidecar = rt
        .sidecar
        .as_ref()
        .is_some_and(|sc| sc.is_sidecar_owned(&raw.backend_name));
    let is_draining = is_drained(&rt.layout_dir, &raw.backend_name);
    Some(PollSample {
        ts: raw.ts,
        instance_id: raw.backend_name.clone(),
        tenure: attr.tenure,
        signature: attr.signature,
        process_start_s: raw.process_start_s,
        prefill_tokens_total: raw.prefill_tokens_total,
        c_dec,
        c_pre,
        ctx_mean,
        sessions,
        router_id_coverage_frac,
        is_leader: attr.is_leader,
        is_reserved: attr.reserved || attr.unresolved,
        is_draining,
        is_borrowed: attr.leased_or_sidecar,
        is_sidecar,
        boundary_straddling: raw.restarted,
    })
}

fn build_completion_obs_from_report(
    rt: &SolverRuntime,
    rep: &SolverCompletionReport,
) -> Option<CompletionObs> {
    let sw = rt.cached_switch()?;
    let meta_map = rt.meta_snapshot();
    // Ignore client request `rep.model` alias; use the backend's cached sampler model only.
    let attr = backend_attribution(rt, &sw, &meta_map, &rep.backend_name)?;
    let is_sidecar = rt
        .sidecar
        .as_ref()
        .is_some_and(|sc| sc.is_sidecar_owned(&rep.backend_name));
    let is_draining = is_drained(&rt.layout_dir, &rep.backend_name);
    if !attr.is_leader
        || attr.unresolved
        || attr.reserved
        || attr.leased_or_sidecar
        || is_draining
        || is_sidecar
    {
        return None;
    }
    Some(CompletionObs {
        ts: rep.ts,
        instance_id: rep.backend_name.clone(),
        tenure: attr.tenure,
        signature: attr.signature,
        prompt_tokens: rep.prompt_tokens,
        cached_tokens: rep.cached_tokens,
        prompt_tokens_incomplete: false,
        finish_ok: true,
        client_gone: false,
        ttft_ms: rep.ttft_ms,
        fetch_ms: rep.fetch_ms,
        admission_hold_ms: rep.admission_hold_ms,
        ctx_tokens: rep.prompt_tokens as f64,
    })
}

#[cfg(test)]
fn build_workload_snapshot(
    rt: &SolverRuntime,
    cfg: &ClusterConfig,
    rdma_topology: &RdmaTopologyStore,
    r_snap: &RouterSolverSnapshot,
    sw_snap: &SwitchSolverSnapshot,
    sampler_now: Option<f64>,
) -> WorkloadSnapshot {
    let meta_map = rt.meta_snapshot();
    build_workload_snapshot_with_meta(rt, cfg, rdma_topology, r_snap, sw_snap, &meta_map, sampler_now)
}

fn build_workload_snapshot_with_meta(
    rt: &SolverRuntime,
    cfg: &ClusterConfig,
    rdma_topology: &RdmaTopologyStore,
    r_snap: &RouterSolverSnapshot,
    sw_snap: &SwitchSolverSnapshot,
    meta_map: &BackendMetaCache,
    sampler_now: Option<f64>,
) -> WorkloadSnapshot {
    let ctx = SolverBuildCtx {
        rt,
        meta_map,
        cfg,
    };
    let width_floor = cfg.switcher.min_group_size.max(sw_snap.width_floor);
    let mut covered: HashSet<String> = HashSet::new();
    let mut current_groups: Vec<GroupSpec> = Vec::new();
    let mut formed_by_name: BTreeMap<String, GroupSpec> = BTreeMap::new();
    let current_tenure = sw_snap.layout_rev;
    for g in sw_snap.groups.iter().filter(|g| g.formed) {
        let topo = g
            .formed_topology
            .as_ref()
            .map(|ft| (ft.class, ft.edge_matrix.as_slice()));
        let group_router_healthy = g
            .members
            .iter()
            .all(|m| r_snap.backend_healthy.get(m).copied().unwrap_or(true));
        let Some(gs) = build_group_spec(
            &ctx,
            &g.name,
            &g.members,
            &g.leader,
            topo,
            GroupSpecFlags {
                room_mib: g.room_mib.unwrap_or(0),
                transfer_open: g.transfer_open,
                healthy: g.healthy && group_router_healthy,
                leased_or_sidecar: g.leased_or_sidecar,
            },
        ) else {
            continue;
        };
        for m in &g.members {
            covered.insert(m.clone());
        }
        formed_by_name.insert(g.name.clone(), gs.clone());
        current_groups.push(gs);
    }

    let single_matrix = [vec![0u8]];
    let mut available_groups: Vec<GroupSpec> = Vec::new();
    for spec in &rt.specs {
        let b_state = sw_snap.backend_states.get(&spec.name);
        let group_parked = sw_snap
            .groups
            .iter()
            .any(|g| g.formed && g.members.iter().any(|m| m == &spec.name) && g.leased_or_sidecar);
        let leased_or_sidecar = b_state.is_some_and(|s| s.leased_or_sidecar) || group_parked;
        let router_healthy = r_snap
            .backend_healthy
            .get(&spec.name)
            .copied()
            .unwrap_or(true);
        let healthy = b_state.is_none_or(|s| s.healthy) && router_healthy;
        let in_formed_group = covered.contains(&spec.name);
        let transfer_open = if in_formed_group {
            // A TP>1 follower currently reports `transfer_open == false` solely because it is not
            // admitting while linked; once split back to TP1 it opens for peer transfers if healthy.
            healthy
                && !leased_or_sidecar
                && !b_state.is_some_and(|s| s.unresolved)
                && cfg.peer_fetch.enabled
                && fetch_on(&rt.layout_dir)
        } else {
            b_state.is_none_or(|s| s.transfer_open)
        };
        let mem_gb = meta_map
            .get(&spec.name)
            .and_then(|m| m.mem_total_gb)
            .or(spec.mem_total_gb);
        let fallback_room_mib = mem_gb
            .filter(|v| v.is_finite() && *v > 0.0)
            .map(|g| (g * 1024.0) as u64)
            .unwrap_or(0);
        let room_mib = b_state
            .and_then(|s| s.room_mib)
            .unwrap_or(fallback_room_mib);
        let members = [spec.name.clone()];
        if let Some(gs) = build_group_spec(
            &ctx,
            &spec.name,
            &members,
            &spec.name,
            Some((TopologyClass::SingleNode, &single_matrix)),
            GroupSpecFlags {
                room_mib,
                transfer_open,
                healthy,
                leased_or_sidecar,
            },
        ) {
            if !covered.contains(&spec.name) {
                current_groups.push(gs.clone());
            }
            if width_floor <= 1 {
                available_groups.push(gs);
            }
        }
    }

    let current_partition = Partition::from_groups(current_groups);
    let topo_snap = rdma_topology.snapshot();
    for g in &sw_snap.groups {
        if let Some(retained) = formed_by_name.get(&g.name) {
            available_groups.push(retained.clone());
            continue;
        }
        if g.members.len() < width_floor as usize {
            continue;
        }
        let boxes: Vec<String> = g
            .members
            .iter()
            .filter_map(|m| rt.spec_by_name(m).map(|s| s.box_name.clone()))
            .collect();
        let (class, matrix) = if boxes.len() == g.members.len() {
            classify_topology_snapshot(&topo_snap, &boxes)
        } else {
            (TopologyClass::Unknown, vec![vec![0u8; g.members.len()]; g.members.len()])
        };
        let group_router_healthy = g
            .members
            .iter()
            .all(|m| r_snap.backend_healthy.get(m).copied().unwrap_or(true));
        if let Some(gs) = build_group_spec(
            &ctx,
            &g.name,
            &g.members,
            &g.leader,
            Some((class, &matrix)),
            GroupSpecFlags {
                room_mib: g.room_mib.unwrap_or(0),
                transfer_open: g.transfer_open,
                healthy: g.healthy && group_router_healthy,
                leased_or_sidecar: g.leased_or_sidecar,
            },
        ) {
            available_groups.push(gs);
        }
    }

    let candidates: Vec<Partition> = generate_candidates(
        &current_partition,
        &available_groups,
        cfg.switcher.solver.allow_asymmetric,
    )
    .into_iter()
    .filter(|p| p.id != current_partition.id)
    .collect();

    let home_group_for = |backend: &str| {
        current_partition
            .groups
            .iter()
            .find(|gr| gr.members.iter().any(|m| m == backend))
            .map(|gr| gr.name.clone())
    };
    let mut jobs: Vec<SimJob> = Vec::new();
    let mut emitted_per_backend: BTreeMap<&str, u64> = BTreeMap::new();
    for (key, home, tokens, _last) in &r_snap.sticky_sessions {
        *emitted_per_backend.entry(home.as_str()).or_insert(0) += 1;
        jobs.push(SimJob {
            id: jobs.len() as u64 + 1,
            sticky_key: Some(key.clone()),
            home_group: home_group_for(home),
            arrival_s: 0.0,
            prefill_remaining: 0.0,
            decode_remaining: 256.0,
            ctx_tokens: tokens.unwrap_or(0) as f64,
            kv_bytes: tokens.unwrap_or(0).saturating_mul(16 * 1024),
            is_active: true,
        });
    }
    for (backend, &inflight) in &r_snap.backend_inflight {
        let already = emitted_per_backend.get(backend.as_str()).copied().unwrap_or(0);
        for _ in already..inflight {
            jobs.push(SimJob {
                id: jobs.len() as u64 + 1,
                sticky_key: None,
                home_group: home_group_for(backend),
                arrival_s: 0.0,
                prefill_remaining: 0.0,
                decode_remaining: 256.0,
                ctx_tokens: 0.0,
                kv_bytes: 0,
                is_active: true,
            });
        }
    }
    let gen_extra = r_snap.active_generations.saturating_sub(jobs.len());
    for _ in 0..gen_extra {
        jobs.push(SimJob {
            id: jobs.len() as u64 + 1,
            sticky_key: None,
            home_group: None,
            arrival_s: 0.0,
            prefill_remaining: 0.0,
            decode_remaining: 256.0,
            ctx_tokens: 0.0,
            kv_bytes: 0,
            is_active: true,
        });
    }

    let snapshot_skew_s = sampler_now.map_or(0.0, |sn| (r_snap.now_s - sn).abs());
    WorkloadSnapshot {
        now_s: r_snap.now_s,
        snapshot_skew_s,
        current_partition,
        candidates,
        jobs,
        transition: TransitionParams {
            drain_s: 0.0,
            down_drain_s: cfg.switcher.down_drain_s.max(0.0),
            preimport_s: 0.1,
            quiesce_s: 0.1,
            t1_t3_s: 0.3,
            p_timeout: 0.0,
            kv_miss_overhead_s: 0.0,
        },
        partial_timeout_partition: None,
        manual_mode_auto: sw_snap.manual_mode_auto,
        manual_epoch: sw_snap.manual_epoch,
        current_tenure,
        calm_s: cfg.switcher.calm_s.max(0.0),
        down_drain_s: cfg.switcher.down_drain_s.max(0.0),
        hold_s: cfg.switcher.hold_s.max(0.0),
        waiters: WaiterSnapshot {
            total_waiters: sw_snap.member_waiters,
            own_action_hold_waiters: 0,
        },
        has_active_lease_or_sidecar: sw_snap.has_active_lease_or_sidecar,
        routing_policy: RoutingPolicy::ActualLegacyRouter,
    }
}

fn obs_matches_attribution(
    rt: &SolverRuntime,
    sw_snap: &SwitchSolverSnapshot,
    meta_map: &BackendMetaCache,
    obs: &SolverObs,
) -> Result<(), ObsRejectReason> {
    let (instance_id, tenure, sig) = match obs {
        SolverObs::Poll(p) => (&p.instance_id, p.tenure, &p.signature),
        SolverObs::Completion(c) => (&c.instance_id, c.tenure, &c.signature),
        SolverObs::EdgeTransfer { .. } => return Ok(()),
    };
    let Some(live) = backend_attribution(rt, sw_snap, meta_map, instance_id) else {
        return Err(ObsRejectReason::UnknownSignature);
    };
    if !live.is_leader {
        return Err(ObsRejectReason::NotLeader);
    }
    if live.unresolved
        || live.reserved
        || live.leased_or_sidecar
        || is_drained(&rt.layout_dir, instance_id)
        || rt
            .sidecar
            .as_ref()
            .is_some_and(|sc| sc.is_sidecar_owned(instance_id))
        || rt.idle_sleep.as_ref().is_some_and(|sl| sl.is_barred(instance_id))
    {
        return Err(ObsRejectReason::AttributionUnsafe);
    }
    if tenure != live.tenure {
        return Err(ObsRejectReason::TenureChanged);
    }
    if sig.model_id != live.signature.model_id
        || sig.engine_build != live.signature.engine_build
        || sig.width != live.signature.width
        || sig.topology != live.signature.topology
        || sig.member_profiles != live.signature.member_profiles
        || sig.canonical_edge_k != live.signature.canonical_edge_k
    {
        return Err(ObsRejectReason::SignatureChanged);
    }
    Ok(())
}

fn drain_queued_solver_obs(rt: &SolverRuntime) -> Vec<QueuedSolverObs> {
    let mut batch = Vec::new();
    if let Ok(rx) = rt.obs_rx.lock() {
        while let Ok(item) = rx.try_recv() {
            batch.push(item);
        }
    }
    batch
}

#[cfg(test)]
fn drain_solver_obs(
    rt: &SolverRuntime,
    sw_snap: &SwitchSolverSnapshot,
    meta_map: &BackendMetaCache,
) {
    let batch = drain_queued_solver_obs(rt);
    drain_solver_obs_batch(rt, sw_snap, meta_map, batch);
}

fn drain_solver_obs_batch(
    rt: &SolverRuntime,
    sw_snap: &SwitchSolverSnapshot,
    meta_map: &BackendMetaCache,
    batch: Vec<QueuedSolverObs>,
) {
    for item in batch {
        if let SolverObs::Poll(ref p) = item.obs {
            let mut seen_reset = false;
            if let Ok(mut seen) = rt.seen_restart_gen.lock() {
                match seen.get_mut(&p.instance_id) {
                    Some(prev) if *prev != item.restart_gen => {
                        *prev = item.restart_gen;
                        seen_reset = true;
                    }
                    None => {
                        seen.insert(p.instance_id.clone(), item.restart_gen);
                    }
                    Some(_) => {}
                }
            }
            if seen_reset {
                rt.engine
                    .reject_poll(&p.instance_id, ObsRejectReason::AttributionUnsafe);
                continue;
            }
        }
        if let Err(reason) = obs_matches_attribution(rt, sw_snap, meta_map, &item.obs) {
            match item.obs {
                SolverObs::Poll(p) => rt.engine.reject_poll(&p.instance_id, reason),
                _ => rt.engine.note_reject(reason),
            }
            continue;
        }
        rt.engine.ingest(item.obs);
    }
}

fn prepare_and_drain_solver_obs(
    rt: &SolverRuntime,
    cfg: &ClusterConfig,
    rdma_topology: &RdmaTopologyStore,
    r_snap: &RouterSolverSnapshot,
    sw_snap: &SwitchSolverSnapshot,
    sampler_now: Option<f64>,
) -> WorkloadSnapshot {
    prepare_and_drain_solver_obs_with_meta_fn(
        rt,
        cfg,
        rdma_topology,
        r_snap,
        sw_snap,
        sampler_now,
        || rt.meta_snapshot(),
    )
}

fn prepare_and_drain_solver_obs_with_meta_fn<F: FnOnce() -> BackendMetaCache>(
    rt: &SolverRuntime,
    cfg: &ClusterConfig,
    rdma_topology: &RdmaTopologyStore,
    r_snap: &RouterSolverSnapshot,
    sw_snap: &SwitchSolverSnapshot,
    sampler_now: Option<f64>,
    read_meta: F,
) -> WorkloadSnapshot {
    // Capture the queue boundary BEFORE snapshotting backend metadata so both
    // `build_workload_snapshot_with_meta` and `drain_solver_obs_batch` judge the
    // batch against one coherent metadata view without accepting stale observations
    // or rejecting newer ones.
    let batch = drain_queued_solver_obs(rt);
    let meta_map = read_meta();
    let wl = build_workload_snapshot_with_meta(
        rt,
        cfg,
        rdma_topology,
        r_snap,
        sw_snap,
        &meta_map,
        sampler_now,
    );
    rt.engine.prepare_drain(&wl);
    drain_solver_obs_batch(rt, sw_snap, &meta_map, batch);
    wl
}

fn apply_solver_decision(
    switcher: &SwitchController,
    rt: &SolverRuntime,
    decision: TickDecision,
) {
    match decision {
        TickDecision::FallbackLegacy => {
            switcher.set_solver_fallback_legacy(true);
            emit_structured_log(&json!({
                "event": "solver_fallback_legacy",
                "reason": rt.engine.snapshot().fallback_reason,
            }));
        }
        TickDecision::Proposed(action) => {
            if switcher.has_active_solver_action() {
                rt.engine.rollback_rejected_action(action.id);
                return;
            }
            let solver_rev = rt.engine.snapshot().solver_rev;
            let action_id = action.id;
            let targets = action.target_groups.clone();
            match switcher.accept_solver_action(action, solver_rev) {
                Ok(()) => emit_structured_log(&json!({
                    "event": "solver_action_accepted",
                    "action_id": action_id,
                    "solver_rev": solver_rev,
                    "targets": targets,
                })),
                Err(reason) => {
                    rt.engine.rollback_rejected_action(action_id);
                    emit_structured_log(&json!({
                        "event": "solver_action_rejected",
                        "action_id": action_id,
                        "solver_rev": solver_rev,
                        "targets": targets,
                        "reason": reason.as_str(),
                    }));
                }
            }
        }
        TickDecision::KeepCurrent | TickDecision::NoOp => {}
    }
}

fn run_solver_tick(
    router: &Router,
    switcher: &SwitchController,
    rdma_topology: &RdmaTopologyStore,
    sampler: Option<&dyn SamplerApi>,
    rt: &SolverRuntime,
    cfg: &ClusterConfig,
) {
    if cfg.switcher.solver.policy == SolverPolicy::Legacy {
        return;
    }
    for outcome in switcher.take_solver_release_outcomes() {
        match outcome {
            SolverReleaseOutcome::DrainTimeout { group, now_s } => {
                rt.engine
                    .record_drain_timeout(&group, now_s, cfg.switcher.calm_s);
            }
            SolverReleaseOutcome::ReleaseOk { group } => {
                rt.engine.record_release_success(&group);
            }
        }
    }
    let r_snap = router.solver_router_snapshot();
    let sw_snap = Arc::new(switcher.solver_switch_snapshot());
    if let Ok(mut guard) = rt.switch_cache.write() {
        *guard = Some(Arc::clone(&sw_snap));
    }
    let sampler_now = sampler.and_then(|s| s.snapshot().get("now").and_then(Value::as_f64));
    let wl = prepare_and_drain_solver_obs(rt, cfg, rdma_topology, &r_snap, &sw_snap, sampler_now);
    let outcome = rt.engine.tick(&wl);
    if cfg.switcher.solver.policy != SolverPolicy::Solver {
        return;
    }
    apply_solver_decision(switcher, rt, outcome.decision);
}

/// Production `ClusterApi` integrating `Layout` / `WindowProber`, `InternalClient`,
/// `PeerFetchCoordinator` (RDMA + Relay), `Mover`, `AdmissionQueue`, `SwitchController`, and `ProgressWatchdog`.
pub struct WiredCluster {
    router: Arc<Router>,
    layout_dir: PathBuf,
    group_names: Vec<String>,
    cfg: ClusterConfig,
    rdma_topology: Arc<RdmaTopologyStore>,
    window_prober: WindowProber,
    peer_fetch: Arc<PeerFetchCoordinator>,
    mover: Arc<Mover>,
    admission: Arc<AdmissionQueue>,
    switcher: Arc<SwitchController>,
    watchdog: Arc<ProgressWatchdog>,
    idle_sleep: Option<Arc<IdleSleepController>>,
    sampler: Option<Arc<dyn SamplerApi>>,
    solver_rt: Arc<SolverRuntime>,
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
        let solver = Arc::new(SolverEngine::new(cfg.cluster.switcher.solver.clone())?);
        Self::new_with_deps(cfg, router, sampler, api_key, sidecar, solver, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_deps(
        cfg: &AppConfig,
        router: Arc<Router>,
        sampler: Option<Arc<dyn SamplerApi>>,
        api_key: Option<String>,
        sidecar: Option<Arc<SidecarPool>>,
        solver: Arc<SolverEngine>,
        stats_store: Option<Arc<StatsStore>>,
        display: Option<Arc<DisplayService>>,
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
            idle_sleep: OnceLock::new(),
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

        let idle_sleep = if cluster_cfg.idle_sleep.enabled {
            let sleep_host: Arc<dyn SleepHost> = Arc::new(ClusterSleepHost {
                router: Arc::clone(&router), switcher: cluster_cfg.switcher.enabled.then(|| Arc::clone(&switcher)),
                sidecar: sidecar.clone(), display,
                allow_without_latch_guard: cluster_cfg.idle_sleep.allow_without_latch_guard,
                layout_dir: layout_dir.clone(),
            });
            let ctl = IdleSleepController::new(
                cluster_cfg.idle_sleep.clone(), layout_dir.clone(), &specs,
                sleep_host, Arc::new(SystemSleepTransport),
            )?;
            let _ = switch_host.idle_sleep.set(Arc::downgrade(&ctl));
            Some(ctl)
        } else { None };

        let mover_host = Arc::new(ClusterMoverHost {
            router: Arc::clone(&router),
            layout_dir: layout_dir.clone(),
            cfg: cluster_cfg.clone(),
            switcher: Arc::clone(&switcher),
            api_key: backend_api_key.or_else(|| api_key.clone()),
            sidecar: sidecar.clone(),
            idle_sleep: idle_sleep.clone(),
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
            specs.clone(),
            layout_dir.clone(),
            members,
            cluster_cfg.watchdog.clone(),
            sampler.clone(),
            cluster_cfg.switcher.enabled.then(|| Arc::clone(&switcher)),
            Arc::clone(&watchdog_host) as Arc<dyn WatchdogHost>,
            api_key,
        ));

        let solver_rt = Arc::new(SolverRuntime::new(
            solver,
            stats_store,
            specs,
            sidecar,
            idle_sleep.clone(),
            layout_dir.clone(),
        ));

        Ok(Arc::new(Self {
            router,
            layout_dir,
            group_names,
            cfg: cluster_cfg.clone(),
            rdma_topology,
            window_prober,
            peer_fetch,
            mover,
            admission,
            switcher,
            watchdog,
            idle_sleep,
            sampler,
            solver_rt,
        }))
    }

    pub fn solver_engine(&self) -> Arc<SolverEngine> {
        Arc::clone(&self.solver_rt.engine)
    }

    pub fn sampler_poll_hook(&self) -> SolverPollHook {
        let rt = Arc::clone(&self.solver_rt);
        Arc::new(move |raw: RawBackendPoll| {
            if let Some(poll) = build_poll_sample_from_raw(&rt, &raw) {
                rt.try_send_obs(SolverObs::Poll(poll));
            }
        })
    }

    pub fn sampler_poll_failure_hook(&self) -> SolverPollFailureHook {
        let rt = Arc::clone(&self.solver_rt);
        Arc::new(move |backend_name: &str| {
            rt.invalidate_backend_build(backend_name);
        })
    }

    pub fn completion_hook(&self) -> SolverCompletionHook {
        let rt = Arc::clone(&self.solver_rt);
        Arc::new(move |rep: SolverCompletionReport| {
            if let Some(comp) = build_completion_obs_from_report(&rt, &rep) {
                rt.try_send_obs(SolverObs::Completion(comp));
            }
        })
    }

    pub fn solver_tick_once(&self) {
        run_solver_tick(
            &self.router,
            &self.switcher,
            &self.rdma_topology,
            self.sampler.as_deref(),
            &self.solver_rt,
            &self.cfg,
        );
    }

    pub fn flush_solver_blocking(&self) {
        if self.cfg.switcher.solver.policy != SolverPolicy::Legacy {
            let r_snap = self.router.solver_router_snapshot();
            let sw_snap = Arc::new(self.switcher.solver_switch_snapshot());
            if let Ok(mut guard) = self.solver_rt.switch_cache.write() {
                *guard = Some(Arc::clone(&sw_snap));
            }
            let sampler_now = self
                .sampler
                .as_deref()
                .and_then(|s| s.snapshot().get("now").and_then(Value::as_f64));
            let _wl = prepare_and_drain_solver_obs(
                &self.solver_rt,
                &self.cfg,
                &self.rdma_topology,
                &r_snap,
                &sw_snap,
                sampler_now,
            );
        }
        let Some(ref store) = self.solver_rt.stats_store else {
            return;
        };
        if let Some(tgen) = self.solver_rt.engine.pending_tombstone_gen() {
            if let Ok(acked_gen) = store.upsert_meta_blocking(MetaKey::SolverPosteriorV1, None, tgen)
            {
                if acked_gen >= tgen {
                    self.solver_rt.engine.ack_tombstone(acked_gen);
                }
            }
            return;
        }
        if let Some((dgen, json)) = self
            .solver_rt
            .engine
            .export_posterior_json(MAX_META_VALUE_BYTES)
        {
            if let Ok(acked_gen) =
                store.upsert_meta_blocking(MetaKey::SolverPosteriorV1, Some(json), dgen)
            {
                if acked_gen >= dgen {
                    self.solver_rt.engine.ack_dirty(acked_gen);
                }
            }
        }
    }

    /// Shared live RDMA topology store (updated from agent `/ingest` reports).
    pub fn rdma_topology(&self) -> Arc<RdmaTopologyStore> {
        Arc::clone(&self.rdma_topology)
    }

    /// Run one bounded startup poll + layout adoption before accepting HTTP traffic.
    pub async fn prime_switcher(&self) {
        if let Some(ref sleep) = self.idle_sleep {
            sleep.reconcile_on_startup().await;
        }
        if self.cfg.switcher.enabled {
            self.switcher.prime_adopt(Duration::from_secs(2)).await;
        }
        if self.cfg.switcher.solver.policy != SolverPolicy::Legacy {
            let sw_snap = Arc::new(self.switcher.solver_switch_snapshot());
            if let Ok(mut guard) = self.solver_rt.switch_cache.write() {
                *guard = Some(sw_snap);
            }
        }
    }

    /// Reconcile persisted UI leases (`layout_dir/.ui-leases.json`) on startup, spawning
    /// bounded background retry tasks for any unexpired leases lost across a reboot.
    pub fn reconcile_ui_leases_on_startup(
        self: &Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let cluster = Arc::clone(self);
        let on_reacquired: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            cluster.scan_drains();
        });
        let (_summary, handles) = crate::cluster::lease::reconcile_ui_leases_with_timing(
            &self.layout_dir,
            shutdown,
            crate::cluster::lease::RECONCILE_RETRY_INTERVAL,
            crate::cluster::lease::RECONCILE_RETRY_WINDOW,
            Some(on_reacquired),
        );
        handles
    }

    /// Spawn enabled background cluster tasks (`SwitchController`, `Mover`, `ProgressWatchdog`).
    pub fn start_loops(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        if self.cfg.switcher.enabled {
            let sw = Arc::clone(&self.switcher);
            let rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                sw.run_until(rx).await;
            }));
        }
        if self.cfg.mover.enabled {
            let mv = Arc::clone(&self.mover);
            let rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                mv.run(rx).await;
            }));
        }
        if self.cfg.watchdog.enabled {
            let wd = Arc::clone(&self.watchdog);
            let rx = shutdown.clone();
            handles.push(tokio::spawn(async move {
                wd.run_until(rx).await;
            }));
        }
        if let Some(ref sleep) = self.idle_sleep {
            let (ctl, rx) = (Arc::clone(sleep), shutdown.clone());
            handles.push(tokio::spawn(async move { ctl.run_until(rx).await }));
        }
        if self.cfg.switcher.solver.policy != SolverPolicy::Legacy {
            let router = Arc::clone(&self.router);
            let switcher = Arc::clone(&self.switcher);
            let rdma_topology = Arc::clone(&self.rdma_topology);
            let sampler = self.sampler.clone();
            let rt = Arc::clone(&self.solver_rt);
            let cfg = self.cfg.clone();
            let mut rx = shutdown;
            handles.push(tokio::spawn(async move {
                let mut persist = SolverPersistenceState::new(unix_now_s());
                loop {
                    run_solver_tick(
                        &router,
                        &switcher,
                        &rdma_topology,
                        sampler.as_deref(),
                        &rt,
                        &cfg,
                    );
                    if let Some(ref store) = rt.stats_store {
                        persist.poll(&rt.engine, store, unix_now_s());
                    }
                    tokio::select! {
                        biased;
                        _ = rx.wait_for(|stop| *stop) => break,
                        _ = tokio::time::sleep(SOLVER_TICK_INTERVAL) => {}
                    }
                }
            }));
        }
        handles
    }

    /// Secret-free `/stats.json["cluster"]` snapshot.
    pub fn stats(&self) -> Value {
        let mut sw_stats = self.switcher.stats();
        if let Some(obj) = sw_stats.as_object_mut() {
            obj.insert("enabled".to_string(), json!(self.cfg.switcher.enabled));
            if !self.cfg.switcher.enabled {
                obj.insert("available_modes".to_string(), json!([]));
            }
        }

        let (mode, n) = if self.cfg.switcher.enabled {
            self.switcher.layout_mode_n()
        } else {
            ("tp1".to_string(), 0)
        };
        let state = sw_stats
            .get("state")
            .cloned()
            .unwrap_or_else(|| json!("idle"));
        let leader = sw_stats.get("leader").cloned().unwrap_or(Value::Null);
        let up_blocker = if self.cfg.switcher.enabled {
            sw_stats.get("up_blocker").cloned().unwrap_or(Value::Null)
        } else {
            json!("off")
        };

        let mut pf_stats = self.peer_fetch.stats();
        if let Some(obj) = pf_stats.as_object_mut() {
            obj.insert("enabled".to_string(), json!(self.fetch_enabled()));
            obj.insert(
                "transport".to_string(),
                json!(transport_mode_str(self.cfg.peer_fetch.transport)),
            );
        }

        let watchdog_stats = json!({
            "enabled": self.cfg.watchdog.enabled,
            "poll_s": self.cfg.watchdog.poll_s,
            "stall_s": self.cfg.watchdog.stall_s,
            "prefill_stall_s": self.cfg.watchdog.prefill_stall_s,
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
            json!(transport_mode_str(self.cfg.peer_fetch.transport)),
        );
        let topo = self.rdma_topology.snapshot();
        out.insert("rdma_links".into(), json!(topo.links.len()));
        out.insert("rdma_pairs".into(), json!(topo.link_pairs()));
        out.insert("rdma_link_specs".into(), json!(topo.link_specs_json()));
        out.insert("rdma_topology_source".into(), json!(topo.source));
        out.insert("fetch_enabled".into(), json!(self.fetch_enabled()));
        out.insert(
            "lease_enabled".into(),
            json!(crate::cluster::lease::resolve_borrow_script(&self.layout_dir).is_some()),
        );
        if let Some(boxes) = sw_stats.get("boxes") {
            out.insert("boxes".into(), boxes.clone());
        }
        out.insert("switcher".into(), sw_stats);
        out.insert("admission".into(), self.admission.stats());
        out.insert("peer_fetch".into(), pf_stats);
        out.insert("mover".into(), self.mover.stats());
        out.insert("watchdog".into(), watchdog_stats);
        out.insert("idle_sleep".into(), self.idle_sleep.as_ref().map_or_else(|| json!({"enabled": false}), |s| s.stats()));
        out.insert("layout".into(), layout);
        out.insert(
            "solver".into(),
            serde_json::to_value(self.solver_rt.engine.public_summary()).unwrap_or(Value::Null),
        );
        Value::Object(out)
    }
}

#[async_trait]
impl ClusterApi for WiredCluster {
    fn scan_drains(&self) {
        if self.cfg.mover.enabled {
            self.mover.scan_drains();
        }
    }

    async fn evacuate_backend(&self, backend_name: &str, budget: Duration) -> usize {
        if self.cfg.mover.enabled {
            self.mover.evacuate_backend(backend_name, budget).await
        } else {
            0
        }
    }

    fn layout_mode_n(&self) -> (String, u64) {
        if self.cfg.switcher.enabled {
            self.switcher.layout_mode_n()
        } else {
            ("tp1".to_string(), 0)
        }
    }

    fn is_drained(&self, backend_name: &str) -> bool {
        is_drained(&self.layout_dir, backend_name)
            || self.idle_sleep.as_ref().is_some_and(|s| s.is_barred(backend_name))
            || (self.cfg.switcher.enabled
                && (!self.switcher.admits(backend_name) || self.switcher.is_follower(backend_name)))
    }

    fn leader_name(&self) -> Option<String> {
        if self.cfg.switcher.enabled {
            Some(self.switcher.leader_name().to_string())
        } else {
            None
        }
    }

    fn candidate_leader(&self, home: Option<&str>) -> Option<String> {
        self.cfg
            .switcher
            .enabled
            .then(|| self.switcher.candidate_leader(home))
    }

    fn admits(&self, backend_name: &str) -> bool {
        !self.cfg.switcher.enabled || self.switcher.admits(backend_name)
    }

    fn is_home_reserved(&self, backend_name: &str) -> bool {
        self.cfg.switcher.enabled && self.switcher.is_reserved(backend_name)
    }

    fn serving_width(&self, backend_name: &str) -> u32 {
        if self.cfg.switcher.enabled {
            self.switcher.serving_width(backend_name)
        } else {
            1
        }
    }

    fn transfer_open(&self, backend_name: &str) -> bool {
        !self.cfg.switcher.enabled || self.switcher.transfer_open(backend_name)
    }

    fn barred_backends(
        &self,
        home: Option<&str>,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
    ) -> Vec<String> {
        if !self.cfg.switcher.enabled {
            return Vec::new();
        }
        self.switcher
            .barred_leaders(home, prompt_tokens, uncached_tokens, tp1_only.is_some())
    }

    fn switcher_active(&self) -> bool {
        self.cfg.switcher.enabled
    }

    fn layout_stats(&self) -> Value {
        layout_stats_map(&self.layout_dir, &self.group_names)
    }

    fn cluster_stats(&self) -> Value {
        self.stats()
    }

    fn cluster_solver_detail(&self) -> Option<Value> {
        Some(serde_json::to_value(&*self.solver_rt.engine.snapshot()).unwrap_or(Value::Null))
    }

    async fn wait_admission(
        &self,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        max_wait: Duration,
    ) -> Result<u64, String> {
        self.wait_admission_for(
            None,
            prompt_tokens,
            uncached_tokens,
            tp1_only,
            cancel_rx,
            max_wait,
        )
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
        if !self.cfg.switcher.enabled {
            return Ok(0);
        }
        let wait_fut =
            self.switcher
                .wait_admission_for_uncached(home, uncached_tokens, tp1_only, cancel_rx);
        match tokio::time::timeout(max_wait, wait_fut).await {
            Ok(res) => res,
            Err(_) => Err("hold_timeout".to_string()),
        }
    }

    fn should_hold_recovery(&self) -> bool {
        self.cfg.switcher.enabled && self.switcher.recovery_possible()
    }

    async fn wait_recovery(
        &self,
        cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        if !self.cfg.switcher.enabled {
            return Err("no_recovery".to_string());
        }
        self.switcher.wait_recovery(cancel_rx).await
    }

    fn begin_key_request(&self, key: &str, exportable: bool) {
        if self.cfg.mover.enabled {
            self.mover.begin_key_request(key, exportable);
        }
    }

    fn finish_key_request(&self, key: &str) {
        if self.cfg.mover.enabled {
            self.mover.finish_key_request(key);
        }
    }

    fn fetch_enabled(&self) -> bool {
        peer_fetch_open(&self.cfg, &self.switcher, &self.layout_dir)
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
        let closed = |name: &str| self.cfg.switcher.enabled && !self.switcher.transfer_open(name);
        let judge = || {
            if self.cfg.switcher.enabled && self.switcher.is_follower(&src.name) {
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
        let grouped = self.cfg.switcher.enabled && self.switcher.grouped();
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
                total_ms: self.cfg.peer_fetch.timeout_s * 1000.0,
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
        if self.cfg.switcher.enabled {
            self.switcher.leader_stalled(reason);
        }
    }

    fn note_route_move(&self, key: &str) {
        if self.cfg.mover.enabled {
            self.mover.note_route_move(key);
        }
    }

    fn set_cluster_mode(&self, mode: &str) -> Result<Value, (u16, String)> {
        if !self.cfg.switcher.enabled {
            return Err((404, "cluster switcher not enabled".to_string()));
        }
        let res = self.switcher.set_manual_mode(mode).map_err(|err| (400, err))?;
        if matches!(mode.trim().to_ascii_lowercase().as_str(), "tp2" | "tp4") {
            if let Some(ref sleep) = self.idle_sleep { sleep.wake_nonblocking(None); }
        }
        Ok(res)
    }

    fn sleeping_backends(&self) -> Vec<String> {
        self.idle_sleep.as_ref().map_or_else(Vec::new, |s| s.barred_backends())
    }

    fn wake_for_request(&self, target: Option<&str>) {
        if let Some(ref sleep) = self.idle_sleep { sleep.wake_for_request(target); }
    }

    async fn wake_sleeping_for_request(&self, target: &str) -> bool {
        match self.idle_sleep {
            Some(ref sleep) => sleep.wake_target_for_request(target).await,
            None => false,
        }
    }

    async fn control_sleep(&self, action: &str, target: Option<&str>, wait: bool) -> Result<Value, (u16, String)> {
        match self.idle_sleep {
            Some(ref sleep) => sleep.control(action, target, wait).await,
            None => Err((404, "cluster idle_sleep not enabled".into())),
        }
    }

    fn lease_enabled(&self) -> bool {
        crate::cluster::lease::resolve_borrow_script(&self.layout_dir).is_some()
    }

    fn control_lease(
        &self,
        action: &str,
        node: &str,
        owner: Option<&str>,
        duration_s: Option<u64>,
    ) -> Result<Value, (u16, String)> {
        let spec = self
            .router
            .backend_by_name(node)
            .or_else(|| self.router.backend_by_box(node))
            .ok_or_else(|| (400, format!("unknown node {node}")))?;
        let Some(script) = crate::cluster::lease::resolve_borrow_script(&self.layout_dir) else {
            return Err((404, "borrow script (ds41-tp2x2.sh) not found".to_string()));
        };
        let res = match action {
            "acquire" => crate::cluster::lease::acquire_lease(
                &self.layout_dir,
                &script,
                &spec.box_name,
                &spec.name,
                owner,
                duration_s,
            )?,
            "release" => crate::cluster::lease::release_lease(
                &self.layout_dir,
                &script,
                &spec.box_name,
                &spec.name,
            )?,
            other => return Err((400, format!("unsupported lease action {other}"))),
        };
        self.scan_drains();
        Ok(res)
    }

    fn serving_nodes(&self, backend_name: &str) -> Vec<String> {
        let members = if self.cfg.switcher.enabled {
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
    let backend_api_key = resolve_backend_api_key(&cfg)?;
    let client_keys = resolve_client_keys_store(&cfg)?.map(Arc::new);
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
        let solver_engine = restore_or_fresh_solver(
            cfg.cluster.switcher.solver.clone(),
            stats_store.as_deref(),
            cfg.stats.db_path.is_some(),
            unix_now_s(),
        )?;
        let wired = WiredCluster::new_with_deps(
            &cfg,
            Arc::clone(&router),
            Some(Arc::clone(&sampler_api)),
            api_key,
            sidecar_pool.clone(),
            solver_engine,
            stats_store.clone(),
            display.clone(),
        )?;
        if let Some(ref sleep) = wired.idle_sleep {
            let s = Arc::clone(sleep);
            sampler.set_skip_probe_hook(Arc::new(move |name: &str| s.is_sleeping_or_waking(name)));
        }
        if cfg.cluster.switcher.solver.policy != SolverPolicy::Legacy {
            let topo = wired.rdma_topology().snapshot();
            if topo.source == TopologyOrigin::Config && topo.links.is_empty() {
                emit_structured_log(&json!({
                    "event": "solver_rdma_topology_unknown",
                    "policy": cfg.cluster.switcher.solver.policy.as_str(),
                    "topology_class": "Unknown",
                    "message": "solver policy active with empty config rdma_links; multi-node groups remain TopologyClass::Unknown until live RDMA discovery reports links",
                }));
            }
            sampler.set_solver_poll_hook(wired.sampler_poll_hook());
            sampler.set_solver_poll_failure_hook(wired.sampler_poll_failure_hook());
        }
        Some(wired)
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
        bg_handles.extend(wired.reconcile_ui_leases_on_startup(shutdown_rx.clone()));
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
    if let Some(ref ck) = client_keys {
        state = state.with_client_keys(Arc::clone(ck));
    }
    if let Some(ref bk) = backend_api_key {
        state = state.with_backend_api_key(bk.clone());
    }
    if let Some(ref wired) = wired_cluster {
        if cfg.cluster.switcher.solver.policy != SolverPolicy::Legacy {
            state = state.with_solver_completion(wired.completion_hook());
        }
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
    if let Some(ref wired) = wired_cluster {
        if cfg.cluster.switcher.solver.policy != SolverPolicy::Legacy {
            let w = Arc::clone(wired);
            let _ = tokio::task::spawn_blocking(move || w.flush_solver_blocking()).await;
        }
    }
    if let Some(st) = stats_store {
        let st_ref = Arc::clone(&st);
        let failure = match tokio::task::spawn_blocking(move || st.shutdown_checked()).await {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(json!(err)),
            Err(err) => Some(json!(format!("join error: {err}"))),
        };
        if let Some(error) = failure {
            let (gap_reqs, gap_pwr, write_errs) = st_ref.gap_snapshot();
            emit_structured_log(&json!({
                "event": "stats_db_shutdown_error",
                "error": error,
                "unpersisted_gap_requests": gap_reqs,
                "unpersisted_gap_power_deltas": gap_pwr,
                "write_errors": write_errs,
            }));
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
            client_keys_file: None,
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
                    prompt_calm_s: 5.0,
                    backoff_s: 10.0,
                    hold_max_s: 2.0,
                    down_drain_s: 5.0,
                    recover_hold_s: 10.0,
                    recover_hold_max: 8,
                    tp4_floor_mib: 16384,
                    hold_s: 30.0,
                    tp2_floor_mib: 16384,
                    min_group_size: 1,
                    mixed_min_group_size: 1,
                    groups: None,
                    solver: crate::solver::SolverConfig::default(),
                },
                watchdog: WatchdogConfig {
                    enabled: true,
                    poll_s: 1.0,
                    stall_s: 10.0,
                    prefill_stall_s: 20.0,
                },
                idle_sleep: crate::types::IdleSleepConfig::default(),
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
            idle_sleep: OnceLock::new(),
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

    #[tokio::test]
    async fn wired_cluster_transfer_open_gates_admitting_closed_endpoint() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("fetch.on"), "").unwrap();
        let key_path = dir.path().join("internal.key");
        std::fs::write(&key_path, "test-internal-key\n").unwrap();

        let status_s1 = Arc::new(std::sync::atomic::AtomicU16::new(200));
        let spawn_stub = |status: Arc<std::sync::atomic::AtomicU16>| {
            let rt = tokio::runtime::Handle::current();
            let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            std_listener.set_nonblocking(true).unwrap();
            let addr = std_listener.local_addr().unwrap();
            let listener = TcpListener::from_std(std_listener).unwrap();
            rt.spawn(async move {
                let body = serde_json::json!({
                    "mode": "tp1",
                    "n": 1,
                    "high_water": 1,
                    "state": "idle",
                    "role": "none",
                    "peers": 0,
                    "progress": null,
                    "quarantined": false,
                    "admitting": true,
                    "in_flight": 0,
                    "stalled_ms": 0,
                    "failure": "",
                    "failure_rank": null,
                    "clock_ms": null,
                    "room_mib": 20000,
                    "build_id": "test",
                    "cache_rdma": true
                })
                .to_string();
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let mut buf = [0u8; 2048];
                    let _ = sock.read(&mut buf).await;
                    let code = status.load(std::sync::atomic::Ordering::SeqCst);
                    let resp = if code == 200 {
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else {
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
            addr.port()
        };

        let p1 = spawn_stub(Arc::clone(&status_s1));
        let p2 = spawn_stub(Arc::new(std::sync::atomic::AtomicU16::new(200)));

        let mut cfg = test_cfg(dir.path());
        cfg.cluster.internal_key_file = Some(key_path.to_string_lossy().to_string());
        cfg.cluster.switcher.leader = None;
        cfg.cluster.switcher.groups = Some(
            [(
                "P12".to_string(),
                crate::types::SwitchGroupConfig {
                    members: vec!["S1".to_string(), "S2".to_string()],
                    coordinator: "127.0.0.1:11442".to_string(),
                },
            )]
            .into_iter()
            .collect(),
        );
        cfg.backends[0].url = format!("http://127.0.0.1:{p1}");
        cfg.backends[1].url = format!("http://127.0.0.1:{p2}");

        let specs = vec![
            make_spec("S1", p1, "studio1"),
            make_spec("S2", p2, "studio2"),
        ];
        let router = Router::builder(specs).build();
        let wired = WiredCluster::new(&cfg, Arc::clone(&router), None, None).unwrap();

        // Tick 1: both S1 and S2 report healthy TP1 and startup adoption resolves -> admitting and transfer_open.
        wired.switcher.tick().await;
        assert!(wired.admits("S1"));
        assert!(ClusterApi::transfer_open(wired.as_ref(), "S1"));
        assert!(ClusterApi::transfer_open(wired.as_ref(), "S2"));

        // Seed chat key sticky-homed on S1.
        let skip = HashSet::new();
        let no_barred = || Vec::new();
        let msgs = vec![serde_json::json!({"role": "user", "content": "hi"})];
        let (chosen, _, _) = router.pick_route_for_request(
            Some("k"),
            &skip,
            false,
            Some("S1"),
            wired.as_ref(),
            &no_barred,
            true,
        );
        assert_eq!(chosen.unwrap().name, "S1");
        let (sid, g) = router.claim_branch_for_backend("k", &msgs, None, "S1");
        let _ = router.commit_session_branch("k", &sid, &msgs, None, "S1");
        router.confirm_route_claim(Some("k"), "S1");
        drop(g);
        router.release_inflight("S1");

        // Poll 2: S1 returns one 503 -> admits stays true, transfer_open flips false.
        status_s1.store(503, std::sync::atomic::Ordering::SeqCst);
        wired.switcher.poll_all().await;
        assert!(wired.admits("S1"), "single 503 must keep S1 admitting");
        assert!(
            !ClusterApi::transfer_open(wired.as_ref(), "S1"),
            "single 503 must close ClusterApi::transfer_open on S1"
        );

        let _h1 = router.inflight_guard("S1");
        let _h2 = router.inflight_guard("S1");
        let (chosen, _, claim) = router.pick_route_for_request(
            Some("k"),
            &skip,
            false,
            None,
            wired.as_ref(),
            &no_barred,
            true,
        );
        assert_eq!(
            chosen.unwrap().name,
            "S1",
            "admitting but transfer-closed S1 must stay sticky instead of spilling to S2"
        );
        router.release_inflight("S1");
        router.revert_route_claim(Some("k"), claim);
        drop(_h1);
        drop(_h2);

        // Disabled switcher keeps default true.
        let mut cfg_off = cfg.clone();
        cfg_off.cluster.switcher.enabled = false;
        let wired_off = WiredCluster::new(&cfg_off, Arc::clone(&router), None, None).unwrap();
        assert!(ClusterApi::transfer_open(wired_off.as_ref(), "S1"));
    }

    fn test_solver_specs(names: &[&str], with_hw: bool) -> Vec<BackendSpec> {
        names
            .iter()
            .enumerate()
            .map(|(i, n)| BackendSpec {
                name: (*n).to_string(),
                url: format!("http://127.0.0.1:{}", 11301 + i),
                scheme: "http".to_string(),
                host: "127.0.0.1".to_string(),
                port: 11301 + i as u16,
                box_name: format!("studio{}", i + 1),
                mem_total_gb: with_hw.then_some(256.0),
                chip: with_hw.then(|| "M5 Ultra".to_string()),
                cpu_cores: with_hw.then_some(28),
                gpu_cores: with_hw.then_some(80),
            })
            .collect()
    }

    fn test_solver_runtime(
        names: &[&str],
        with_hw: bool,
    ) -> (TempDir, Arc<SolverRuntime>, ClusterConfig) {
        let dir = TempDir::new().unwrap();
        let cfg = SolverConfig {
            policy: SolverPolicy::Shadow,
            ..Default::default()
        };
        let engine = Arc::new(SolverEngine::new(cfg).unwrap());
        let specs = test_solver_specs(names, with_hw);
        let rt = Arc::new(SolverRuntime::new(
            engine,
            None,
            specs,
            None,
            None,
            dir.path().to_path_buf(),
        ));
        let mut cluster_cfg = crate::config::default_config().cluster;
        cluster_cfg.layout_dir = dir.path().to_string_lossy().to_string();
        cluster_cfg.switcher.solver.policy = SolverPolicy::Shadow;
        (dir, rt, cluster_cfg)
    }

    fn clean_sw_snap(names: &[&str]) -> SwitchSolverSnapshot {
        let backend_states = names
            .iter()
            .map(|n| {
                (
                    (*n).to_string(),
                    crate::cluster::switcher::BackendSolverSnapshot {
                        tenure: 1,
                        unresolved: false,
                        reserved: false,
                        leased_or_sidecar: false,
                        healthy: true,
                        transfer_open: true,
                        room_mib: None,
                    },
                )
            })
            .collect();
        SwitchSolverSnapshot {
            width_floor: 1,
            manual_mode_auto: true,
            manual_epoch: 1,
            layout_rev: 0,
            has_active_lease_or_sidecar: false,
            member_waiters: 0,
            backend_states,
            groups: vec![],
            tenure_history: vec![],
        }
    }

    fn full_mesh_4() -> RdmaTopologyStore {
        use crate::types::RdmaLinkConfig;
        let pair = |a: &str, b: &str| RdmaLinkConfig {
            a: a.to_string(),
            a_dev: format!("en_{b}"),
            a_ip: "10.0.0.1".to_string(),
            b: b.to_string(),
            b_dev: format!("en_{a}"),
            b_ip: "10.0.0.2".to_string(),
            preferred: false,
        };
        RdmaTopologyStore::new(vec![
            pair("studio1", "studio2"),
            pair("studio3", "studio4"),
            pair("studio1", "studio3"),
            pair("studio1", "studio4"),
            pair("studio2", "studio3"),
            pair("studio2", "studio4"),
        ])
    }

    #[test]
    fn active_jobs_use_relative_arrival_and_include_unstickied_work() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let sw = clean_sw_snap(&["S1", "S2"]);
        let topo = RdmaTopologyStore::new(vec![]);
        let r_snap = RouterSolverSnapshot {
            now_s: 1_750_000_000.0,
            active_generations: 4,
            backend_inflight: [("S1".to_string(), 2), ("S2".to_string(), 0)]
                .into_iter()
                .collect(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![("k1".to_string(), "S1".to_string(), Some(2048), 1_750_000_000.0)],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1_750_000_000.0));
        assert_eq!(wl.jobs.len(), 4, "sticky + unstickied inflight + active_generations");
        assert!(wl.jobs.iter().all(|j| j.arrival_s == 0.0 && j.is_active));
        assert_eq!(wl.jobs[0].sticky_key.as_deref(), Some("k1"));
        assert_eq!(wl.jobs[1].sticky_key, None);
        assert_eq!(wl.jobs[1].home_group.as_deref(), Some("S1"));
    }

    #[test]
    fn workload_candidates_include_2xtp2_partition() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw.layout_rev = 99;
        let mk_g = |name: &str, members: &[&str], leader: &str| {
            crate::cluster::switcher::GroupSolverSnapshot {
                name: name.to_string(),
                members: members.iter().map(|m| (*m).to_string()).collect(),
                leader: leader.to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(65_536),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            }
        };
        sw.groups = vec![
            mk_g("P12", &["S1", "S2"], "S1"),
            mk_g("P34", &["S3", "S4"], "S3"),
        ];
        let topo = full_mesh_4();
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let has_2xtp2 = wl.candidates.iter().any(|p| {
            let names: std::collections::BTreeSet<&str> =
                p.groups.iter().map(|g| g.name.as_str()).collect();
            names == std::collections::BTreeSet::from(["P12", "P34"])
        });
        assert!(has_2xtp2, "candidates must include 2xTP2 (P12+P34)");
    }

    #[test]
    fn unresolved_tp1_and_follower_completion_rejected() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let mut sw = clean_sw_snap(&["S1", "S2"]);
        sw.backend_states.get_mut("S1").unwrap().unresolved = true;
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw.clone()));

        let topo = RdmaTopologyStore::new(vec![]);
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let _ = rt.engine.tick(&wl);

        let raw_poll = |ts: f64, gen: i64| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![crate::sampler::RawSessionPoll {
                router_id: Some("r1".to_string()),
                phase: "decode".to_string(),
                generated_tokens: Some(gen),
                prefill_done: Some(0),
                context_tokens: 1024,
            }],
        };
        let p0 = build_poll_sample_from_raw(&rt, &raw_poll(1000.0, 10)).unwrap();
        assert!(p0.is_reserved, "unresolved TP1 poll must be marked reserved/unsafe");
        rt.engine.ingest(SolverObs::Poll(p0));
        let comp = SolverCompletionReport {
            ts: 1000.5,
            backend_name: "S1".to_string(),
            model: Some("Qwen3".to_string()),
            prompt_tokens: 1024,
            cached_tokens: 256,
            ttft_ms: 100.0,
            fetch_ms: 10.0,
            admission_hold_ms: 0.0,
        };
        assert!(
            build_completion_obs_from_report(&rt, &comp).is_none(),
            "unresolved TP1 completion must be rejected"
        );

        // Follower of formed P12 (S2 when S1 leads) must have completion rejected and poll is_leader=false.
        let mut sw_p12 = clean_sw_snap(&["S1", "S2"]);
        sw_p12.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "P12".to_string(),
            members: vec!["S1".to_string(), "S2".to_string()],
            leader: "S1".to_string(),
            formed: true,
            formed_topology: None,
            room_mib: Some(65_536),
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        }];
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw_p12));
        let follower_comp = SolverCompletionReport {
            backend_name: "S2".to_string(),
            ..comp
        };
        assert!(
            build_completion_obs_from_report(&rt, &follower_comp).is_none(),
            "follower completion must be rejected"
        );
        let follower_poll = build_poll_sample_from_raw(
            &rt,
            &RawBackendPoll {
                backend_name: "S2".to_string(),
                ..raw_poll(1001.0, 20)
            },
        )
        .unwrap();
        assert!(!follower_poll.is_leader);
    }

    #[test]
    fn discovered_only_hw_and_model_alias_and_heterogeneous_backends_match() {
        // Config omits chip/gpu_cores/mem_total_gb: sampler discovers them.
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], false);
        let sw = clean_sw_snap(&["S1", "S2"]);
        let topo = RdmaTopologyStore::new(vec![]);

        // Pre-first-tick poll must be ignored (no switch_cache) while still caching metadata.
        let mk_raw = |name: &str, model: &str, ts: f64, gen: i64| RawBackendPoll {
            backend_name: name.to_string(),
            ts,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some(model.to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![crate::sampler::RawSessionPoll {
                router_id: Some("r1".to_string()),
                phase: "decode".to_string(),
                generated_tokens: Some(gen),
                prefill_done: Some(0),
                context_tokens: 1024,
            }],
        };
        assert!(build_poll_sample_from_raw(&rt, &mk_raw("S1", "ModelA", 999.0, 5)).is_none());
        assert!(build_poll_sample_from_raw(&rt, &mk_raw("S2", "ModelB", 999.0, 5)).is_none());

        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw.clone()));
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let _ = rt.engine.tick(&wl);

        // Polls on heterogeneous backends S1 (ModelA) and S2 (ModelB) both match registered signatures.
        let p1 = build_poll_sample_from_raw(&rt, &mk_raw("S1", "ModelA", 1000.0, 10)).unwrap();
        let p2 = build_poll_sample_from_raw(&rt, &mk_raw("S2", "ModelB", 1000.0, 10)).unwrap();
        assert_eq!(p1.signature.model_id, "ModelA");
        assert_eq!(p2.signature.model_id, "ModelB");
        rt.engine.ingest(SolverObs::Poll(p1));
        rt.engine.ingest(SolverObs::Poll(p2));

        // Client request model alias is ignored; completion uses S1's cached loaded model ("ModelA").
        let comp = build_completion_obs_from_report(
            &rt,
            &SolverCompletionReport {
                ts: 1000.5,
                backend_name: "S1".to_string(),
                model: Some("client-alias-model".to_string()),
                prompt_tokens: 1024,
                cached_tokens: 256,
                ttft_ms: 120.0,
                fetch_ms: 10.0,
                admission_hold_ms: 0.0,
            },
        )
        .unwrap();
        assert_eq!(comp.signature.model_id, "ModelA");
        rt.engine.ingest(SolverObs::Completion(comp));
        let snap = rt.engine.snapshot();
        assert!(
            !snap
                .reject_counts
                .contains_key(&crate::solver::model::ObsRejectReason::UnknownSignature),
            "unexpected UnknownSignature rejects: {:?}",
            snap.reject_counts
        );
        assert_eq!(snap.obs_ingested, 1);
    }

    #[test]
    fn restart_or_poll_failure_invalidates_cached_build() {
        let (_dir, rt, _cfg) = test_solver_runtime(&["S1"], true);
        let sw = clean_sw_snap(&["S1"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw));

        let mk_raw = |start: f64, build: Option<&str>, ts: f64| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: Some(start),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: build.map(str::to_string),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        };
        let p_v1 = build_poll_sample_from_raw(&rt, &mk_raw(100.0, Some("v1"), 1000.0)).unwrap();
        assert_eq!(p_v1.signature.engine_build, "v1");

        // Poll failure invalidates cached build.
        rt.invalidate_backend_build("S1");
        let p_after_fail = build_poll_sample_from_raw(&rt, &mk_raw(200.0, None, 1001.0)).unwrap();
        assert_eq!(p_after_fail.signature.engine_build, "unknown:S1");

        // Process restart (start_time change) without prior failure also invalidates cached build.
        let p_v2 = build_poll_sample_from_raw(&rt, &mk_raw(200.0, Some("v2"), 1002.0)).unwrap();
        assert_eq!(p_v2.signature.engine_build, "v2");
        let p_restart = build_poll_sample_from_raw(&rt, &mk_raw(300.0, None, 1003.0)).unwrap();
        assert_eq!(p_restart.signature.engine_build, "unknown:S1");
    }

    #[test]
    fn null_generated_tokens_resets_solver_window() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1"], true);
        let sw = clean_sw_snap(&["S1"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw.clone()));
        let topo = RdmaTopologyStore::new(vec![]);
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let raw_s1 = |ts: f64, gen: Option<i64>| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![crate::sampler::RawSessionPoll {
                router_id: Some("r1".to_string()),
                phase: "decode".to_string(),
                generated_tokens: gen,
                prefill_done: Some(0),
                context_tokens: 1024,
            }],
        };
        rt.record_backend_meta(&raw_s1(999.0, Some(10)));
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let _ = rt.engine.tick(&wl);

        for step in 0..9 {
            let p = build_poll_sample_from_raw(&rt, &raw_s1(1000.0 + step as f64, None)).unwrap();
            assert_eq!(p.sessions[0].generated_tokens, -1);
            rt.engine.ingest(SolverObs::Poll(p));
        }
        let snap = rt.engine.snapshot();
        assert_eq!(snap.obs_ingested, 0, "null generated_tokens must never train");
        assert!(
            snap.reject_counts
                .contains_key(&crate::solver::model::ObsRejectReason::NonFiniteOrAbsurd)
        );
    }

    #[test]
    fn restart_missing_first_start_probe_clears_build() {
        let (_dir, rt, _cfg) = test_solver_runtime(&["S1"], true);
        let sw = clean_sw_snap(&["S1"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw));

        let mk_raw = |start: Option<f64>, build: Option<&str>, model: Option<&str>, ts: f64| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: start,
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: model.map(str::to_string),
            engine_build: build.map(str::to_string),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        };
        let p_v1 = build_poll_sample_from_raw(&rt, &mk_raw(None, Some("v1"), Some("Qwen3"), 1000.0)).unwrap();
        assert_eq!(p_v1.signature.engine_build, "v1");
        assert_eq!(p_v1.signature.model_id, "Qwen3");

        let p_after = build_poll_sample_from_raw(&rt, &mk_raw(Some(200.0), None, None, 1001.0)).unwrap();
        assert_eq!(
            p_after.signature.engine_build, "unknown:S1",
            "(None, Some(_)) process_start_s transition must clear cached build"
        );
        assert_eq!(
            p_after.signature.model_id, "pending",
            "(None, Some(_)) process_start_s transition with missing model must clear cached model"
        );
    }

    #[test]
    fn finished_jobs_emit_zero_active_and_score_idle_prompt() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let router = Router::builder(rt.specs.clone()).build();
        for i in 0..129 {
            let key = format!("done-req-{i}");
            let (backend, _prev) =
                router.pick_route(Some(&key), &HashSet::new(), false, None, &[]);
            let backend = backend.expect("route should succeed");
            router.record_key_usage(&key, &backend.name, Some(&json!({"prompt_tokens": 256, "completion_tokens": 32})));
            router.done(&backend.name);
        }
        let r_snap = router.solver_router_snapshot();
        assert!(r_snap.sticky_sessions.is_empty(), "finished sticky keys must not look live");
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw.layout_rev = 99;
        let mk_g = |name: &str, members: &[&str], leader: &str| {
            crate::cluster::switcher::GroupSolverSnapshot {
                name: name.to_string(),
                members: members.iter().map(|m| (*m).to_string()).collect(),
                leader: leader.to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(65_536),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            }
        };
        sw.groups = vec![
            mk_g("P12", &["S1", "S2"], "S1"),
            mk_g("P34", &["S3", "S4"], "S3"),
        ];
        let topo = full_mesh_4();
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(r_snap.now_s));
        assert!(wl.jobs.is_empty(), "129 completed requests must yield 0 active SimJobs");
        let out = rt.engine.tick(&wl);
        let snap = rt.engine.snapshot();
        assert_eq!(snap.sim_overflow_drops, 0);
        assert!(!out.scores.is_empty(), "idle snapshot must emit candidate scores");
    }

    #[test]
    fn single_node_uses_live_health_transfer_room_and_max_slots_32() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let mut sw = clean_sw_snap(&["S1", "S2"]);
        let s2 = sw.backend_states.get_mut("S2").unwrap();
        s2.healthy = false;
        s2.transfer_open = false;
        s2.room_mib = Some(42_000);
        let mut router_healthy = BTreeMap::new();
        router_healthy.insert("S1".to_string(), false);
        router_healthy.insert("S2".to_string(), true);
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: router_healthy,
            sticky_sessions: vec![],
        };
        let topo = RdmaTopologyStore::new(vec![]);
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let g1 = wl.current_partition.groups.iter().find(|g| g.name == "S1").unwrap();
        let g2 = wl.current_partition.groups.iter().find(|g| g.name == "S2").unwrap();
        assert!(!g1.healthy, "router-down S1 must be unhealthy");
        assert!(!g2.healthy, "switcher-unhealthy S2 must be unhealthy");
        assert!(!g2.transfer_open, "closed transfer_open S2 must propagate");
        assert_eq!(g2.room_mib, 42_000, "live ModeReport room_mib must override total RAM");
        assert_eq!(g1.max_slots, 32);
        assert_eq!(g2.max_slots, 32);
    }

    #[test]
    fn tp2_split_candidate_uses_realistic_preamble_and_opens_follower_transfer() {
        let (dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        std::fs::write(dir.path().join("fetch.on"), "").unwrap();
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        // Live P12+S3+S4 state: S2 is a TP2 follower so live `transfer_open == false`,
        // while P12 (S1+S2) is formed and healthy.
        sw.backend_states.get_mut("S2").unwrap().transfer_open = false;
        sw.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "P12".to_string(),
            members: vec!["S1".to_string(), "S2".to_string()],
            leader: "S1".to_string(),
            formed: true,
            formed_topology: None,
            room_mib: Some(25_000),
            transfer_open: false,
            healthy: true,
            leased_or_sidecar: false,
        }];
        let mut backend_inflight = BTreeMap::new();
        backend_inflight.insert("S1".to_string(), 4);
        backend_inflight.insert("S3".to_string(), 2);
        backend_inflight.insert("S4".to_string(), 2);
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 8,
            backend_inflight,
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let topo = full_mesh_4();
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        assert!(
            wl.transition.preamble_s() < 2.0,
            "transition preamble must not bake in 60s down_drain_s ceiling: got {}",
            wl.transition.preamble_s()
        );
        let tp1_cand = wl
            .candidates
            .iter()
            .find(|c| c.id == "S1+S2+S3+S4")
            .expect("4xTP1 candidate must exist");
        let s2_tp1 = tp1_cand
            .groups
            .iter()
            .find(|g| g.name == "S2")
            .expect("S2 must exist in 4xTP1 candidate");
        assert!(
            s2_tp1.transfer_open,
            "healthy TP2 follower must open transfer_open when split to TP1"
        );
        let out = rt.engine.tick(&wl);
        let cur = out
            .scores
            .iter()
            .find(|(id, _)| id == "P12+S3+S4")
            .map(|(_, s)| s)
            .expect("current partition scored");
        let tp1 = out
            .scores
            .iter()
            .find(|(id, _)| id == "S1+S2+S3+S4")
            .map(|(_, s)| s)
            .expect("4xTP1 partition scored");
        assert!(
            tp1.transition_s < 1.0,
            "retained S3/S4 jobs must not pay transition preamble: got {}",
            tp1.transition_s
        );
        assert!(
            tp1.total_s < cur.total_s && tp1.adv > 0.0,
            "4xTP1 must beat P12+S3+S4 under 8 concurrent jobs (cur={cur:?}, tp1={tp1:?})"
        );

        // Unresolved follower or missing fetch.on must keep transfer_open false.
        let mut sw_unres = sw.clone();
        sw_unres.backend_states.get_mut("S2").unwrap().unresolved = true;
        let wl_unres = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw_unres, Some(1000.0));
        let s2_unres = wl_unres
            .candidates
            .iter()
            .find(|c| c.id == "S1+S2+S3+S4")
            .unwrap()
            .groups
            .iter()
            .find(|g| g.name == "S2")
            .unwrap();
        assert!(!s2_unres.transfer_open, "unresolved follower must not open transfer_open");

        std::fs::remove_file(dir.path().join("fetch.on")).unwrap();
        let wl_no_fetch = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let s2_no_fetch = wl_no_fetch
            .candidates
            .iter()
            .find(|c| c.id == "S1+S2+S3+S4")
            .unwrap()
            .groups
            .iter()
            .find(|g| g.name == "S2")
            .unwrap();
        assert!(!s2_no_fetch.transfer_open, "missing fetch.on must not open transfer_open");

        // min_group_size = 2 excludes 4xTP1 while keeping 2xTP2 + T4; min_group_size = 4 excludes
        // 2xTP2 as well so only T4 remains from a 4xTP1 start (and P12+P34 is excluded from T4).
        let mut cfg_min2 = cfg.clone();
        cfg_min2.switcher.min_group_size = 2;
        let mut sw_pairs = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw_pairs.groups = vec![
            crate::cluster::switcher::GroupSolverSnapshot {
                name: "P12".to_string(),
                members: vec!["S1".to_string(), "S2".to_string()],
                leader: "S1".to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(25_000),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            },
            crate::cluster::switcher::GroupSolverSnapshot {
                name: "P34".to_string(),
                members: vec!["S3".to_string(), "S4".to_string()],
                leader: "S3".to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(25_000),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            },
            crate::cluster::switcher::GroupSolverSnapshot {
                name: "T4".to_string(),
                members: vec!["S1".into(), "S2".into(), "S3".into(), "S4".into()],
                leader: "S1".to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(25_000),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            },
        ];
        let wl_min2 = build_workload_snapshot(&rt, &cfg_min2, &topo, &r_snap, &sw_pairs, Some(1000.0));
        assert!(
            !wl_min2.candidates.iter().any(|c| c.id == "S1+S2+S3+S4"),
            "min_group_size=2 must exclude standalone TP1 candidates"
        );
        assert!(
            wl_min2.candidates.iter().any(|c| c.id == "P12+P34"),
            "min_group_size=2 must keep 2xTP2 candidate, got {:?}",
            wl_min2.candidates.iter().map(|c| c.id.as_str()).collect::<Vec<_>>()
        );
        let mut floored = sw_pairs.clone();
        floored.width_floor = 2;
        let wl_mixed = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &floored, Some(1000.0));
        assert!(
            !wl_mixed.candidates.iter().any(|c| c.id == "S1+S2+S3+S4"),
            "a mixed-load floor must exclude standalone TP1 candidates"
        );
        let mut cfg_min4 = cfg_min2.clone();
        cfg_min4.switcher.min_group_size = 4;
        let wl_min4 = build_workload_snapshot(&rt, &cfg_min4, &topo, &r_snap, &sw_pairs, Some(1000.0));
        assert!(
            !wl_min4.candidates.iter().any(|c| c.id == "P12+P34"),
            "min_group_size=4 must exclude 2xTP2 candidates"
        );
        assert!(
            wl_min4.candidates.iter().any(|c| c.id == "T4"),
            "min_group_size=4 must keep T4 candidate"
        );
    }

    #[test]
    fn chaos_transition_rejects_stale_tp1_completion_after_p12_forms() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let topo = full_mesh_4();
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        // Seed TP1 switch_cache (tenure 1) and run initial tick.
        let sw_tp1 = clean_sw_snap(&["S1", "S2"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw_tp1.clone()));
        rt.record_backend_meta(&RawBackendPoll {
            backend_name: "S1".to_string(),
            ts: 999.0,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        });
        rt.record_backend_meta(&RawBackendPoll {
            backend_name: "S2".to_string(),
            ts: 999.0,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        });
        let wl0 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw_tp1, Some(1000.0));
        rt.engine.prepare_drain(&wl0);
        let _ = rt.engine.tick(&wl0);

        // Queue a completion attributed while switch_cache is still stale TP1 (tenure 1, width 1).
        let stale_comp = build_completion_obs_from_report(
            &rt,
            &SolverCompletionReport {
                ts: 1000.5,
                backend_name: "S1".to_string(),
                model: Some("Qwen3".to_string()),
                prompt_tokens: 1024,
                cached_tokens: 128,
                ttft_ms: 150.0,
                fetch_ms: 20.0,
                admission_hold_ms: 0.0,
            },
        )
        .unwrap();
        assert_eq!(stale_comp.signature.width, 1);
        rt.try_send_obs(SolverObs::Completion(stale_comp));

        // Now P12 forms (tenure 2, width 2) before the next tick drains obs_rx.
        let mut sw_p12 = clean_sw_snap(&["S1", "S2"]);
        sw_p12.backend_states.get_mut("S1").unwrap().tenure = 2;
        sw_p12.backend_states.get_mut("S2").unwrap().tenure = 2;
        let formed_topo = crate::cluster::switcher::FormedTopology::from_snapshot(
            topo.snapshot(),
            vec!["studio1".to_string(), "studio2".to_string()],
        );
        sw_p12.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "P12".to_string(),
            members: vec!["S1".to_string(), "S2".to_string()],
            leader: "S1".to_string(),
            formed: true,
            formed_topology: Some(formed_topo.clone()),
            room_mib: Some(65_536),
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        }];
        sw_p12.tenure_history.push(crate::cluster::switcher::TenureRecord {
            group: "P12".to_string(),
            leader: "S1".to_string(),
            tenure: 2,
            members: vec!["S1".to_string(), "S2".to_string()],
            formed_topology: Some(formed_topo),
            start_ts: 1000.2,
            end_ts: None,
            reason: "form".to_string(),
        });
        let meta_map = rt.meta_snapshot();
        let wl1 = build_workload_snapshot(
            &rt,
            &cfg,
            &topo,
            &RouterSolverSnapshot {
                now_s: 1001.0,
                ..r_snap
            },
            &sw_p12,
            Some(1001.0),
        );
        rt.engine.prepare_drain(&wl1);
        drain_solver_obs(&rt, &sw_p12, &meta_map);
        let _ = rt.engine.tick(&wl1);

        let snap = rt.engine.snapshot();
        assert_eq!(snap.obs_ingested, 0, "stale TP1 completion must never train after P12 forms");
        assert!(
            snap.reject_counts.contains_key(&ObsRejectReason::TenureChanged),
            "expected TenureChanged reject, got {:?}",
            snap.reject_counts
        );
    }

    #[test]
    fn cross_drain_poll_resets_window_and_records_exact_reject_reasons() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let topo = full_mesh_4();
        let sw_tp1 = clean_sw_snap(&["S1", "S2"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw_tp1.clone()));
        let mk_raw = |name: &str, ts: f64, gen: i64| RawBackendPoll {
            backend_name: name.to_string(),
            ts,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![crate::sampler::RawSessionPoll {
                router_id: Some("r1".to_string()),
                phase: "decode".to_string(),
                generated_tokens: Some(gen),
                prefill_done: Some(0),
                context_tokens: 1024,
            }],
        };
        let meta = rt.record_backend_meta(&mk_raw("S1", 999.0, 0));
        let meta = {
            let _ = meta;
            rt.record_backend_meta(&mk_raw("S2", 999.0, 0))
        };
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw_tp1, Some(1000.0));
        rt.engine.prepare_drain(&wl);
        let _ = rt.engine.tick(&wl);

        // Baseline poll (1000) + second poll (1001) -> 1 interval observation ingested.
        for (ts, gen) in [(1000.0, 10), (1001.0, 20)] {
            let p = build_poll_sample_from_raw(&rt, &mk_raw("S1", ts, gen)).unwrap();
            rt.try_send_obs(SolverObs::Poll(p));
            drain_solver_obs(&rt, &sw_tp1, &meta);
        }
        assert_eq!(rt.engine.snapshot().obs_ingested, 1);

        // Poll during drain.S1 (1002) must be rejected with AttributionUnsafe and reset last_polls/windows.
        let drain_file = rt.layout_dir.join("drain.S1");
        std::fs::write(&drain_file, "").unwrap();
        let p_drain = build_poll_sample_from_raw(&rt, &mk_raw("S1", 1002.0, 30)).unwrap();
        assert!(p_drain.is_draining);
        rt.try_send_obs(SolverObs::Poll(p_drain));
        drain_solver_obs(&rt, &sw_tp1, &meta);

        // Clear drain and send 1003: it must become a fresh baseline, NOT pair with 1001.
        std::fs::remove_file(&drain_file).unwrap();
        let p_after = build_poll_sample_from_raw(&rt, &mk_raw("S1", 1003.0, 40)).unwrap();
        rt.try_send_obs(SolverObs::Poll(p_after));
        drain_solver_obs(&rt, &sw_tp1, &meta);
        let snap = rt.engine.snapshot();
        assert_eq!(
            snap.obs_ingested, 1,
            "post-drain poll 1003 must not bridge interval with pre-drain poll 1001"
        );
        assert_eq!(
            snap.reject_counts.get(&ObsRejectReason::AttributionUnsafe).copied(),
            Some(1),
            "drained poll must record AttributionUnsafe, got {:?}",
            snap.reject_counts
        );

        // Steady-state follower poll on formed P12 (S1 leader, S2 follower) must record NotLeader.
        let mut sw_p12 = clean_sw_snap(&["S1", "S2"]);
        sw_p12.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "P12".to_string(),
            members: vec!["S1".to_string(), "S2".to_string()],
            leader: "S1".to_string(),
            formed: true,
            formed_topology: None,
            room_mib: Some(65_536),
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        }];
        let follower_poll = build_poll_sample_from_raw(&rt, &mk_raw("S2", 1004.0, 50)).unwrap();
        rt.try_send_obs(SolverObs::Poll(follower_poll));
        drain_solver_obs(&rt, &sw_p12, &meta);
        let snap2 = rt.engine.snapshot();
        assert_eq!(
            snap2.reject_counts.get(&ObsRejectReason::NotLeader).copied(),
            Some(1),
            "follower poll must record NotLeader, got {:?}",
            snap2.reject_counts
        );
        assert!(
            !snap2.reject_counts.contains_key(&ObsRejectReason::TenureChanged),
            "follower poll must not be misattributed as TenureChanged, got {:?}",
            snap2.reject_counts
        );
    }

    #[test]
    fn formed_group_tenure_ignores_wrapped_history() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let topo = full_mesh_4();
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw.layout_rev = 99;
        sw.backend_states.get_mut("S1").unwrap().tenure = 99;
        sw.backend_states.get_mut("S2").unwrap().tenure = 99;
        let formed_topo = crate::cluster::switcher::FormedTopology::from_snapshot(
            topo.snapshot(),
            vec!["studio1".to_string(), "studio2".to_string()],
        );
        sw.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "P12".to_string(),
            members: vec!["S1".to_string(), "S2".to_string()],
            leader: "S1".to_string(),
            formed: true,
            formed_topology: Some(formed_topo),
            room_mib: Some(65_536),
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        }];
        // Wrap the 64-entry ring with unrelated P34 transitions while P12 remains formed.
        for i in 0..64u64 {
            sw.tenure_history.push(crate::cluster::switcher::TenureRecord {
                group: "P34".to_string(),
                leader: "S3".to_string(),
                tenure: i + 1,
                members: vec!["S3".to_string(), "S4".to_string()],
                formed_topology: None,
                start_ts: 100.0 + i as f64,
                end_ts: Some(100.5 + i as f64),
                reason: "churn".to_string(),
            });
        }
        let meta = rt.meta_snapshot();
        let attr = backend_attribution(&rt, &sw, &meta, "S1").unwrap();
        assert_eq!(attr.tenure, 99, "formed group tenure must come from live leader backend_states");
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        assert_eq!(wl.current_tenure, 99, "workload current_tenure must ignore wrapped history");
    }

    #[test]
    fn unformed_group_lease_does_not_mark_standalone_peer_leased() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let topo = full_mesh_4();
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw.has_active_lease_or_sidecar = true;
        sw.backend_states.get_mut("S1").unwrap().leased_or_sidecar = true;
        sw.groups = vec![crate::cluster::switcher::GroupSolverSnapshot {
            name: "T4".to_string(),
            members: vec!["S1".into(), "S2".into(), "S3".into(), "S4".into()],
            leader: "S1".to_string(),
            formed: false,
            formed_topology: None,
            room_mib: Some(65_536),
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: true,
        }];
        let meta = rt.meta_snapshot();
        assert!(
            backend_attribution(&rt, &sw, &meta, "S1")
                .unwrap()
                .leased_or_sidecar
        );
        assert!(
            !backend_attribution(&rt, &sw, &meta, "S2")
                .unwrap()
                .leased_or_sidecar,
            "standalone S2 must not inherit leased_or_sidecar from unformed T4"
        );
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        let s1 = wl.current_partition.groups.iter().find(|g| g.name == "S1").unwrap();
        let s2 = wl.current_partition.groups.iter().find(|g| g.name == "S2").unwrap();
        assert!(s1.leased_or_sidecar);
        assert!(!s2.leased_or_sidecar);
        assert!(wl.has_active_lease_or_sidecar);
    }

    #[test]
    fn concurrent_sid() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let router = Arc::new(Router::builder(rt.specs.clone()).build());
        let sw = clean_sw_snap(&["S1", "S2"]);
        let topo = full_mesh_4();

        assert!(router.acquire_inflight("S1"));
        assert!(router.acquire_inflight("S2"));
        let g1 = router.acquire_inflight_branch("shared", "shared", "S1");
        let g2 = router.acquire_inflight_branch("shared", "shared", "S2");

        let r_snap = router.solver_router_snapshot();
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(r_snap.now_s));
        assert_eq!(
            wl.jobs.len(),
            2,
            "shared SID live on S1=1 and S2=1 must emit 2 jobs, not 3: {:?}",
            wl.jobs
        );
        let homes: Vec<Option<&str>> = wl.jobs.iter().map(|j| j.home_group.as_deref()).collect();
        assert_eq!(homes, vec![Some("S1"), Some("S2")]);

        drop(g2);
        router.release_inflight("S2");
        let r_snap2 = router.solver_router_snapshot();
        let wl2 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap2, &sw, Some(r_snap2.now_s));
        assert_eq!(wl2.jobs.len(), 1);
        assert_eq!(wl2.jobs[0].home_group.as_deref(), Some("S1"));

        drop(g1);
        router.release_inflight("S1");
    }

    #[test]
    fn idle_transfer() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let router = Arc::new(Router::builder(rt.specs.clone()).build());
        let sw = clean_sw_snap(&["S1", "S2"]);
        let topo = full_mesh_4();

        // Simulate idle Mover/peer_fetch safety holds.
        let _hold_s1 = router.transfer_inflight_guard("S1").unwrap();
        assert!(router.acquire_transfer_inflight("S2"));
        // Drain/quiesce safety must still see the transfer holds.
        assert_eq!(router.inflight_of(&["S1".to_string()]), 1);
        assert_eq!(router.inflight_of(&["S2".to_string()]), 1);

        let r_snap = router.solver_router_snapshot();
        assert_eq!(r_snap.backend_inflight.get("S1").copied(), Some(0));
        assert_eq!(r_snap.backend_inflight.get("S2").copied(), Some(0));
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(r_snap.now_s));
        assert!(
            wl.jobs.is_empty(),
            "idle transfer safety holds must not produce phantom decode jobs: {:?}",
            wl.jobs
        );
        assert!(router.release_transfer_inflight("S2"));
        assert_eq!(router.inflight_of(&["S2".to_string()]), 0);
    }

    #[test]
    fn chaos_actual_down() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let router = Router::builder(rt.specs.clone()).build();
        let topo = full_mesh_4();
        let mut sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        sw.layout_rev = 99;
        let mk_g = |name: &str, members: &[&str], leader: &str| {
            crate::cluster::switcher::GroupSolverSnapshot {
                name: name.to_string(),
                members: members.iter().map(|m| (*m).to_string()).collect(),
                leader: leader.to_string(),
                formed: false,
                formed_topology: None,
                room_mib: Some(65_536),
                transfer_open: true,
                healthy: true,
                leased_or_sidecar: false,
            }
        };
        sw.groups = vec![
            mk_g("P12", &["S1", "S2"], "S1"),
            mk_g("P34", &["S3", "S4"], "S3"),
            mk_g("T4", &["S1", "S2", "S3", "S4"], "S1"),
        ];

        router.mark_down("S2", "conn refused");
        let r_snap = router.solver_router_snapshot();
        assert_eq!(r_snap.backend_healthy.get("S2").copied(), Some(false));
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(r_snap.now_s));
        for cand in &wl.candidates {
            assert!(
                !cand.groups.iter().any(|g| g.name == "P12" || g.name == "T4"),
                "unhealthy candidate group involving router-down S2 must be excluded: {}",
                cand.id
            );
        }
        let out = rt.engine.tick(&wl);
        for (partition_id, _score) in &out.scores {
            assert!(
                !partition_id.contains("P12") && !partition_id.contains("T4"),
                "solver must not score P12 or T4 when S2 is router-down: {:?}",
                out.scores
            );
        }
    }

    #[test]
    fn no_process_restart() {
        let (_dir, rt, _cfg) = test_solver_runtime(&["S1"], true);
        let sw = clean_sw_snap(&["S1"]);
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw));

        let captured = Arc::new(std::sync::Mutex::new(Vec::<RawBackendPoll>::new()));
        let cap_hook = Arc::clone(&captured);
        let sampler = crate::sampler::BackendSampler::new(
            vec![rt.specs[0].clone()],
            None,
            1.0,
            10,
        );
        sampler.set_solver_poll_hook(Arc::new(move |poll| {
            cap_hook.lock().unwrap().push(poll);
        }));

        // Poll 1: prefill_tokens_total=100, build_id="v1", process_start_time_seconds omitted.
        sampler.ingest_sample(
            "S1",
            Some(json!({
                "model": "Qwen3",
                "build_id": "v1",
                "gauges": {"requests_running": 0},
                "counters": {"prefill_tokens_total": 100.0},
                "sessions": []
            })),
            String::new(),
            1000.0,
        );
        // Poll 2: counter rolls back 100 -> 0 with build_id and process_start_time_seconds absent.
        sampler.ingest_sample(
            "S1",
            Some(json!({
                "model": "Qwen3",
                "gauges": {"requests_running": 0},
                "counters": {"prefill_tokens_total": 0.0},
                "sessions": []
            })),
            String::new(),
            1001.0,
        );

        let polls = captured.lock().unwrap().clone();
        assert_eq!(polls.len(), 2);
        assert!(!polls[0].restarted);
        assert!(
            polls[1].restarted,
            "counter rollback 100 -> 0 without process_start_time_seconds must flag restarted"
        );

        let p0 = build_poll_sample_from_raw(&rt, &polls[0]).unwrap();
        assert_eq!(p0.signature.engine_build, "v1");
        let p1 = build_poll_sample_from_raw(&rt, &polls[1]).unwrap();
        assert_eq!(
            p1.signature.engine_build, "unknown:S1",
            "restarted poll must invalidate cached engine_build=v1"
        );
        let comp = build_completion_obs_from_report(
            &rt,
            &SolverCompletionReport {
                ts: 1001.5,
                backend_name: "S1".to_string(),
                model: Some("Qwen3".to_string()),
                prompt_tokens: 1024,
                cached_tokens: 0,
                ttft_ms: 100.0,
                fetch_ms: 0.0,
                admission_hold_ms: 0.0,
            },
        )
        .unwrap();
        assert_ne!(
            comp.signature.engine_build, "v1",
            "completion after counter-rollback restart must not persist engine_build=v1"
        );
    }

    #[test]
    fn clock_probe() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let router = Arc::new(Router::builder(rt.specs.clone()).build());
        let sw = clean_sw_snap(&["S1", "S2", "S3", "S4"]);
        let topo = full_mesh_4();

        let mut guards = Vec::new();
        for (i, backend) in ["S1", "S2", "S3", "S4"].into_iter().enumerate() {
            let key = format!("sticky-{i}");
            assert!(router.acquire_inflight(backend));
            guards.push((
                backend,
                router.acquire_inflight_branch(&key, &key, backend),
            ));
        }

        let r_snap = router.solver_router_snapshot();
        assert_eq!(
            r_snap.sticky_sessions.len(),
            4,
            "all 4 real sticky branch claims must appear in snapshot"
        );
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(r_snap.now_s));
        assert_eq!(wl.jobs.len(), 4);
        let mut keys: Vec<&str> = wl
            .jobs
            .iter()
            .map(|j| j.sticky_key.as_deref().expect("sticky_key must be preserved"))
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["sticky-0", "sticky-1", "sticky-2", "sticky-3"]);

        for (backend, guard) in guards {
            drop(guard);
            router.release_inflight(backend);
        }
    }

    #[test]
    fn chaos_same_width() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let topo = full_mesh_4();
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let mut sw_before = clean_sw_snap(&["S1", "S2"]);
        sw_before.backend_states.get_mut("S1").unwrap().tenure = 0;
        *rt.switch_cache.write().unwrap() = Some(Arc::new(sw_before.clone()));
        let mk_raw = |name: &str| RawBackendPoll {
            backend_name: name.to_string(),
            ts: 999.0,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some("Qwen3".to_string()),
            engine_build: Some("v1".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        };
        rt.record_backend_meta(&mk_raw("S1"));
        rt.record_backend_meta(&mk_raw("S2"));
        let wl0 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw_before, Some(1000.0));
        rt.engine.prepare_drain(&wl0);
        let _ = rt.engine.tick(&wl0);

        // Completion captured at TP1 tenure 0 (width 1).
        let stale_comp = build_completion_obs_from_report(
            &rt,
            &SolverCompletionReport {
                ts: 1000.5,
                backend_name: "S1".to_string(),
                model: Some("Qwen3".to_string()),
                prompt_tokens: 1024,
                cached_tokens: 128,
                ttft_ms: 150.0,
                fetch_ms: 20.0,
                admission_hold_ms: 0.0,
            },
        )
        .unwrap();
        assert_eq!(stale_comp.tenure, 0);
        assert_eq!(stale_comp.signature.width, 1);
        rt.try_send_obs(SolverObs::Completion(stale_comp));

        // TP1 -> pairs -> TP1 between ticks: identical width 1 and signature, but tenure bumped 0 -> 4.
        let mut sw_after = clean_sw_snap(&["S1", "S2"]);
        sw_after.backend_states.get_mut("S1").unwrap().tenure = 4;
        sw_after.backend_states.get_mut("S2").unwrap().tenure = 4;
        let meta_map = rt.meta_snapshot();
        let wl1 = build_workload_snapshot(
            &rt,
            &cfg,
            &topo,
            &RouterSolverSnapshot {
                now_s: 1001.0,
                ..r_snap
            },
            &sw_after,
            Some(1001.0),
        );
        rt.engine.prepare_drain(&wl1);
        drain_solver_obs(&rt, &sw_after, &meta_map);
        let _ = rt.engine.tick(&wl1);

        let snap = rt.engine.snapshot();
        assert_eq!(
            snap.obs_ingested, 0,
            "same-width stale TP1 completion from tenure 0 must be rejected at tenure 4"
        );
        assert_eq!(
            snap.reject_counts.get(&ObsRejectReason::TenureChanged).copied(),
            Some(1),
            "expected TenureChanged reject, got {:?}",
            snap.reject_counts
        );
    }

    #[test]
    fn last_backend_and_same_backend_branch_counts() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let router = Arc::new(Router::builder(rt.specs.clone()).build());
        let sw = clean_sw_snap(&["S1", "S2"]);
        let topo = full_mesh_4();

        // last_backend: keep one claim on S1 and one on S2; taking+dropping a 2nd claim on S2
        // must preserve S2 as the representative (active_sessions must not flip S2 -> S1).
        assert!(router.acquire_inflight("S1"));
        assert!(router.acquire_inflight("S2"));
        let g1 = router.acquire_inflight_branch("shared_k", "shared_sid", "S1");
        let g2 = router.acquire_inflight_branch("shared_k", "shared_sid", "S2");
        let g2b = router.acquire_inflight_branch("shared_k", "shared_sid", "S2");

        // Same backend must emit 2 rows for S2 and 1 for S1 = 3 total.
        let r_mid = router.solver_router_snapshot();
        let s2_rows = r_mid
            .sticky_sessions
            .iter()
            .filter(|(_, b, _, _)| b == "S2")
            .count();
        assert_eq!(s2_rows, 2, "must emit one sticky row per simultaneous claim");
        assert_eq!(r_mid.sticky_sessions.len(), 3);

        drop(g2b);
        let r_after = router.solver_router_snapshot();
        let wl = build_workload_snapshot(&rt, &cfg, &topo, &r_after, &sw, Some(r_after.now_s));
        assert_eq!(wl.jobs.len(), 2);
        let (pick_s1, _) = router.pick_route(Some("unrelated_key"), &HashSet::new(), false, None, &[]);
        assert_eq!(
            pick_s1.map(|p| p.name),
            Some("S1".to_string()),
            "releasing 2->1 on S2 must keep S2 representative so unrelated key still picks S1"
        );
        router.release_inflight("S1");
        drop(g2);
        drop(g1);
        router.release_inflight("S1");
        router.release_inflight("S2");
    }

    #[test]
    fn mover_host_and_source_guard_use_transfer_inflight() {
        struct EmptySwitchHost;
        impl SwitchHost for EmptySwitchHost {}

        let (dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
        let router = Arc::new(Router::builder(rt.specs.clone()).build());
        let admission = Arc::new(AdmissionQueue::from_config(&cfg.switcher).unwrap());
        let internal = Arc::new(InternalClient::new(None));
        let switcher = Arc::new(SwitchController::new(
            rt.specs.clone(),
            dir.path().to_path_buf(),
            cfg.switcher.clone(),
            BTreeMap::new(),
            internal,
            admission,
            Arc::new(EmptySwitchHost),
        ));
        let host = ClusterMoverHost {
            router: Arc::clone(&router),
            layout_dir: dir.path().to_path_buf(),
            cfg: cfg.clone(),
            switcher,
            api_key: None,
            sidecar: None,
            idle_sleep: None,
        };
        host.acquire_inflight("S1");
        let (guard, ()) = source_slot_then(&router, "S2", || ());
        assert!(guard.is_some());
        assert_eq!(router.inflight_of(&["S1".to_string()]), 1);
        assert_eq!(router.inflight_of(&["S2".to_string()]), 1);
        let r_snap = router.solver_router_snapshot();
        assert_eq!(r_snap.backend_inflight.get("S1").copied(), Some(0));
        assert_eq!(r_snap.backend_inflight.get("S2").copied(), Some(0));
        drop(guard);
        host.release_inflight("S1");
        assert_eq!(router.inflight_of(&["S1".to_string()]), 0);
        assert_eq!(router.inflight_of(&["S2".to_string()]), 0);
    }

    #[test]
    fn chaos_actual_restart_resets_window_even_with_same_build() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1"], true);
        let topo = full_mesh_4();
        let sw = clean_sw_snap(&["S1"]);
        let r_snap = RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: [("S1".to_string(), true)].into_iter().collect(),
            sticky_sessions: vec![],
        };
        let mk_poll = |ts: f64, gen_tok: i64, restarted: bool| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: Some(100.0),
            restarted,
            prefill_tokens_total: Some(0.0),
            engine_build: Some("b1".to_string()),
            model: Some("Qwen3".to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![crate::sampler::RawSessionPoll {
                router_id: Some("rid-1".to_string()),
                phase: "decode".to_string(),
                generated_tokens: Some(gen_tok),
                prefill_done: None,
                context_tokens: 4096,
            }],
        };

        // Prime switch cache & tick 0.
        if let Ok(mut g) = rt.switch_cache.write() {
            *g = Some(Arc::new(sw.clone()));
        }
        let first_raw = mk_poll(1000.0, 10, false);
        let meta = rt.record_backend_meta(&first_raw);
        let wl0 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
        rt.engine.prepare_drain(&wl0);
        let _ = rt.engine.tick(&wl0);

        // Five 1s samples with rollback at t=1002 and same build "b1" reported on every sample:
        // neither side of the reset spans 3s, so zero PureDecode windows may train.
        for (ts, gen_tok, restarted) in [
            (1000.0, 10, false),
            (1001.0, 60, false),
            (1002.0, 110, true),
            (1003.0, 160, false),
            (1004.0, 210, false),
        ] {
            let raw = mk_poll(ts, gen_tok, restarted);
            let poll = build_poll_sample_from_raw(&rt, &raw).unwrap();
            assert_eq!(poll.boundary_straddling, restarted);
            rt.try_send_obs(SolverObs::Poll(poll));
        }
        let wl1 = build_workload_snapshot(
            &rt,
            &cfg,
            &topo,
            &RouterSolverSnapshot {
                now_s: 1005.0,
                ..r_snap
            },
            &sw,
            Some(1005.0),
        );
        rt.engine.prepare_drain(&wl1);
        drain_solver_obs(&rt, &sw, &meta);
        let _ = rt.engine.tick(&wl1);

        let snap = rt.engine.snapshot();
        assert_eq!(
            snap.model_count, 0,
            "counter rollback with same build must reset window before 3s completes"
        );
        assert!(
            snap.reject_counts
                .get(&ObsRejectReason::AttributionUnsafe)
                .copied()
                .unwrap_or(0)
                >= 1,
            "restarted poll must be rejected with AttributionUnsafe: {:?}",
            snap.reject_counts
        );
    }

    #[test]
    fn chaos_restart_loss_unattributed_and_saturated() {
        let r_snap_base_a = |names: &[&str]| RouterSolverSnapshot {
            now_s: 1000.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: names.iter().map(|n| ((*n).to_string(), true)).collect(),
            sticky_sessions: vec![],
        };
        let mk_poll = |backend: &str, ts: f64, gen_tok: i64, model: &str, restarted: bool| {
            RawBackendPoll {
                backend_name: backend.to_string(),
                ts,
                process_start_s: Some(100.0),
                restarted,
                prefill_tokens_total: Some(0.0),
                engine_build: Some("b1".to_string()),
                model: Some(model.to_string()),
                chip: Some("M5 Ultra".to_string()),
                gpu_cores: Some(80),
                mem_total_gb: Some(256.0),
                sessions: vec![crate::sampler::RawSessionPoll {
                    router_id: Some("r1".to_string()),
                    phase: "decode".to_string(),
                    generated_tokens: Some(gen_tok),
                    prefill_done: None,
                    context_tokens: 4096,
                }],
            }
        };

        // Case (a): unattributed restart poll (non-ASCII model "模型") must still clear window.
        for tick_each in [false, true] {
            let (_dir, rt, cfg) = test_solver_runtime(&["S1"], true);
            let topo = full_mesh_4();
            let sw = clean_sw_snap(&["S1"]);
            let r_snap = RouterSolverSnapshot {
                now_s: 1000.0,
                active_generations: 0,
                backend_inflight: BTreeMap::new(),
                backend_healthy: [("S1".to_string(), true)].into_iter().collect(),
                sticky_sessions: vec![],
            };
            if let Ok(mut g) = rt.switch_cache.write() {
                *g = Some(Arc::new(sw.clone()));
            }
            let init_meta = rt.record_backend_meta(&mk_poll("S1", 1000.0, 10, "Qwen3", false));
            let wl0 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
            rt.engine.prepare_drain(&wl0);
            let _ = rt.engine.tick(&wl0);

            for (ts, gen_tok, model, restarted) in [
                (1000.0, 10, "Qwen3", false),
                (1001.0, 30, "Qwen3", false),
                (1002.0, 50, "模型", true),
                (1003.0, 70, "Qwen3", false),
                (1004.0, 90, "Qwen3", false),
            ] {
                let raw = mk_poll("S1", ts, gen_tok, model, restarted);
                if let Some(poll) = build_poll_sample_from_raw(&rt, &raw) {
                    rt.try_send_obs(SolverObs::Poll(poll));
                }
                if tick_each {
                    let meta = rt.meta_snapshot();
                    let wl = build_workload_snapshot(
                        &rt,
                        &cfg,
                        &topo,
                        &RouterSolverSnapshot {
                            now_s: ts + 0.5,
                            ..r_snap.clone()
                        },
                        &sw,
                        Some(ts + 0.5),
                    );
                    rt.engine.prepare_drain(&wl);
                    drain_solver_obs(&rt, &sw, &meta);
                    let _ = rt.engine.tick(&wl);
                }
            }
            if !tick_each {
                let wl1 = build_workload_snapshot(
                    &rt,
                    &cfg,
                    &topo,
                    &RouterSolverSnapshot {
                        now_s: 1005.0,
                        ..r_snap
                    },
                    &sw,
                    Some(1005.0),
                );
                rt.engine.prepare_drain(&wl1);
                drain_solver_obs(&rt, &sw, &init_meta);
                let _ = rt.engine.tick(&wl1);
            }
            let snap = rt.engine.snapshot();
            assert_eq!(snap.model_count, 0, "tick_each={tick_each} trained across unattributed restart");
            let unsafe_after_reset = snap
                .reject_counts
                .get(&ObsRejectReason::AttributionUnsafe)
                .copied()
                .unwrap_or(0);
            assert!(
                unsafe_after_reset >= 1,
                "tick_each={tick_each} missing AttributionUnsafe: {:?}",
                snap.reject_counts
            );

            // Recovery: nine clean 1s polls after the reset must resume learning with zero extra rejects.
            let mut last_gen = 90i64;
            for step in 0..9 {
                let ts = 1005.0 + step as f64;
                last_gen += 20;
                let raw = mk_poll("S1", ts, last_gen, "Qwen3", false);
                let poll = build_poll_sample_from_raw(&rt, &raw).unwrap();
                rt.try_send_obs(SolverObs::Poll(poll));
            }
            let meta = rt.meta_snapshot();
            let wl_rec = build_workload_snapshot(
                &rt,
                &cfg,
                &topo,
                &RouterSolverSnapshot {
                    now_s: 1014.0,
                    ..r_snap_base_a(&["S1"])
                },
                &sw,
                Some(1014.0),
            );
            rt.engine.prepare_drain(&wl_rec);
            drain_solver_obs(&rt, &sw, &meta);
            let _ = rt.engine.tick(&wl_rec);
            let rec = rt.engine.snapshot();
            assert!(
                !rec.buckets.is_empty(),
                "tick_each={tick_each} failed to resume PureDecode learning after reset"
            );
            assert_eq!(
                rec.reject_counts
                    .get(&ObsRejectReason::AttributionUnsafe)
                    .copied()
                    .unwrap_or(0),
                unsafe_after_reset,
                "tick_each={tick_each} emitted extra AttributionUnsafe after reset"
            );
        }

        // Case (b): saturated obs channel (512 S2 completions) dropping the restart poll,
        // and control (511 S2 completions) keeping it.
        for fill_count in [511usize, 512] {
            let (_dir, rt, cfg) = test_solver_runtime(&["S1", "S2"], true);
            let topo = full_mesh_4();
            let sw = clean_sw_snap(&["S1", "S2"]);
            let r_snap = RouterSolverSnapshot {
                now_s: 1000.0,
                active_generations: 0,
                backend_inflight: BTreeMap::new(),
                backend_healthy: [("S1".to_string(), true), ("S2".to_string(), true)]
                    .into_iter()
                    .collect(),
                sticky_sessions: vec![],
            };
            if let Ok(mut g) = rt.switch_cache.write() {
                *g = Some(Arc::new(sw.clone()));
            }
            let meta = rt.record_backend_meta(&mk_poll("S1", 1000.0, 10, "Qwen3", false));
            let _ = rt.record_backend_meta(&mk_poll("S2", 1000.0, 10, "Qwen3", false));
            let wl0 = build_workload_snapshot(&rt, &cfg, &topo, &r_snap, &sw, Some(1000.0));
            rt.engine.prepare_drain(&wl0);
            let _ = rt.engine.tick(&wl0);

            for (ts, gen_tok) in [(1000.0, 10), (1001.0, 30)] {
                let raw = mk_poll("S1", ts, gen_tok, "Qwen3", false);
                let poll = build_poll_sample_from_raw(&rt, &raw).unwrap();
                rt.try_send_obs(SolverObs::Poll(poll));
            }
            drain_solver_obs(&rt, &sw, &meta);

            let s2_comp = build_completion_obs_from_report(
                &rt,
                &SolverCompletionReport {
                    ts: 1001.5,
                    backend_name: "S2".to_string(),
                    model: Some("Qwen3".to_string()),
                    prompt_tokens: 1024,
                    cached_tokens: 128,
                    ttft_ms: 150.0,
                    fetch_ms: 20.0,
                    admission_hold_ms: 0.0,
                },
            )
            .unwrap();
            for _ in 0..fill_count {
                rt.try_send_obs(SolverObs::Completion(s2_comp.clone()));
            }
            let restart_raw = mk_poll("S1", 1002.0, 50, "Qwen3", true);
            let restart_poll = build_poll_sample_from_raw(&rt, &restart_raw).unwrap();
            rt.try_send_obs(SolverObs::Poll(restart_poll));
            drain_solver_obs(&rt, &sw, &meta);

            for (ts, gen_tok) in [(1003.0, 70), (1004.0, 90)] {
                let raw = mk_poll("S1", ts, gen_tok, "Qwen3", false);
                let poll = build_poll_sample_from_raw(&rt, &raw).unwrap();
                rt.try_send_obs(SolverObs::Poll(poll));
            }
            let wl1 = build_workload_snapshot(
                &rt,
                &cfg,
                &topo,
                &RouterSolverSnapshot {
                    now_s: 1005.0,
                    ..r_snap
                },
                &sw,
                Some(1005.0),
            );
            rt.engine.prepare_drain(&wl1);
            drain_solver_obs(&rt, &sw, &meta);
            let _ = rt.engine.tick(&wl1);

            let snap = rt.engine.snapshot();
            assert!(
                snap.buckets.is_empty(),
                "fill={fill_count} trained a PureDecode bucket across restart: {:?}",
                snap.buckets
            );
            let unsafe_after_reset = snap
                .reject_counts
                .get(&ObsRejectReason::AttributionUnsafe)
                .copied()
                .unwrap_or(0);
            assert!(
                unsafe_after_reset >= 1,
                "fill={fill_count} missing AttributionUnsafe: {:?}",
                snap.reject_counts
            );

            // Recovery: nine clean 1s S1 polls after the reset must resume PureDecode learning.
            let mut last_gen = 90i64;
            for step in 0..9 {
                let ts = 1005.0 + step as f64;
                last_gen += 20;
                let raw = mk_poll("S1", ts, last_gen, "Qwen3", false);
                let poll = build_poll_sample_from_raw(&rt, &raw).unwrap();
                rt.try_send_obs(SolverObs::Poll(poll));
            }
            let wl_rec = build_workload_snapshot(
                &rt,
                &cfg,
                &topo,
                &RouterSolverSnapshot {
                    now_s: 1014.0,
                    ..r_snap_base_a(&["S1", "S2"])
                },
                &sw,
                Some(1014.0),
            );
            rt.engine.prepare_drain(&wl_rec);
            drain_solver_obs(&rt, &sw, &meta);
            let _ = rt.engine.tick(&wl_rec);
            let rec = rt.engine.snapshot();
            assert!(
                !rec.buckets.is_empty(),
                "fill={fill_count} failed to resume PureDecode learning after reset"
            );
            assert_eq!(
                rec.reject_counts
                    .get(&ObsRejectReason::AttributionUnsafe)
                    .copied()
                    .unwrap_or(0),
                unsafe_after_reset,
                "fill={fill_count} emitted extra AttributionUnsafe after reset"
            );
        }
    }

    #[test]
    fn apply_solver_decision_rolls_back_both_rejection_paths() {
        use crate::solver::policy::WaiterSnapshot;
        use crate::solver::signature::{NodeHwProfile, TopologyClass, UnitSignature};
        use crate::solver::sim::{
            GroupSpec, Partition, RoutingPolicy, SimJob, TransitionParams,
        };
        use crate::solver::WorkloadSnapshot;

        struct EmptySwitchHost;
        impl SwitchHost for EmptySwitchHost {}

        let (dir, rt_base, mut cfg) = test_solver_runtime(&["S1", "S2", "S3", "S4"], true);
        let mut groups = BTreeMap::new();
        groups.insert(
            "P12".to_string(),
            crate::types::SwitchGroupConfig {
                members: vec!["S1".into(), "S2".into()],
                coordinator: "127.0.0.1:29512".into(),
            },
        );
        groups.insert(
            "P34".to_string(),
            crate::types::SwitchGroupConfig {
                members: vec!["S3".into(), "S4".into()],
                coordinator: "127.0.0.1:29534".into(),
            },
        );
        cfg.switcher.groups = Some(groups);
        cfg.switcher.solver.policy = SolverPolicy::Solver;
        let engine = Arc::new(
            SolverEngine::new(SolverConfig {
                policy: SolverPolicy::Solver,
                ..Default::default()
            })
            .unwrap(),
        );
        let rt = SolverRuntime::new(
            Arc::clone(&engine),
            None,
            rt_base.specs.clone(),
            None,
            None,
            dir.path().to_path_buf(),
        );
        let mk_sig = |nodes: &[&str]| {
            let profs: Vec<NodeHwProfile> = nodes
                .iter()
                .map(|n| NodeHwProfile::from_raw(n, Some("M5 Ultra"), Some(64), Some(256)).unwrap())
                .collect();
            let n = profs.len();
            let mut mat = vec![vec![0u8; n]; n];
            for (i, row) in mat.iter_mut().enumerate() {
                for (j, cell) in row.iter_mut().enumerate() {
                    if i != j {
                        *cell = 2;
                    }
                }
            }
            let topo = if n == 1 {
                TopologyClass::SingleNode
            } else {
                TopologyClass::FullMesh
            };
            UnitSignature::canonicalize("m", "b1", 0, profs, topo, &mat).unwrap()
        };
        let mk_group = |name: &str, members: &[&str]| GroupSpec {
            name: name.into(),
            members: members.iter().map(|s| s.to_string()).collect(),
            leader: members[0].into(),
            signature: mk_sig(members),
            width: members.len() as u8,
            max_slots: 8,
            room_mib: 100_000,
            floor_mib: 16_384,
            transfer_open: true,
            healthy: true,
            leased_or_sidecar: false,
        };
        let p_tp2 = Partition::from_groups(vec![
            mk_group("P12", &["S1", "S2"]),
            mk_group("P34", &["S3", "S4"]),
        ]);
        let p_tp1 = Partition::from_groups(vec![
            mk_group("S1", &["S1"]),
            mk_group("S2", &["S2"]),
            mk_group("S3", &["S3"]),
            mk_group("S4", &["S4"]),
        ]);
        engine.set_allowed_signatures(
            p_tp2
                .groups
                .iter()
                .chain(p_tp1.groups.iter())
                .map(|g| g.signature.clone()),
        );
        let mk_wl = |ts: f64, n_jobs: usize| WorkloadSnapshot {
            now_s: ts,
            snapshot_skew_s: 0.0,
            current_partition: p_tp2.clone(),
            candidates: vec![p_tp1.clone()],
            jobs: (0..n_jobs)
                .map(|i| SimJob {
                    id: i as u64,
                    sticky_key: None,
                    home_group: None,
                    arrival_s: 0.0,
                    prefill_remaining: 0.0,
                    decode_remaining: 4_000.0,
                    ctx_tokens: 4_096.0,
                    kv_bytes: 0,
                    is_active: false,
                })
                .collect(),
            transition: TransitionParams::default(),
            partial_timeout_partition: None,
            manual_mode_auto: true,
            manual_epoch: 0,
            current_tenure: 0,
            calm_s: 120.0,
            down_drain_s: 60.0,
            hold_s: 30.0,
            waiters: WaiterSnapshot {
                total_waiters: 0,
                own_action_hold_waiters: 0,
            },
            has_active_lease_or_sidecar: false,
            routing_policy: RoutingPolicy::ActualLegacyRouter,
        };
        let feed_win = |sig: &UnitSignature, start_ts: f64, c_dec: u32, tok_per_sec: u64| {
            let mut gen = 0i64;
            for sec in 0..=4u64 {
                let sessions: Vec<crate::solver::model::SessionPoll> = (0..c_dec)
                    .map(|i| crate::solver::model::SessionPoll {
                        router_id: Some(format!("r{i}")),
                        phase: crate::solver::model::SessionPhase::Decode,
                        generated_tokens: gen / c_dec.max(1) as i64,
                        prefill_done: None,
                        context_tokens: 4096,
                    })
                    .collect();
                engine.ingest(SolverObs::Poll(crate::solver::model::PollSample {
                    ts: start_ts + sec as f64,
                    instance_id: "S1".into(),
                    tenure: 0,
                    signature: sig.clone(),
                    process_start_s: Some(1000.0),
                    prefill_tokens_total: Some(500.0),
                    c_dec,
                    c_pre: 0,
                    ctx_mean: 4096.0,
                    sessions,
                    router_id_coverage_frac: 1.0,
                    is_leader: true,
                    is_reserved: false,
                    is_draining: false,
                    is_borrowed: false,
                    is_sidecar: false,
                    boundary_straddling: false,
                }));
                gen += tok_per_sec as i64;
            }
        };
        for round in 0..8 {
            let base = 1000.0 + round as f64 * 10.0;
            let _ = engine.tick(&mk_wl(base, 0));
            feed_win(&p_tp1.groups[0].signature, base, 1, 120);
            let _ = engine.tick(&mk_wl(base + 5.0, 0));
            feed_win(&p_tp2.groups[0].signature, base + 5.0, 2, 150);
        }
        let next_proposal = |start_ts: f64| {
            let mut ts = start_ts;
            while ts < start_ts + 120.0 {
                if let TickDecision::Proposed(act) = engine.tick(&mk_wl(ts, 4)).decision {
                    return (ts, act);
                }
                ts += 1.0;
            }
            panic!("expected proposal from {start_ts}");
        };
        let (ts1, act1) = next_proposal(1100.0);
        let admission = Arc::new(AdmissionQueue::from_config(&cfg.switcher).unwrap());
        let internal = Arc::new(InternalClient::new(None));
        let switcher = SwitchController::new(
            rt_base.specs.clone(),
            dir.path().to_path_buf(),
            cfg.switcher.clone(),
            BTreeMap::new(),
            internal,
            admission,
            Arc::new(EmptySwitchHost),
        );
        // Accept act1 cleanly (all standalone TP1 groups).
        apply_solver_decision(&switcher, &rt, TickDecision::Proposed(act1.clone()));
        assert!(switcher.has_active_solver_action());
        assert_eq!(
            engine.snapshot().last_action.as_ref().map(|a| a.id),
            Some(act1.id)
        );

        // Path 1: while switcher has active_solver_action, a new proposal rolls back to act1.
        let (ts2, act2) = next_proposal(ts1 + 40.0);
        apply_solver_decision(&switcher, &rt, TickDecision::Proposed(act2));
        assert_eq!(
            engine.snapshot().last_action.as_ref().map(|a| a.id),
            Some(act1.id),
            "active-action early return must restore prior non-None last_action"
        );

        // Path 2: accept_solver_action Err (stale manual_epoch) rolls back to act1.
        // Clear active_solver_action first so we hit the Err branch instead of the early return.
        switcher.set_solver_fallback_legacy(true);
        switcher.set_solver_fallback_legacy(false);
        assert!(!switcher.has_active_solver_action());
        switcher.set_manual_mode("tp1").unwrap();
        let (_ts3, act3) = next_proposal(ts2 + 40.0);
        apply_solver_decision(&switcher, &rt, TickDecision::Proposed(act3));
        assert!(!switcher.has_active_solver_action());
        assert_eq!(
            engine.snapshot().last_action.as_ref().map(|a| a.id),
            Some(act1.id),
            "accept_solver_action Err must restore prior non-None last_action"
        );
    }

    #[test]
    fn coherent_solver_drain_uses_one_meta_snapshot_and_queue_boundary() {
        let (_dir, rt, cfg) = test_solver_runtime(&["S1"], true);
        let sw_snap = clean_sw_snap(&["S1"]);
        let topo = RdmaTopologyStore::new(Vec::new());
        let r_snap = RouterSolverSnapshot {
            now_s: 11.0,
            active_generations: 0,
            backend_inflight: BTreeMap::new(),
            backend_healthy: BTreeMap::new(),
            sticky_sessions: vec![],
        };
        let mk_raw = |model: &str, build: &str, ts: f64| RawBackendPoll {
            backend_name: "S1".to_string(),
            ts,
            process_start_s: Some(100.0),
            prefill_tokens_total: Some(0.0),
            restarted: false,
            model: Some(model.to_string()),
            engine_build: Some(build.to_string()),
            chip: Some("M5 Ultra".to_string()),
            gpu_cores: Some(80),
            mem_total_gb: Some(256.0),
            sessions: vec![],
        };
        // Record initial Qwen3/v1 metadata and enqueue a Qwen3/v1 completion.
        let m1 = rt.record_backend_meta(&mk_raw("Qwen3", "v1", 9.0));
        let sig_v1 = backend_attribution(&rt, &sw_snap, &m1, "S1")
            .unwrap()
            .signature;
        let _ = rt.obs_tx.send(QueuedSolverObs {
            restart_gen: 0,
            obs: SolverObs::Completion(CompletionObs {
                ts: 10.0,
                instance_id: "S1".to_string(),
                tenure: 1,
                signature: sig_v1,
                prompt_tokens: 1000,
                cached_tokens: 0,
                prompt_tokens_incomplete: false,
                finish_ok: true,
                client_gone: false,
                ttft_ms: 100.0,
                fetch_ms: 0.0,
                admission_hold_ms: 0.0,
                ctx_tokens: 1000.0,
            }),
        });
        // Simulate a concurrent reload to ModelB/v2 and enqueueing its completion at the exact
        // instant `prepare_and_drain_solver_obs_with_meta_fn` snapshots metadata, then publish
        // ModelC/v3 live before returning m2 so any extra `rt.meta_snapshot()` call inside
        // `build_workload_snapshot_with_meta` leaks ModelC into `wl`.
        let wl = prepare_and_drain_solver_obs_with_meta_fn(
            &rt,
            &cfg,
            &topo,
            &r_snap,
            &sw_snap,
            Some(11.0),
            || {
                let m2 = rt.record_backend_meta(&mk_raw("ModelB", "v2", 10.5));
                let sig_v2 = backend_attribution(&rt, &sw_snap, &m2, "S1")
                    .unwrap()
                    .signature;
                let _ = rt.obs_tx.send(QueuedSolverObs {
                    restart_gen: 0,
                    obs: SolverObs::Completion(CompletionObs {
                        ts: 11.0,
                        instance_id: "S1".to_string(),
                        tenure: 1,
                        signature: sig_v2,
                        prompt_tokens: 1000,
                        cached_tokens: 0,
                        prompt_tokens_incomplete: false,
                        finish_ok: true,
                        client_gone: false,
                        ttft_ms: 100.0,
                        fetch_ms: 0.0,
                        admission_hold_ms: 0.0,
                        ctx_tokens: 1000.0,
                    }),
                });
                let _m3 = rt.record_backend_meta(&mk_raw("ModelC", "v3", 10.8));
                m2
            },
        );
        assert_eq!(
            wl.current_partition.groups[0].signature.model_id, "ModelB",
            "workload construction must reuse the single snapshotted meta_map, not re-read live ModelC"
        );
        let snap = rt.engine.snapshot();
        assert_eq!(snap.obs_ingested, 0, "stale Qwen3/v1 completion must not train live ModelB/v2 and new completion must wait");
        assert_eq!(
            snap.reject_counts.get(&ObsRejectReason::SignatureChanged).copied(),
            Some(1)
        );
        // Next tick sees live ModelC/v3, so the queued ModelB/v2 completion is rejected instead of training ModelC.
        let _wl2 = prepare_and_drain_solver_obs(&rt, &cfg, &topo, &r_snap, &sw_snap, Some(12.0));
        let snap2 = rt.engine.snapshot();
        assert_eq!(snap2.obs_ingested, 0);
        assert_eq!(
            snap2.reject_counts.get(&ObsRejectReason::SignatureChanged).copied(),
            Some(2)
        );
    }

    #[test]
    fn obs_matches_attribution_rejects_model_id_and_engine_build_mismatch() {
        let (_dir, rt, _cfg) = test_solver_runtime(&["S1"], true);
        let mut meta = BackendMetaCache::new();
        meta.insert(
            "S1".to_string(),
            BackendRuntimeMeta {
                model: Some("ModelA".to_string()),
                build: Some("v1".to_string()),
                ..Default::default()
            },
        );
        let sw_snap = clean_sw_snap(&["S1"]);
        let live = backend_attribution(&rt, &sw_snap, &meta, "S1").unwrap();
        let mk_obs = |sig: UnitSignature| {
            SolverObs::Poll(PollSample {
                ts: 1.0,
                instance_id: "S1".to_string(),
                tenure: live.tenure,
                signature: sig,
                process_start_s: None,
                prefill_tokens_total: None,
                c_dec: 0,
                c_pre: 0,
                ctx_mean: 0.0,
                sessions: Vec::new(),
                router_id_coverage_frac: 1.0,
                is_leader: true,
                is_reserved: false,
                is_draining: false,
                is_borrowed: false,
                is_sidecar: false,
                boundary_straddling: false,
            })
        };

        assert_eq!(
            obs_matches_attribution(&rt, &sw_snap, &meta, &mk_obs(live.signature.clone())),
            Ok(())
        );

        let mut wrong_model = live.signature.clone();
        wrong_model.model_id = "ModelB".to_string();
        assert_eq!(
            obs_matches_attribution(&rt, &sw_snap, &meta, &mk_obs(wrong_model)),
            Err(ObsRejectReason::SignatureChanged)
        );

        let mut wrong_build = live.signature.clone();
        wrong_build.engine_build = "v2".to_string();
        assert_eq!(
            obs_matches_attribution(&rt, &sw_snap, &meta, &mk_obs(wrong_build)),
            Err(ObsRejectReason::SignatureChanged)
        );

        let mut unknown_build = live.signature.clone();
        unknown_build.engine_build = "unknown:S1".to_string();
        assert_eq!(
            obs_matches_attribution(&rt, &sw_snap, &meta, &mk_obs(unknown_build)),
            Err(ObsRejectReason::SignatureChanged)
        );
    }
}
