//! Model-aware dual-engine sidecar pool (`sushi` primary <-> `mlx-serve` sidecar per box).
//!
//! Each Studio runs both engines on separate ports (`:1131x` primary `sushi`, `:1132x` headless
//! `mlx-serve`). Only ONE engine may hold GPU weights on a box at a time:
//! - Before routing a sidecar model to a Primary-owned box, `SidecarPool` drains Primary inflight
//!   and calls `POST <primary>/v1/unload-model` (fail-closed on 409/error).
//! - Before reclaiming a Sidecar-owned box back to Primary, `SidecarPool` confirms zero sidecar
//!   inflight and calls `POST <sidecar>/v1/unload-model` with `{"model": m, "if_idle": true}`
//!   for every configured sidecar model (fail-closed on 409/error).
//! - Multiple sidecar models (e.g., Qwen4 + Dust 9B) co-reside on an already-flipped Sidecar box
//!   so DS4.1 keeps the remaining Studios warm with zero ping-pong.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use http::Method;
use hyper::body::Bytes;
use serde_json::{json, Value};

use crate::router::{Router, CONNECT_S};
use crate::types::{unix_now_s, BackendSpec, ClusterApi, SidecarConfig};
use crate::util::{
    emit_structured_log, http_raw_request, join_all, parse_http_url, round_dp, HttpRawErr,
    HttpRawReq, HttpRawResp,
};

const UNLOAD_TIMEOUT: Duration = Duration::from_secs(20);
const MODELS_FETCH_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_ADMIN_BODY_BYTES: usize = 4 * 1024 * 1024;
const DRAIN_WAIT_MAX: Duration = Duration::from_secs(10);
const DRAIN_POLL: Duration = Duration::from_millis(100);
/// Maximum time to wait for Mover to RDMA-evacuate hot sticky KV sessions off a Primary box
/// BEFORE calling `POST /v1/unload-model` (so `sushi` still holds its model identity during offer).
const PRE_FLIP_EVAC_BUDGET: Duration = Duration::from_secs(8);
/// Sticky cache recency windows used to prefer flipping cold/empty Primary boxes first.
const FLIP_HOT_AGE_S: f64 = 300.0;
const FLIP_WARM_AGE_S: f64 = 1800.0;
/// Protect a Primary box holding a hot large session (>= 64K tokens used within 120s) from
/// automatic sidecar scale-out when an existing Sidecar box is already warm.
const SCALE_OUT_PROTECT_AGE_S: f64 = 120.0;
const SCALE_OUT_PROTECT_TOKENS: u64 = 64_000;
/// Scale out to a second Studio only when all existing Sidecar boxes have at least this many
/// concurrent sidecar requests AND an idle Primary box is free.
const SIDECAR_SCALE_OUT_INFLIGHT: u64 = 2;
/// Reclaim an idle Sidecar box back to Primary when all Primary boxes have at least this many
/// concurrent requests and the Sidecar box has been idle >= `idle_reclaim_s`.
const PRIMARY_PRESSURE_INFLIGHT: u64 = 2;

const RECONCILE_BACKOFF_S: f64 = 15.0;

enum UnloadErr {
    Definitive(String),
    Ambiguous(String),
}

impl UnloadErr {
    fn message(&self) -> &str {
        match self {
            Self::Definitive(m) | Self::Ambiguous(m) => m,
        }
    }
}

/// Which engine owns a box's GPU, including the in-between and unknown states.
///
/// `unload_sent` records that `POST /v1/unload-model` has been issued, so a cancelled switch can
/// tell "nothing happened yet, roll back" from "GPU state unknown, reconcile".
#[derive(Debug, Clone)]
enum BoxPhase {
    Primary {
        last_error: Option<String>,
    },
    SwitchingToSidecar {
        unload_sent: bool,
    },
    Sidecar {
        inflight: u64,
        last_activity: f64,
        loaded_models: HashSet<String>,
        last_error: Option<String>,
    },
    SwitchingToPrimary {
        unload_sent: bool,
    },
    NeedsReconcile {
        error: String,
        retry_at: f64,
        probing: bool,
    },
}

impl Default for BoxPhase {
    fn default() -> Self {
        Self::Primary { last_error: None }
    }
}

impl BoxPhase {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Primary { .. } => "primary",
            Self::SwitchingToSidecar { .. } => "switching_to_sidecar",
            Self::Sidecar { .. } => "sidecar",
            Self::SwitchingToPrimary { .. } => "switching_to_primary",
            Self::NeedsReconcile { .. } => "needs_reconcile",
        }
    }

    fn is_primary(&self) -> bool {
        matches!(self, Self::Primary { .. })
    }

    fn sidecar_inflight(&self) -> u64 {
        match self {
            Self::Sidecar { inflight, .. } => *inflight,
            _ => 0,
        }
    }

    fn set_error(&mut self, error: &str) {
        match self {
            Self::Primary { last_error } | Self::Sidecar { last_error, .. } => {
                *last_error = Some(error.to_string());
            }
            _ => {}
        }
    }

    fn mark_unload_sent(&mut self) {
        if let Self::SwitchingToSidecar { unload_sent } | Self::SwitchingToPrimary { unload_sent } =
            self
        {
            *unload_sent = true;
        }
    }

    fn unload_sent(&self) -> bool {
        matches!(
            self,
            Self::SwitchingToSidecar { unload_sent: true }
                | Self::SwitchingToPrimary { unload_sent: true }
        )
    }
}

struct BoxEntry {
    primary: BackendSpec,
    sidecar: BackendSpec,
    switch_lock: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct PoolState {
    boxes: BTreeMap<String, BoxPhase>,
    /// Sticky conversation key -> box name for sidecar models.
    sticky: HashMap<String, String>,
    /// Switch counters for telemetry.
    flips_to_sidecar: u64,
    flips_to_primary: u64,
    flip_failures: u64,
}

/// RAII guard holding one in-flight sidecar request slot on a box.
pub struct SidecarInflightGuard {
    pool: Arc<SidecarPool>,
    backend_name: String,
    model: String,
    sticky_key: Option<String>,
    succeeded: bool,
}

impl SidecarInflightGuard {
    /// Record that the upstream sidecar request returned 2xx so we remember the model as warm
    /// and bind sticky affinity for follow-up turns.
    pub fn mark_succeeded(&mut self) {
        self.succeeded = true;
    }
}

impl Drop for SidecarInflightGuard {
    fn drop(&mut self) {
        let now = unix_now_s();
        let mut st = self.pool.lock();
        if let Some(BoxPhase::Sidecar {
            inflight,
            last_activity,
            loaded_models,
            ..
        }) = st.boxes.get_mut(&self.backend_name)
        {
            *inflight = inflight.saturating_sub(1);
            *last_activity = now;
            if self.succeeded {
                loaded_models.insert(self.model.clone());
            }
        }
        if let (true, Some(k)) = (self.succeeded, &self.sticky_key) {
            if st.sticky.len() >= 4096 {
                st.sticky.clear();
            }
            st.sticky.insert(k.clone(), self.backend_name.clone());
        }
    }
}

/// RAII ownership of a box's `Switching*` phase. Dropping it uncommitted (client disconnect,
/// cancelled future) can never leave the box wedged in `Switching*`: it restores the prior phase
/// if no unload was sent yet, otherwise marks the box `NeedsReconcile` (GPU state unknown).
struct SwitchGuard<'a> {
    pool: &'a SidecarPool,
    backend_name: &'a str,
    /// `None` once the switch has been resolved.
    prior: Option<BoxPhase>,
}

impl<'a> SwitchGuard<'a> {
    fn enter(
        pool: &'a SidecarPool,
        backend_name: &'a str,
        slot: &mut BoxPhase,
        switching: BoxPhase,
    ) -> Self {
        Self {
            pool,
            backend_name,
            prior: Some(std::mem::replace(slot, switching)),
        }
    }

    /// Call immediately before issuing the first `/v1/unload-model`.
    fn mark_unload_sent(&self) {
        if let Some(bs) = self.pool.lock().boxes.get_mut(self.backend_name) {
            bs.mark_unload_sent();
        }
    }

    /// Fail-closed refusal on a definitive pre-execution error: restore the prior phase, record
    /// `error`, count the failure.
    fn fail(mut self, error: &str) {
        let pool = self.pool;
        let mut st = pool.lock();
        if let (Some(bs), Some(mut prior)) = (st.boxes.get_mut(self.backend_name), self.prior.take())
        {
            prior.set_error(error);
            *bs = prior;
        }
        st.flip_failures += 1;
    }

    /// Ambiguous post-send failure after `mark_unload_sent()`: move to `NeedsReconcile` rather
    /// than restoring `Primary`/`Sidecar` with unknown GPU residency.
    fn fail_uncertain(mut self, error: &str) {
        self.prior = None;
        let pool = self.pool;
        let mut st = pool.lock();
        if let Some(bs) = st.boxes.get_mut(self.backend_name) {
            *bs = BoxPhase::NeedsReconcile {
                error: error.to_string(),
                retry_at: unix_now_s() + RECONCILE_BACKOFF_S,
                probing: false,
            };
        }
        st.flip_failures += 1;
    }

    fn commit(mut self, next: BoxPhase, update: impl FnOnce(&mut PoolState)) {
        self.prior = None;
        let pool = self.pool;
        let mut st = pool.lock();
        if let Some(bs) = st.boxes.get_mut(self.backend_name) {
            *bs = next;
        }
        update(&mut st);
    }
}

impl Drop for SwitchGuard<'_> {
    fn drop(&mut self) {
        let Some(prior) = self.prior.take() else {
            return;
        };
        let mut st = self
            .pool
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(bs) = st.boxes.get_mut(self.backend_name) else {
            return;
        };
        let unload_sent = bs.unload_sent();
        *bs = if unload_sent {
            BoxPhase::NeedsReconcile {
                error: "switch cancelled after unload was sent".to_string(),
                retry_at: unix_now_s() + RECONCILE_BACKOFF_S,
                probing: false,
            }
        } else {
            prior
        };
        emit_structured_log(&json!({
            "event": "sidecar_switch_cancelled",
            "backend": self.backend_name,
            "owner": bs.as_str(),
        }));
    }
}

pub struct SidecarPool {
    cfg: SidecarConfig,
    api_key: Option<String>,
    /// Canonical lowercase match set for fast sidecar model checks.
    model_match: HashSet<String>,
    /// Ordered backend names (same order as `cfg.backends` in router config).
    order: Vec<String>,
    entries: BTreeMap<String, BoxEntry>,
    state: Mutex<PoolState>,
}

impl SidecarPool {
    pub fn new(
        cfg: SidecarConfig,
        primary_specs: &[BackendSpec],
        api_key: Option<String>,
    ) -> Result<Arc<Self>, String> {
        let mut entries = BTreeMap::new();
        let mut boxes = BTreeMap::new();
        let mut order = Vec::new();

        for spec in primary_specs {
            let Some(raw_url) = cfg.backends.get(&spec.name) else {
                continue;
            };
            let parsed = parse_http_url(raw_url)?;
            let sidecar = BackendSpec {
                url: raw_url.clone(),
                scheme: parsed.scheme,
                host: parsed.host,
                port: parsed.port,
                ..spec.clone()
            };
            let entry = BoxEntry {
                primary: spec.clone(),
                sidecar,
                switch_lock: tokio::sync::Mutex::new(()),
            };
            entries.insert(spec.name.clone(), entry);
            boxes.insert(spec.name.clone(), BoxPhase::default());
            order.push(spec.name.clone());
        }

        let model_match = cfg
            .models
            .iter()
            .map(|m| m.trim().to_ascii_lowercase())
            .filter(|m| !m.is_empty())
            .flat_map(|m| {
                let tail = m.rsplit_once('/').map(|(_, tail)| tail.to_string());
                std::iter::once(m).chain(tail.filter(|t| !t.is_empty()))
            })
            .collect();

        Ok(Arc::new(Self {
            cfg,
            api_key,
            model_match,
            order,
            entries,
            state: Mutex::new(PoolState {
                boxes,
                ..PoolState::default()
            }),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().expect("sidecar pool lock poisoned")
    }

    fn ordered_entries(&self) -> impl Iterator<Item = (&String, &BoxEntry)> {
        self.order
            .iter()
            .filter_map(|n| Some((n, self.entries.get(n)?)))
    }

    fn entry(&self, backend_name: &str) -> Result<&BoxEntry, String> {
        self.entries
            .get(backend_name)
            .ok_or_else(|| format!("no sidecar configured for {backend_name}"))
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled && !self.entries.is_empty() && !self.model_match.is_empty()
    }

    /// Configured primary model ID, if non-empty.
    pub fn primary_model(&self) -> Option<&str> {
        Some(self.cfg.primary_model.trim()).filter(|m| !m.is_empty())
    }

    /// Probe every configured sidecar's `/v1/models` on router startup so a router restart
    /// preserves live ownership of any box whose sidecar already has models loaded in GPU memory.
    pub async fn reconcile_on_startup(&self) {
        if !self.enabled() {
            return;
        }
        let auth = bearer(self.api_key.as_deref());
        let auth = auth.as_deref();
        let probes = self.ordered_entries().map(|(name, entry)| async move {
            (name, fetch_models(&entry.sidecar, auth).await)
        });
        for (name, models) in join_all(probes).await {
            let Some(models) = models else {
                continue;
            };
            let Some(loaded) = parse_loaded_model_ids(&models) else {
                let msg = format!("startup probe for {name} returned malformed /v1/models");
                if let Some(bs) = self.lock().boxes.get_mut(name) {
                    *bs = BoxPhase::NeedsReconcile {
                        error: msg.clone(),
                        retry_at: unix_now_s() + RECONCILE_BACKOFF_S,
                        probing: false,
                    };
                }
                emit_structured_log(&json!({
                    "event": "sidecar_reconcile_malformed",
                    "backend": name,
                    "owner": "needs_reconcile",
                    "error": msg,
                }));
                continue;
            };
            if loaded.is_empty() {
                continue;
            }
            self.apply_probe(name, &loaded);
            emit_structured_log(&json!({
                "event": "sidecar_reconcile",
                "backend": name,
                "owner": "sidecar",
                "loaded_models": loaded,
            }));
        }
    }

    /// Fold a validated sidecar `/v1/models` probe into a `Primary` or `NeedsReconcile` box:
    /// resident sidecar models mean the sidecar owns the GPU; an empty sidecar means Primary may
    /// have it.
    fn apply_probe(&self, backend_name: &str, loaded: &[String]) {
        let mut st = self.lock();
        let Some(bs) = st.boxes.get_mut(backend_name) else {
            return;
        };
        match (&*bs, loaded.is_empty()) {
            (BoxPhase::Primary { .. } | BoxPhase::NeedsReconcile { .. }, false) => {
                *bs = BoxPhase::Sidecar {
                    inflight: 0,
                    last_activity: unix_now_s(),
                    loaded_models: loaded.iter().cloned().collect(),
                    last_error: None,
                };
            }
            (BoxPhase::NeedsReconcile { error, .. }, true) => {
                *bs = BoxPhase::Primary {
                    last_error: Some(error.clone()),
                };
            }
            _ => {}
        }
    }

    fn note_reconcile_failed(&self, backend_name: &str, error: &str) {
        let mut st = self.lock();
        if let Some(BoxPhase::NeedsReconcile {
            error: e,
            retry_at,
            probing,
        }) = st.boxes.get_mut(backend_name)
        {
            *e = error.to_string();
            *retry_at = unix_now_s() + RECONCILE_BACKOFF_S;
            *probing = false;
        }
    }

    /// Resolve a `NeedsReconcile` box by probing its sidecar. Call under the box's switch lock.
    async fn reconcile_if_needed(&self, backend_name: &str, entry: &BoxEntry) -> Result<(), String> {
        let needs = matches!(
            self.lock().boxes.get(backend_name),
            Some(BoxPhase::NeedsReconcile { .. })
        );
        if !needs {
            return Ok(());
        }
        let auth = bearer(self.api_key.as_deref());
        let Some(models) = fetch_models(&entry.sidecar, auth.as_deref()).await else {
            let msg = format!("box {backend_name} needs reconcile: sidecar unreachable");
            self.note_reconcile_failed(backend_name, &msg);
            return Err(msg);
        };
        let Some(loaded) = parse_loaded_model_ids(&models) else {
            let msg = format!("box {backend_name} needs reconcile: malformed /v1/models response");
            self.note_reconcile_failed(backend_name, &msg);
            return Err(msg);
        };
        self.apply_probe(backend_name, &loaded);
        Ok(())
    }

    /// Kick off background probes for any `NeedsReconcile` boxes whose backoff elapsed.
    fn spawn_due_reconciles(self: &Arc<Self>) {
        let now = unix_now_s();
        let due: Vec<String> = {
            let mut st = self.lock();
            let mut out = Vec::new();
            for (name, bs) in &mut st.boxes {
                if let BoxPhase::NeedsReconcile {
                    retry_at, probing, ..
                } = bs
                {
                    if !*probing && now >= *retry_at {
                        *probing = true;
                        out.push(name.clone());
                    }
                }
            }
            out
        };
        for name in due {
            let pool = Arc::clone(self);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Ok(entry) = pool.entry(&name) {
                        let _switch_lock = entry.switch_lock.lock().await;
                        let _ = pool.reconcile_if_needed(&name, entry).await;
                    }
                });
            } else {
                self.note_reconcile_failed(&name, "no runtime for reconcile");
            }
        }
    }

    /// True if `model` should be served by the `mlx-serve` sidecar pool rather than primary `sushi`.
    pub fn is_sidecar_model(&self, model: &str) -> bool {
        if !self.enabled() {
            return false;
        }
        let lower = model.trim().to_ascii_lowercase();
        self.model_match.contains(&lower)
            || lower
                .rsplit_once('/')
                .is_some_and(|(_, tail)| self.model_match.contains(tail))
    }

    /// True whenever a box is currently owned by the sidecar or mid-switch (must be barred from
    /// Primary DS4.1 routing, SwitchController TP2/TP4 formation, and Mover).
    pub fn is_sidecar_owned(&self, backend_name: &str) -> bool {
        self.lock()
            .boxes
            .get(backend_name)
            .is_some_and(|bs| !bs.is_primary())
    }

    /// All backend names currently unavailable to Primary DS4.1 because they are sidecar-owned or switching.
    pub fn barred_for_primary(&self) -> Vec<String> {
        self.lock()
            .boxes
            .iter()
            .filter(|(_, bs)| !bs.is_primary())
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Acquire a ready Sidecar backend for `model`, flipping an idle Primary box atomically
    /// (`POST /v1/unload-model` on Primary) if no Sidecar box is warm/available.
    pub async fn acquire_for_sidecar(
        self: &Arc<Self>,
        router: &Router,
        cluster: &dyn ClusterApi,
        model: &str,
        sticky_key: Option<&str>,
        pin_group: Option<&str>,
    ) -> Result<(BackendSpec, SidecarInflightGuard), String> {
        if let Some(pg) = pin_group {
            if !self.entries.contains_key(pg) {
                return Err(format!("sidecar not configured on pinned group {pg}"));
            }
            if cluster.is_drained(pg) || cluster.sleeping_backends().iter().any(|s| s == pg) {
                return Err(format!("pinned sidecar backend {pg} is drained or sleeping"));
            }
            return self
                .acquire_specific_sidecar(router, cluster, pg, model, sticky_key)
                .await;
        }

        // Also kick off background probes for due NeedsReconcile boxes under sidecar-only traffic.
        self.spawn_due_reconciles();

        // Fast path: check already-Sidecar boxes without acquiring any switch lock.
        if let Some(warm) = self.try_pick_warm_sidecar(model, sticky_key, false) {
            return Ok(warm);
        }

        // Scale-out guard: exclude sleeping/drained boxes from the awake Primary floor so a
        // sidecar request never evicts DS4.1 from the sole awake box while workers sleep.
        let (mut allow_scale_out, mut has_non_primary, sleeping_workers) =
            self.scale_out_state(cluster);
        if !allow_scale_out && !has_non_primary && !sleeping_workers.is_empty() {
            // Wake one sleeping sidecar-capable worker (prefer highest index) rather than
            // evicting Primary from the last awake box.
            if let Some(target) = self
                .order
                .iter()
                .rev()
                .find(|name| sleeping_workers.contains(*name))
                .cloned()
            {
                let _ = cluster.control_sleep("wake", Some(&target), true).await;
                // Wait briefly for SwitchController to poll and admit the woken worker so
                // rank_primary_candidates_for_flip can select it instead of failing.
                for _ in 0..10 {
                    if !cluster.is_drained(&target) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                (allow_scale_out, has_non_primary, _) = self.scale_out_state(cluster);
            }
        }

        // Need to flip an idle Primary box (either 0 non-Primary boxes exist, or all Sidecar boxes
        // have >= SIDECAR_SCALE_OUT_INFLIGHT concurrent requests and Primary headroom allows scale-out).
        let candidates = if allow_scale_out {
            self.rank_primary_candidates_for_flip(router, cluster, has_non_primary)
        } else {
            Vec::new()
        };
        let mut last_err: Option<String> = None;
        for name in candidates {
            // Re-check the Primary floor before each candidate so ambiguous failures stop at
            // `min_primary_keep` instead of barring the entire cluster.
            if !self.scale_out_state(cluster).0 {
                break;
            }
            match self
                .acquire_specific_sidecar(router, cluster, &name, model, sticky_key)
                .await
            {
                Ok(res) => return Ok(res),
                Err(e) => last_err = Some(e),
            }
        }

        // Fallback: if no Primary box could flip (all DS4.1 boxes busy), reuse the least-loaded
        // existing Sidecar box even if above the scale-out threshold.
        self.try_pick_warm_sidecar(model, sticky_key, true)
            .ok_or_else(|| {
                last_err.unwrap_or_else(|| "no idle box available to load sidecar model".to_string())
            })
    }

    fn collect_drained_and_sleeping(
        &self,
        cluster: &dyn ClusterApi,
    ) -> (HashSet<String>, Vec<String>) {
        // Query cluster state strictly BEFORE acquiring `self.lock()` to prevent AB-BA deadlock
        // with SwitchController (which acquires SwitchController::lock -> SidecarPool::lock).
        let sleeping = cluster.sleeping_backends();
        let mut drained: HashSet<String> = sleeping.iter().cloned().collect();
        for name in &self.order {
            if !drained.contains(name) && cluster.is_drained(name) {
                drained.insert(name.clone());
            }
        }
        (drained, sleeping)
    }

    fn scale_out_state(&self, cluster: &dyn ClusterApi) -> (bool, bool, Vec<String>) {
        let (drained, sleeping) = self.collect_drained_and_sleeping(cluster);
        let has_wide_group = self
            .order
            .iter()
            .any(|name| !drained.contains(name) && cluster.serving_width(name) > 1);
        let st = self.lock();
        let non_primary_count = st.boxes.values().filter(|p| !p.is_primary()).count();
        let awake_primary_count = st
            .boxes
            .iter()
            .filter(|(name, p)| p.is_primary() && !drained.contains(*name))
            .count();
        let total_awake_boxes = self
            .order
            .iter()
            .filter(|name| !drained.contains(*name))
            .count();
        let min_primary_keep = if self.order.len() <= 1 || (total_awake_boxes <= 1 && has_wide_group)
        {
            0
        } else if total_awake_boxes <= 1 {
            // Never evict Primary from the sole awake standalone box in a multi-box cluster
            // (including the brief post-wake window before SwitchController polls and admits
            // a woken worker). Formed wide TP groups (TP2 on 2 boxes, TP4 on 4) have
            // `serving_width > 1` so flipping the leader still releases the group.
            1
        } else {
            total_awake_boxes.div_ceil(2)
        };
        (
            awake_primary_count > min_primary_keep,
            non_primary_count > 0,
            sleeping,
        )
    }

    /// Ensure at least one Primary box is available for a DS4.1 request:
    /// - If `pin_group` targets a Sidecar box, reclaim that exact box (if idle).
    /// - If ALL boxes are currently Sidecar-owned, reclaim the LRU idle Sidecar box.
    /// - If all Primary boxes are under pressure (>= PRIMARY_PRESSURE_INFLIGHT) and a Sidecar box
    ///   has been idle >= `idle_reclaim_s`, reclaim that idle Sidecar box.
    pub async fn ensure_primary_available(
        self: &Arc<Self>,
        router: &Router,
        pin_group: Option<&str>,
    ) -> Result<(), String> {
        if !self.enabled() {
            return Ok(());
        }

        if let Some(pg) = pin_group {
            if self.is_sidecar_owned(pg) {
                return self.reclaim_box_to_primary(pg).await;
            }
            return Ok(());
        }

        // Kick off non-blocking background probes for due NeedsReconcile boxes without stalling
        // healthy Primary traffic or starving reclaim of idle Sidecar boxes.
        self.spawn_due_reconciles();

        if let Some(name) = self.reclaim_candidate(router) {
            let _ = self.reclaim_box_to_primary(&name).await;
        }
        Ok(())
    }

    fn reclaim_candidate(&self, router: &Router) -> Option<String> {
        let now = unix_now_s();
        let st = self.lock();
        let inflight: Vec<u64> = st
            .boxes
            .iter()
            .filter(|(_, bs)| bs.is_primary())
            .map(|(name, _)| router.inflight_of(std::slice::from_ref(name)))
            .collect();
        let need_reclaim = inflight.is_empty()
            || inflight.iter().any(|&n| n >= PRIMARY_PRESSURE_INFLIGHT)
            || inflight.iter().fold(0_u64, |sum, &n| sum.saturating_add(n)) >= inflight.len() as u64;
        if !need_reclaim {
            return None;
        }
        let require_idle_window = !inflight.is_empty();
        st.boxes
            .iter()
            .filter_map(|(name, bs)| match bs {
                BoxPhase::Sidecar {
                    inflight: 0,
                    last_activity,
                    ..
                } => Some((name, *last_activity)),
                _ => None,
            })
            .filter(|(_, last)| !require_idle_window || (now - last) >= self.cfg.idle_reclaim_s)
            .min_by(|(_, a), (_, b)| a.total_cmp(b))
            .map(|(name, _)| name.clone())
    }

    fn guard(
        self: &Arc<Self>,
        backend_name: &str,
        model: &str,
        sticky_key: Option<&str>,
    ) -> SidecarInflightGuard {
        SidecarInflightGuard {
            pool: Arc::clone(self),
            backend_name: backend_name.to_string(),
            model: model.to_string(),
            sticky_key: sticky_key.map(String::from),
            succeeded: false,
        }
    }

    fn try_pick_warm_sidecar(
        self: &Arc<Self>,
        model: &str,
        sticky_key: Option<&str>,
        allow_overloaded: bool,
    ) -> Option<(BackendSpec, SidecarInflightGuard)> {
        let now = unix_now_s();
        let mut st = self.lock();
        let sticky_box = sticky_key.and_then(|k| st.sticky.get(k));

        // Prefer a box that already has the model, then the sticky box, then the least loaded.
        let (_, chosen) = self
            .order
            .iter()
            .enumerate()
            .filter_map(|(idx, name)| {
                let BoxPhase::Sidecar {
                    inflight,
                    loaded_models,
                    ..
                } = st.boxes.get(name)?
                else {
                    return None;
                };
                if !allow_overloaded && *inflight >= SIDECAR_SCALE_OUT_INFLIGHT {
                    return None;
                }
                let rank = (
                    !loaded_models.contains(model),
                    sticky_box != Some(name),
                    *inflight,
                    idx,
                );
                Some((rank, name))
            })
            .min()?;
        let spec = self.entries.get(chosen)?.sidecar.clone();
        if let Some(BoxPhase::Sidecar {
            inflight,
            last_activity,
            ..
        }) = st.boxes.get_mut(chosen)
        {
            *inflight += 1;
            *last_activity = now;
        }
        drop(st);
        Some((spec, self.guard(chosen, model, sticky_key)))
    }

    fn rank_primary_candidates_for_flip(
        &self,
        router: &Router,
        cluster: &dyn ClusterApi,
        protect_hot_sessions: bool,
    ) -> Vec<String> {
        let report = router.report(cluster);
        let groups = report.get("groups").and_then(|v| v.as_object());
        let sticky_table = router.sticky_table_snapshot();
        let (_, key_meta) = router.key_meta_snapshot();
        let now = unix_now_s();

        // Sticky KV tokens per Primary box touched within the [protect, hot, warm] windows.
        let mut cached: HashMap<String, [u64; 3]> = HashMap::new();
        for (k, home) in sticky_table {
            let Some(m) = key_meta.get(&k) else {
                continue;
            };
            let age = (now - m.last).max(0.0);
            let windows = [SCALE_OUT_PROTECT_AGE_S, FLIP_HOT_AGE_S, FLIP_WARM_AGE_S];
            for (total, window) in cached.entry(home).or_default().iter_mut().zip(windows) {
                if age <= window {
                    *total += m.tokens.unwrap_or(1);
                }
            }
        }

        // Query cluster/router outside `self.lock()` so `is_drained` (which takes SwitchController's
        // lock) never nests inside SidecarPool's lock.
        let (drained, _) = self.collect_drained_and_sleeping(cluster);
        let inflight_by_box: HashMap<&str, u64> = self
            .order
            .iter()
            .map(|name| (name.as_str(), router.inflight_of(std::slice::from_ref(name))))
            .collect();

        let st = self.lock();

        // Prefer zero-inflight healthy Primary boxes with the least hot/warm cached KV tokens,
        // breaking ties by higher-numbered Studio first (S4 > S3 > S2 > S1) so S1 (cluster leader)
        // stays on DS4.1 longest.
        let mut ranked: Vec<_> = self
            .order
            .iter()
            .enumerate()
            .filter_map(|(idx, name)| {
                let down = groups
                    .and_then(|g| g.get(name))
                    .and_then(|b| b.get("down"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !st.boxes.get(name)?.is_primary()
                    || drained.contains(name)
                    || down
                    || inflight_by_box.get(name.as_str()).copied().unwrap_or(0) > 0
                {
                    return None;
                }
                let [recent_hot, hot, warm] = cached.get(name).copied().unwrap_or_default();
                if protect_hot_sessions && recent_hot >= SCALE_OUT_PROTECT_TOKENS {
                    return None;
                }
                Some(((hot, warm, std::cmp::Reverse(idx)), name.clone()))
            })
            .collect();
        ranked.sort_by_key(|(rank, _)| *rank);
        ranked.into_iter().map(|(_, name)| name).collect()
    }

    async fn acquire_specific_sidecar(
        self: &Arc<Self>,
        router: &Router,
        cluster: &dyn ClusterApi,
        backend_name: &str,
        model: &str,
        sticky_key: Option<&str>,
    ) -> Result<(BackendSpec, SidecarInflightGuard), String> {
        let entry = self.entry(backend_name)?;
        let _switch_lock = entry.switch_lock.lock().await;
        self.reconcile_if_needed(backend_name, entry).await?;

        // Re-check under the per-box switch lock.
        let flip = {
            let mut st = self.lock();
            let bs = st
                .boxes
                .get_mut(backend_name)
                .ok_or_else(|| format!("missing sidecar state for {backend_name}"))?;
            match bs {
                BoxPhase::Sidecar {
                    inflight,
                    last_activity,
                    ..
                } => {
                    *inflight += 1;
                    *last_activity = unix_now_s();
                    None
                }
                BoxPhase::Primary { .. } => Some(SwitchGuard::enter(
                    self,
                    backend_name,
                    bs,
                    BoxPhase::SwitchingToSidecar { unload_sent: false },
                )),
                BoxPhase::SwitchingToSidecar { .. } | BoxPhase::SwitchingToPrimary { .. } => {
                    return Err(format!("box {backend_name} is mid-switch"));
                }
                BoxPhase::NeedsReconcile { .. } => {
                    return Err(format!("box {backend_name} needs reconcile"));
                }
            }
        };

        if let Some(switch) = flip {
            self.flip_to_sidecar(router, cluster, switch, &entry.primary, model)
                .await?;
        }
        Ok((
            entry.sidecar.clone(),
            self.guard(backend_name, model, sticky_key),
        ))
    }

    /// Drain, evacuate and unload a box in `SwitchingToSidecar`, claiming one inflight slot.
    async fn flip_to_sidecar(
        &self,
        router: &Router,
        cluster: &dyn ClusterApi,
        switch: SwitchGuard<'_>,
        primary: &BackendSpec,
        model: &str,
    ) -> Result<(), String> {
        let backend_name = primary.name.as_str();
        // Wait briefly for any in-flight DS4.1 request on this box to finish.
        let deadline = tokio::time::Instant::now() + DRAIN_WAIT_MAX;
        while router.inflight_of(&[backend_name.to_string()]) > 0 {
            if tokio::time::Instant::now() >= deadline {
                switch.fail("primary busy during drain");
                return Err(format!("box {backend_name} primary remained busy"));
            }
            tokio::time::sleep(DRAIN_POLL).await;
        }

        // Evacuate active sticky KV sessions off this box WHILE primary `sushi` still holds its
        // loaded model identity (otherwise `POST /v1/cache/rdma/offer` returns 409 IdentityPending
        // once `/v1/unload-model` begins).
        let evacuated = cluster
            .evacuate_backend(backend_name, PRE_FLIP_EVAC_BUDGET)
            .await;
        if evacuated > 0 {
            emit_structured_log(&json!({
                "event": "sidecar_pre_flip_evacuated",
                "backend": backend_name,
                "moved": evacuated,
            }));
        }

        // Fail-closed: unload Primary DS4.1 model BEFORE allowing Sidecar to touch GPU RAM.
        let body = json!({ "model": self.cfg.primary_model });
        switch.mark_unload_sent();
        if let Err(err) = self.unload(primary, "primary unload", &body).await {
            let msg = err.message().to_string();
            match err {
                UnloadErr::Definitive(_) => switch.fail(&msg),
                UnloadErr::Ambiguous(_) => switch.fail_uncertain(&msg),
            }
            emit_structured_log(&json!({
                "event": "sidecar_flip_failed",
                "backend": backend_name,
                "target": "sidecar",
                "error": msg,
            }));
            return Err(msg);
        }

        switch.commit(
            BoxPhase::Sidecar {
                inflight: 1,
                last_activity: unix_now_s(),
                loaded_models: HashSet::new(),
                last_error: None,
            },
            |st| st.flips_to_sidecar += 1,
        );
        emit_structured_log(&json!({
            "event": "sidecar_flip",
            "backend": backend_name,
            "from": "primary",
            "to": "sidecar",
            "model": model,
        }));
        Ok(())
    }

    /// `POST /v1/unload-model`; anything but 2xx or 404 is a refusal.
    async fn unload(&self, spec: &BackendSpec, what: &str, body: &Value) -> Result<(), UnloadErr> {
        let auth = bearer(self.api_key.as_deref());
        let response = admin_request_raw(
            spec,
            "/v1/unload-model",
            auth.as_deref(),
            Some(body),
            UNLOAD_TIMEOUT,
        )
        .await
        .map_err(|e| {
            let msg = format!("{what} failed: {e}");
            match e {
                HttpRawErr::Connect(_) | HttpRawErr::ConnectTimeout | HttpRawErr::Build(_) => {
                    UnloadErr::Definitive(msg)
                }
                HttpRawErr::Timeout
                | HttpRawErr::Tls(_)
                | HttpRawErr::Handshake(_)
                | HttpRawErr::Send(_)
                | HttpRawErr::Body(_) => UnloadErr::Ambiguous(msg),
            }
        })?;
        match response.status {
            200..=299 | 404 => Ok(()),
            status => Err(UnloadErr::Definitive(format!(
                "{what} returned {status}: {}",
                String::from_utf8_lossy(&response.body)
            ))),
        }
    }

    pub async fn reclaim_box_to_primary(&self, backend_name: &str) -> Result<(), String> {
        let entry = self.entry(backend_name)?;
        let _switch_lock = entry.switch_lock.lock().await;
        self.reconcile_if_needed(backend_name, entry).await?;

        let switch = {
            let mut st = self.lock();
            let bs = st
                .boxes
                .get_mut(backend_name)
                .ok_or_else(|| format!("missing sidecar state for {backend_name}"))?;
            match bs {
                BoxPhase::Primary { .. } => return Ok(()),
                BoxPhase::Sidecar { inflight, .. } if *inflight > 0 => {
                    return Err(format!("box {backend_name} sidecar busy"));
                }
                BoxPhase::Sidecar { .. } => {}
                BoxPhase::SwitchingToSidecar { .. } | BoxPhase::SwitchingToPrimary { .. } => {
                    return Err(format!("box {backend_name} mid-switch"));
                }
                BoxPhase::NeedsReconcile { .. } => {
                    return Err(format!("box {backend_name} needs reconcile"));
                }
            }
            SwitchGuard::enter(
                self,
                backend_name,
                bs,
                BoxPhase::SwitchingToPrimary { unload_sent: false },
            )
        };

        // Unload every configured sidecar model with if_idle: true before giving GPU back to Primary.
        switch.mark_unload_sent();
        for model in &self.cfg.models {
            let body = json!({ "model": model, "if_idle": true });
            let what = format!("sidecar unload {model}");
            if let Err(err) = self.unload(&entry.sidecar, &what, &body).await {
                let msg = err.message().to_string();
                match err {
                    UnloadErr::Definitive(_) => switch.fail(&msg),
                    UnloadErr::Ambiguous(_) => switch.fail_uncertain(&msg),
                }
                return Err(msg);
            }
        }

        switch.commit(BoxPhase::default(), |st| {
            st.sticky.retain(|_, b| b != backend_name);
            st.flips_to_primary += 1;
        });
        emit_structured_log(&json!({
            "event": "sidecar_flip",
            "backend": backend_name,
            "from": "sidecar",
            "to": "primary",
        }));
        Ok(())
    }

    /// The first `/v1/models` document any box's `engine` answers, in configured order.
    async fn first_models(
        &self,
        engine: fn(&BoxEntry) -> &BackendSpec,
        auth: Option<&str>,
    ) -> Option<Value> {
        for (_, entry) in self.ordered_entries() {
            if let Some(models) = fetch_models(engine(entry), auth).await {
                return Some(models);
            }
        }
        None
    }

    /// Merge `/v1/models` from one healthy Primary and one healthy Sidecar, deduplicated by `id`.
    pub async fn merged_models_json(&self, auth_header: Option<&str>) -> Option<Value> {
        if !self.enabled() {
            return None;
        }
        let auth = auth_header
            .map(String::from)
            .or_else(|| bearer(self.api_key.as_deref()));
        let primary = self.first_models(|e| &e.primary, auth.as_deref()).await;
        let sidecar = self.first_models(|e| &e.sidecar, auth.as_deref()).await;

        let mut seen: HashSet<String> = HashSet::new();
        let merged: Vec<Value> = [primary, sidecar]
            .iter()
            .flatten()
            .filter_map(|source| source.get("data")?.as_array())
            .flatten()
            .filter(|item| {
                item.get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| seen.insert(id.to_string()))
            })
            .cloned()
            .collect();
        (!merged.is_empty()).then(|| json!({ "object": "list", "data": merged }))
    }

    /// Live status snapshot for `/router.json`.
    pub fn report(&self) -> Value {
        let now = unix_now_s();
        let st = self.lock();
        let boxes: serde_json::Map<String, Value> = self
            .order
            .iter()
            .filter_map(|name| {
                let phase = st.boxes.get(name)?;
                let (loaded, idle_s, last_error) = match phase {
                    BoxPhase::Sidecar {
                        inflight,
                        last_activity,
                        loaded_models,
                        last_error,
                    } => {
                        let mut loaded: Vec<&String> = loaded_models.iter().collect();
                        loaded.sort();
                        let idle_s = (*inflight == 0)
                            .then(|| round_dp((now - last_activity).max(0.0), 1));
                        (loaded, idle_s, last_error.as_deref())
                    }
                    BoxPhase::Primary { last_error } => (Vec::new(), None, last_error.as_deref()),
                    BoxPhase::NeedsReconcile { error, .. } => {
                        (Vec::new(), None, Some(error.as_str()))
                    }
                    BoxPhase::SwitchingToSidecar { .. } | BoxPhase::SwitchingToPrimary { .. } => {
                        (Vec::new(), None, None)
                    }
                };
                let report = json!({
                    "owner": phase.as_str(),
                    "sidecar_inflight": phase.sidecar_inflight(),
                    "loaded_models": loaded,
                    "idle_s": idle_s,
                    "last_error": last_error,
                });
                Some((name.clone(), report))
            })
            .collect();
        json!({
            "enabled": self.enabled(),
            "models": self.cfg.models,
            "primary_model": self.cfg.primary_model,
            "idle_reclaim_s": self.cfg.idle_reclaim_s,
            "flips_to_sidecar": st.flips_to_sidecar,
            "flips_to_primary": st.flips_to_primary,
            "flip_failures": st.flip_failures,
            "boxes": boxes,
        })
    }
}

fn bearer(api_key: Option<&str>) -> Option<String> {
    api_key.map(|key| format!("Bearer {key}"))
}

fn parse_loaded_model_ids(models: &Value) -> Option<Vec<String>> {
    let data = models.get("data")?.as_array()?;
    let mut loaded = Vec::new();
    for item in data {
        let obj = item.as_object()?;
        let id = obj.get("id")?.as_str()?;
        let is_loaded = match obj.get("loaded") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return None,
        };
        let bytes = match obj.get("bytes_resident") {
            None | Some(Value::Null) => 0,
            Some(v) => v.as_u64()?,
        };
        if is_loaded || bytes > 0 {
            loaded.push(id.to_string());
        }
    }
    Some(loaded)
}

async fn fetch_models(spec: &BackendSpec, auth: Option<&str>) -> Option<Value> {
    let response = admin_request_raw(spec, "/v1/models", auth, None, MODELS_FETCH_TIMEOUT)
        .await
        .ok()?;
    if !(200..300).contains(&response.status) {
        return None;
    }
    serde_json::from_slice(&response.body).ok()
}

/// One engine admin call without redirects: `GET`, or `POST` when a JSON `body` is given.
async fn admin_request_raw(
    spec: &BackendSpec,
    path: &str,
    auth: Option<&str>,
    body: Option<&Value>,
    timeout: Duration,
) -> Result<HttpRawResp, HttpRawErr> {
    let addr = spec.addr();
    let method = if body.is_some() {
        Method::POST
    } else {
        Method::GET
    };
    let mut headers: Vec<(&str, &str)> = Vec::new();
    if body.is_some() {
        headers.push(("content-type", "application/json"));
    }
    if let Some(auth) = auth {
        headers.push(("authorization", auth));
    }
    let connect = Duration::from_secs_f64(CONNECT_S);
    let request = HttpRawReq {
        method: method.clone(),
        path,
        host_hdr: &addr,
        headers: &headers,
        body: body.map_or_else(Bytes::new, |b| Bytes::from(b.to_string())),
        max_body_bytes: MAX_ADMIN_BODY_BYTES,
        timeout,
        connect_timeout: Some(connect),
        nodelay: true,
        tls: None,
    };
    http_raw_request(&addr, &request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::NoopCluster;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    async fn spawn_mock_engine(
        unload_status: Arc<AtomicU16>,
        unload_calls: Arc<AtomicUsize>,
        models_body: String,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let st = Arc::clone(&unload_status);
                let cnt = Arc::clone(&unload_calls);
                let mb = models_body.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let st = Arc::clone(&st);
                        let cnt = Arc::clone(&cnt);
                        let mb = mb.clone();
                        async move {
                            let path = req.uri().path().to_string();
                            let _ = req.into_body().collect().await;
                            if path == "/v1/unload-model" {
                                cnt.fetch_add(1, Ordering::SeqCst);
                                let code = StatusCode::from_u16(st.load(Ordering::SeqCst))
                                    .unwrap_or(StatusCode::OK);
                                Ok::<_, hyper::Error>(
                                    Response::builder()
                                        .status(code)
                                        .body(Full::new(Bytes::from_static(b"{\"ok\":true}")))
                                        .unwrap(),
                                )
                            } else if path == "/v1/models" {
                                Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(mb)))
                                    .unwrap())
                            } else {
                                Ok(Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        (port, handle)
    }

    fn make_spec(name: &str, port: u16) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: format!("box-{name}"),
            mem_total_gb: Some(256.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    #[tokio::test]
    async fn flips_highest_idle_box_co_resides_and_reclaims_fail_closed() {
        let p1_status = Arc::new(AtomicU16::new(200));
        let p1_calls = Arc::new(AtomicUsize::new(0));
        let (p1_port, _h1) = spawn_mock_engine(
            Arc::clone(&p1_status),
            Arc::clone(&p1_calls),
            r#"{"object":"list","data":[{"id":"DS41"}]}"#.to_string(),
        )
        .await;
        let p2_status = Arc::new(AtomicU16::new(200));
        let p2_calls = Arc::new(AtomicUsize::new(0));
        let (p2_port, _h2) = spawn_mock_engine(
            Arc::clone(&p2_status),
            Arc::clone(&p2_calls),
            r#"{"object":"list","data":[{"id":"DS41"}]}"#.to_string(),
        )
        .await;
        let s1_status = Arc::new(AtomicU16::new(200));
        let s1_calls = Arc::new(AtomicUsize::new(0));
        let (s1_port, _h3) = spawn_mock_engine(
            Arc::clone(&s1_status),
            Arc::clone(&s1_calls),
            r#"{"object":"list","data":[{"id":"Qwen4"},{"id":"Dust9B"}]}"#.to_string(),
        )
        .await;
        let s2_status = Arc::new(AtomicU16::new(200));
        let s2_calls = Arc::new(AtomicUsize::new(0));
        let (s2_port, _h4) = spawn_mock_engine(
            Arc::clone(&s2_status),
            Arc::clone(&s2_calls),
            r#"{"object":"list","data":[{"id":"Qwen4"},{"id":"Dust9B"}]}"#.to_string(),
        )
        .await;

        let primaries = vec![make_spec("S1", p1_port), make_spec("S2", p2_port)];
        let router = Router::builder(primaries.clone()).build();
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{s1_port}"));
        backends.insert("S2".to_string(), format!("http://127.0.0.1:{s2_port}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string(), "Dust9B".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let pool = SidecarPool::new(cfg, &primaries, None).unwrap();

        // Merged /v1/models advertises all 3 models deduplicated
        let merged = pool.merged_models_json(None).await.unwrap();
        let ids: Vec<&str> = merged["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["DS41", "Qwen4", "Dust9B"]);

        // 1. Qwen4 picks S2 (higher index, keeping leader S1 on DS4.1), unloads DS4.1 on S2
        let (spec, mut g1) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", Some("conv1"), None)
            .await
            .unwrap();
        assert_eq!(spec.name, "S2");
        assert_eq!(spec.port, s2_port);
        assert_eq!(p2_calls.load(Ordering::SeqCst), 1);
        assert_eq!(p1_calls.load(Ordering::SeqCst), 0);
        assert!(pool.is_sidecar_owned("S2"));
        assert!(!pool.is_sidecar_owned("S1"));
        g1.mark_succeeded();
        drop(g1);

        // 2. Dust9B co-resides on S2 without flipping S1!
        let (spec2, mut g2) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Dust9B", Some("conv2"), None)
            .await
            .unwrap();
        assert_eq!(spec2.name, "S2");
        assert_eq!(p1_calls.load(Ordering::SeqCst), 0);
        g2.mark_succeeded();
        drop(g2);

        // 3. Fail-closed reclaim: if sidecar returns 409 busy, S2 stays Sidecar-owned
        s2_status.store(409, Ordering::SeqCst);
        assert!(pool.reclaim_box_to_primary("S2").await.is_err());
        assert!(pool.is_sidecar_owned("S2"));

        // 4. Clean reclaim: 200 OK unloads both Qwen4 & Dust9B and returns S2 to Primary
        s2_status.store(200, Ordering::SeqCst);
        pool.reclaim_box_to_primary("S2").await.unwrap();
        assert!(!pool.is_sidecar_owned("S2"));
        assert!(s2_calls.load(Ordering::SeqCst) >= 3);
    }

    #[tokio::test]
    async fn fail_closed_when_primary_unload_returns_409() {
        let p1_status = Arc::new(AtomicU16::new(409));
        let p1_calls = Arc::new(AtomicUsize::new(0));
        let (p1_port, _h1) = spawn_mock_engine(
            Arc::clone(&p1_status),
            Arc::clone(&p1_calls),
            r#"{"object":"list","data":[]}"#.to_string(),
        )
        .await;
        let s1_status = Arc::new(AtomicU16::new(200));
        let s1_calls = Arc::new(AtomicUsize::new(0));
        let (s1_port, _h2) = spawn_mock_engine(
            Arc::clone(&s1_status),
            Arc::clone(&s1_calls),
            r#"{"object":"list","data":[]}"#.to_string(),
        )
        .await;

        let primaries = vec![make_spec("S1", p1_port)];
        let router = Router::builder(primaries.clone()).build();
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{s1_port}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 60.0,
            backends,
        };
        let pool = SidecarPool::new(cfg, &primaries, None).unwrap();

        let err = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, None)
            .await
            .err()
            .expect("must fail closed on 409");
        assert!(err.contains("409"));
        assert!(!pool.is_sidecar_owned("S1"));
    }

    #[tokio::test]
    async fn reconcile_on_startup_recovers_loaded_sidecar() {
        let s1_status = Arc::new(AtomicU16::new(200));
        let s1_calls = Arc::new(AtomicUsize::new(0));
        let (s1_port, _h1) = spawn_mock_engine(
            Arc::clone(&s1_status),
            Arc::clone(&s1_calls),
            r#"{"object":"list","data":[{"id":"Qwen4","loaded":false,"bytes_resident":0}]}"#
                .to_string(),
        )
        .await;
        let s2_status = Arc::new(AtomicU16::new(200));
        let s2_calls = Arc::new(AtomicUsize::new(0));
        let (s2_port, _h2) = spawn_mock_engine(
            Arc::clone(&s2_status),
            Arc::clone(&s2_calls),
            r#"{"object":"list","data":[{"id":"Qwen4","loaded":true,"bytes_resident":65000000000},{"id":"Dust9B","loaded":true,"bytes_resident":18000000000}]}"#
                .to_string(),
        )
        .await;

        let primaries = vec![make_spec("S1", 19001), make_spec("S2", 19002)];
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{s1_port}"));
        backends.insert("S2".to_string(), format!("http://127.0.0.1:{s2_port}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string(), "Dust9B".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 60.0,
            backends,
        };
        let pool = SidecarPool::new(cfg, &primaries, None).unwrap();
        assert!(!pool.is_sidecar_owned("S1"));
        assert!(!pool.is_sidecar_owned("S2"));

        pool.reconcile_on_startup().await;
        assert!(!pool.is_sidecar_owned("S1"));
        assert!(pool.is_sidecar_owned("S2"));
        let rep = pool.report();
        assert_eq!(rep["boxes"]["S2"]["owner"], "sidecar");
        assert_eq!(rep["boxes"]["S2"]["loaded_models"], json!(["Dust9B", "Qwen4"]));
    }

    #[tokio::test]
    async fn flip_ranking_prefers_cold_box_over_hot_cached_box_and_evacuates_before_unload() {
        let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        struct RecordingCluster {
            events: Arc<Mutex<Vec<String>>>,
        }
        #[async_trait::async_trait]
        impl ClusterApi for RecordingCluster {
            async fn evacuate_backend(&self, backend_name: &str, _budget: Duration) -> usize {
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("evacuate:{backend_name}"));
                1
            }
        }

        // Mock engine that records every /v1/unload-model into `events`.
        async fn spawn_recording_engine(
            tag: &'static str,
            events: Arc<Mutex<Vec<String>>>,
        ) -> (u16, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let handle = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let ev = Arc::clone(&events);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = hyper::service::service_fn(
                            move |req: Request<hyper::body::Incoming>| {
                                let ev = Arc::clone(&ev);
                                async move {
                                    let path = req.uri().path().to_string();
                                    let _ = req.into_body().collect().await;
                                    if path == "/v1/unload-model" {
                                        ev.lock().unwrap().push(format!("unload:{tag}"));
                                    }
                                    Ok::<_, std::convert::Infallible>(
                                        hyper::Response::builder()
                                            .status(200)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from_static(b"{\"ok\":true}")))
                                            .unwrap(),
                                    )
                                }
                            },
                        );
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            });
            (port, handle)
        }

        let (p1, _h1) = spawn_recording_engine("S1", Arc::clone(&events)).await;
        let (p2, _h2) = spawn_recording_engine("S2", Arc::clone(&events)).await;
        let (p3, _h3) = spawn_recording_engine("S3", Arc::clone(&events)).await;
        let (p4, _h4) = spawn_recording_engine("S4", Arc::clone(&events)).await;
        let primaries = vec![
            make_spec("S1", p1),
            make_spec("S2", p2),
            make_spec("S3", p3),
            make_spec("S4", p4),
        ];
        let router = Router::builder(primaries.clone()).build();

        // Seed hot 388K sticky session on S4 (the highest-numbered Studio, which would otherwise
        // flip first under Reverse(idx) tie-breaking).
        let (picked, _) =
            router.pick_route(Some("hot-388k"), &HashSet::new(), false, Some("S4"), &[]);
        assert_eq!(picked.unwrap().name, "S4");
        router.release_inflight("S4");
        router.record_key_usage("hot-388k", "S4", Some(&json!({"prompt_tokens": 388_000})));

        let mut backends = BTreeMap::new();
        for (name, port) in [("S1", p1), ("S2", p2), ("S3", p3), ("S4", p4)] {
            backends.insert(name.to_string(), format!("http://127.0.0.1:{port}"));
        }
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Dust9B".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 60.0,
            backends,
        };
        let pool = SidecarPool::new(cfg, &primaries, None).unwrap();
        let cluster = RecordingCluster {
            events: Arc::clone(&events),
        };

        // 1. First sidecar request must skip hot S4 and flip cold S3 instead, evacuating before unload.
        let (spec1, g1) = pool
            .acquire_for_sidecar(&router, &cluster, "Dust9B", None, None)
            .await
            .unwrap();
        assert_eq!(spec1.name, "S3", "must prefer cold S3 over hot 388K S4");
        {
            let ev = events.lock().unwrap();
            assert_eq!(
                ev.as_slice(),
                &["evacuate:S3".to_string(), "unload:S3".to_string()],
                "must evacuate active sessions BEFORE calling /v1/unload-model"
            );
        }

        // 2. Saturate S3 (>= SIDECAR_SCALE_OUT_INFLIGHT = 2) -> scales out to cold S2 (2nd sidecar).
        let (spec2, g2) = pool
            .acquire_for_sidecar(&router, &cluster, "Dust9B", None, None)
            .await
            .unwrap();
        assert_eq!(spec2.name, "S3");
        let (spec3, g3) = pool
            .acquire_for_sidecar(&router, &cluster, "Dust9B", None, None)
            .await
            .unwrap();
        assert_eq!(spec3.name, "S2", "2nd sidecar scale-out must pick cold S2, keeping S1 and hot S4");

        // 3. Saturate S2 as well -> 4-box cluster already has 2 sidecars (min_primary_keep = 2),
        //    so a 5th concurrent sidecar request MUST NOT flip S1 or S4; it reuses existing sidecar.
        let (spec4, g4) = pool
            .acquire_for_sidecar(&router, &cluster, "Dust9B", None, None)
            .await
            .unwrap();
        assert_eq!(spec4.name, "S2");
        let (spec5, g5) = pool
            .acquire_for_sidecar(&router, &cluster, "Dust9B", None, None)
            .await
            .unwrap();
        assert!(
            spec5.name == "S2" || spec5.name == "S3",
            "scale-out cap must preserve >= 2 Primary boxes on 4-box cluster, got {}",
            spec5.name
        );
        assert!(!pool.is_sidecar_owned("S1"));
        assert!(!pool.is_sidecar_owned("S4"));

        drop((g1, g2, g3, g4, g5));

        // 4. Once a sidecar box has been idle past idle_reclaim_s and any Primary hits >= 2 inflight
        //    (or total Primary inflight >= Primary count), ensure_primary_available reclaims it.
        {
            let mut st = pool.state.lock().unwrap();
            for name in ["S2", "S3"] {
                if let Some(BoxPhase::Sidecar { last_activity, .. }) =
                    st.boxes.get_mut(name)
                {
                    *last_activity = unix_now_s() - 120.0;
                }
            }
        }
        let (p_a, _) = router.pick_route(Some("p-a"), &HashSet::new(), false, Some("S4"), &[]);
        assert_eq!(p_a.unwrap().name, "S4");
        let (p_b, _) = router.pick_route(Some("p-b"), &HashSet::new(), false, Some("S4"), &[]);
        assert_eq!(p_b.unwrap().name, "S4");
        // S1 has 0 inflight, S4 has 2 inflight -> still reclaims one idle sidecar immediately!
        pool.ensure_primary_available(&router, None).await.unwrap();
        let primary_after = ["S1", "S2", "S3", "S4"]
            .iter()
            .filter(|n| !pool.is_sidecar_owned(n))
            .count();
        assert_eq!(
            primary_after, 3,
            "idle sidecar must reclaim when any Primary hits >=2 inflight even if another Primary has 0"
        );
        router.release_inflight("S4");
        router.release_inflight("S4");
    }
    /// Engine whose `/v1/unload-model` never answers, so a caller can be cancelled mid-unload.
    async fn spawn_hanging_unload_engine(models_body: &'static str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let path = req.uri().path().to_string();
                        let _ = req.into_body().collect().await;
                        if path == "/v1/unload-model" {
                            std::future::pending::<()>().await;
                        }
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from_static(models_body.as_bytes())))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        port
    }

    fn single_box_pool(primary_port: u16, sidecar_port: u16) -> (Arc<SidecarPool>, Arc<Router>) {
        let primaries = vec![make_spec("S1", primary_port)];
        let router = Router::builder(primaries.clone()).build();
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{sidecar_port}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        (SidecarPool::new(cfg, &primaries, None).unwrap(), router)
    }

    async fn ok_engine(models_body: &str) -> u16 {
        let (port, _h) = spawn_mock_engine(
            Arc::new(AtomicU16::new(200)),
            Arc::new(AtomicUsize::new(0)),
            models_body.to_string(),
        )
        .await;
        port
    }

    #[tokio::test]
    async fn cancelled_flip_before_unload_rolls_back_to_primary() {
        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = ok_engine(r#"{"data":[]}"#).await;
        let (pool, router) = single_box_pool(p, s);

        // A held Primary request makes the flip sit in its drain loop (no unload sent yet).
        let (picked, _) = router.pick_route(Some("k"), &HashSet::new(), false, Some("S1"), &[]);
        assert_eq!(picked.unwrap().name, "S1");
        let cancelled = tokio::time::timeout(
            Duration::from_millis(300),
            pool.acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1")),
        )
        .await;
        assert!(cancelled.is_err(), "flip should still be draining");
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "primary");
        assert!(!pool.is_sidecar_owned("S1"));

        // Not wedged: once the Primary request finishes the same box flips normally.
        router.release_inflight("S1");
        let (spec, _g) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1"))
            .await
            .unwrap();
        assert_eq!(spec.name, "S1");
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "sidecar");
    }

    #[tokio::test]
    async fn cancelled_flip_after_unload_sent_needs_reconcile_then_recovers() {
        let p = spawn_hanging_unload_engine(r#"{"data":[]}"#).await;
        let s = ok_engine(r#"{"data":[]}"#).await;
        let (pool, router) = single_box_pool(p, s);

        let cancelled = tokio::time::timeout(
            Duration::from_millis(500),
            pool.acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1")),
        )
        .await;
        assert!(cancelled.is_err(), "primary unload hangs");
        let rep = pool.report();
        assert_eq!(rep["boxes"]["S1"]["owner"], "needs_reconcile");
        assert!(rep["boxes"]["S1"]["last_error"].is_string());
        assert!(pool.is_sidecar_owned("S1"), "must stay barred from Primary routing");

        // Sidecar holds nothing, so reconciliation hands the box back to Primary.
        pool.reclaim_box_to_primary("S1").await.unwrap();
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "primary");
        assert!(!pool.is_sidecar_owned("S1"));
    }

    #[tokio::test]
    async fn cancelled_reclaim_after_unload_sent_reconciles_to_loaded_sidecar() {
        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = spawn_hanging_unload_engine(
            r#"{"data":[{"id":"Qwen4","loaded":true,"bytes_resident":1}]}"#,
        )
        .await;
        let (pool, router) = single_box_pool(p, s);
        let (_, g) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1"))
            .await
            .unwrap();
        drop(g);

        let cancelled =
            tokio::time::timeout(Duration::from_millis(500), pool.reclaim_box_to_primary("S1"))
                .await;
        assert!(cancelled.is_err(), "sidecar unload hangs");
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "needs_reconcile");

        // Reconcile sees resident sidecar weights and keeps the box with the sidecar.
        let (spec, _g) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1"))
            .await
            .unwrap();
        assert_eq!(spec.port, s);
        let rep = pool.report();
        assert_eq!(rep["boxes"]["S1"]["owner"], "sidecar");
        assert_eq!(rep["boxes"]["S1"]["loaded_models"], json!(["Qwen4"]));
    }

    #[test]
    fn parse_loaded_model_ids_rejects_malformed_payloads() {
        for bad in [
            json!({}),
            json!({"data": null}),
            json!({"error": "loading"}),
            json!({"data": [{"id": "Qwen4", "loaded": "true"}]}),
            json!({"data": [{"id": 123, "bytes_resident": 4096}]}),
            json!({"data": [{"id": "Qwen4", "bytes_resident": "nope"}]}),
        ] {
            assert!(parse_loaded_model_ids(&bad).is_none(), "should reject {bad}");
        }
        assert_eq!(parse_loaded_model_ids(&json!({"data": []})), Some(vec![]));
        assert_eq!(
            parse_loaded_model_ids(&json!({"data": [{"id": "Qwen4", "loaded": true}]})),
            Some(vec!["Qwen4".to_string()])
        );
    }

    #[tokio::test]
    async fn malformed_models_json_keeps_needs_reconcile() {
        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = spawn_hanging_unload_engine(r#"{"error":"loading"}"#).await;
        let (pool, router) = single_box_pool(p, s);
        let (_, g) = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, Some("S1"))
            .await
            .unwrap();
        drop(g);
        let _ = tokio::time::timeout(Duration::from_millis(500), pool.reclaim_box_to_primary("S1"))
            .await;
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "needs_reconcile");
        assert!(pool.reclaim_box_to_primary("S1").await.is_err());
        assert_eq!(
            pool.report()["boxes"]["S1"]["owner"], "needs_reconcile",
            "malformed /v1/models must never fail open to Primary"
        );
    }

    #[tokio::test]
    async fn hung_needs_reconcile_does_not_delay_primary_or_block_reclaim_of_healthy_box() {
        let p1 = spawn_hanging_unload_engine(r#"{"data":[]}"#).await;
        let p2 = ok_engine(r#"{"data":[]}"#).await;
        let p3 = ok_engine(r#"{"data":[]}"#).await;
        // s1 accepts TCP then stalls forever on /v1/models.
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s1 = l.local_addr().unwrap().port();
        let _stall = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = l.accept().await {
                held.push(sock);
            }
        });
        let s2 = ok_engine(r#"{"data":[]}"#).await;
        let s3 = ok_engine(r#"{"data":[]}"#).await;

        let specs = vec![
            make_spec("S1", p1),
            make_spec("S2", p2),
            make_spec("S3", p3),
        ];
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{s1}"));
        backends.insert("S2".to_string(), format!("http://127.0.0.1:{s2}"));
        backends.insert("S3".to_string(), format!("http://127.0.0.1:{s3}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let router = Router::builder(specs.clone()).build();
        let pool = SidecarPool::new(cfg, &specs, None).unwrap();
        {
            let mut st = pool.lock();
            st.boxes.insert(
                "S1".to_string(),
                BoxPhase::NeedsReconcile {
                    error: "cancelled".to_string(),
                    retry_at: unix_now_s() + 60.0,
                    probing: false,
                },
            );
            st.boxes.insert(
                "S2".to_string(),
                BoxPhase::Sidecar {
                    inflight: 0,
                    last_activity: 0.0,
                    loaded_models: HashSet::new(),
                    last_error: None,
                },
            );
        }

        // Healthy idle Primary call must return immediately without waiting for hung S1.
        let t0 = std::time::Instant::now();
        pool.ensure_primary_available(&router, None).await.unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "hung NeedsReconcile must not delay Primary traffic"
        );

        // Under Primary pressure, S2 is reclaimed even while S1 remains in NeedsReconcile.
        let _g1 = router.acquire_inflight("S3");
        let _g2 = router.acquire_inflight("S3");
        pool.ensure_primary_available(&router, None).await.unwrap();
        assert_eq!(pool.report()["boxes"]["S2"]["owner"], "primary");
        assert_eq!(pool.report()["boxes"]["S1"]["owner"], "needs_reconcile");
    }

    #[tokio::test]
    async fn needs_reconcile_counts_toward_min_primary_keep() {
        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = ok_engine(r#"{"data":[]}"#).await;
        let specs = (1..=4)
            .map(|i| make_spec(&format!("S{i}"), p))
            .collect::<Vec<_>>();
        let mut backends = BTreeMap::new();
        for i in 1..=4 {
            backends.insert(format!("S{i}"), format!("http://127.0.0.1:{s}"));
        }
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let router = Router::builder(specs.clone()).build();
        let pool = SidecarPool::new(cfg, &specs, None).unwrap();
        {
            let mut st = pool.lock();
            for name in ["S1", "S2"] {
                st.boxes.insert(
                    name.to_string(),
                    BoxPhase::NeedsReconcile {
                        error: "cancelled".to_string(),
                        retry_at: unix_now_s() + 60.0,
                        probing: false,
                    },
                );
            }
        }
        // With 2 of 4 boxes in NeedsReconcile, min_primary_keep=2 blocks flipping S3/S4.
        let res = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, None)
            .await;
        assert!(res.is_err());
        assert_eq!(pool.report()["boxes"]["S3"]["owner"], "primary");
        assert_eq!(pool.report()["boxes"]["S4"]["owner"], "primary");
    }

    #[tokio::test]
    async fn ambiguous_unload_failures_stop_at_min_primary_keep() {
        // Engine accepts TCP then closes immediately without sending HTTP status (ambiguous send/EOF).
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let drop_port = l.local_addr().unwrap().port();
        let _dropper = tokio::spawn(async move {
            while let Ok((sock, _)) = l.accept().await {
                drop(sock);
            }
        });
        let s = ok_engine(r#"{"data":[]}"#).await;
        let specs = (1..=4)
            .map(|i| make_spec(&format!("S{i}"), drop_port))
            .collect::<Vec<_>>();
        let mut backends = BTreeMap::new();
        for i in 1..=4 {
            backends.insert(format!("S{i}"), format!("http://127.0.0.1:{s}"));
        }
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let router = Router::builder(specs.clone()).build();
        let pool = SidecarPool::new(cfg, &specs, None).unwrap();
        let res = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, None)
            .await;
        assert!(res.is_err());
        let rep = pool.report();
        let primary_left = (1..=4)
            .filter(|i| rep["boxes"][format!("S{i}")]["owner"] == "primary")
            .count();
        assert!(
            primary_left >= 2,
            "single request must not bar all 4 boxes from Primary (left={primary_left}): {rep}"
        );
    }

    #[tokio::test]
    async fn sidecar_only_traffic_triggers_due_reconciles() {
        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = ok_engine(r#"{"data":[]}"#).await;
        let specs = (1..=4)
            .map(|i| make_spec(&format!("S{i}"), p))
            .collect::<Vec<_>>();
        let mut backends = BTreeMap::new();
        for i in 1..=4 {
            backends.insert(format!("S{i}"), format!("http://127.0.0.1:{s}"));
        }
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let router = Router::builder(specs.clone()).build();
        let pool = SidecarPool::new(cfg, &specs, None).unwrap();
        {
            let mut st = pool.lock();
            for name in ["S1", "S2"] {
                st.boxes.insert(
                    name.to_string(),
                    BoxPhase::NeedsReconcile {
                        error: "cancelled".to_string(),
                        retry_at: unix_now_s() - 1.0,
                        probing: false,
                    },
                );
            }
        }
        // First call kicks off background reconcile; give it a moment to complete.
        let _ = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, None)
            .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        let ok = pool
            .acquire_for_sidecar(&router, &NoopCluster, "Qwen4", None, None)
            .await;
        assert!(ok.is_ok(), "due NeedsReconcile boxes should heal under sidecar-only traffic");
    }

    #[tokio::test]
    async fn sidecar_never_evicts_sole_awake_primary_when_worker_sleeps_and_bars_pinned_sleep() {
        struct SleepingCluster {
            sleeping: std::sync::Mutex<Vec<String>>,
            wake_succeeds: bool,
        }
        #[async_trait::async_trait]
        impl ClusterApi for SleepingCluster {
            fn is_drained(&self, backend_name: &str) -> bool {
                self.sleeping
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == backend_name)
            }
            fn sleeping_backends(&self) -> Vec<String> {
                self.sleeping.lock().unwrap().clone()
            }
            async fn control_sleep(
                &self,
                action: &str,
                target: Option<&str>,
                _wait: bool,
            ) -> Result<Value, (u16, String)> {
                if action == "wake" && self.wake_succeeds {
                    let mut s = self.sleeping.lock().unwrap();
                    if let Some(t) = target {
                        s.retain(|x| x != t);
                    } else {
                        s.clear();
                    }
                    return Ok(json!({"enabled": true}));
                }
                Err((409, "wake failed".to_string()))
            }
        }

        let p = ok_engine(r#"{"data":[]}"#).await;
        let s = ok_engine(r#"{"data":[]}"#).await;
        let specs = vec![make_spec("S1", p), make_spec("S2", p)];
        let mut backends = BTreeMap::new();
        backends.insert("S1".to_string(), format!("http://127.0.0.1:{s}"));
        backends.insert("S2".to_string(), format!("http://127.0.0.1:{s}"));
        let cfg = SidecarConfig {
            enabled: true,
            models: vec!["Qwen4".to_string()],
            primary_model: "DS41".to_string(),
            idle_reclaim_s: 0.0,
            backends,
        };
        let router = Router::builder(specs.clone()).build();
        let pool = SidecarPool::new(cfg, &specs, None).unwrap();

        // Pinned request to sleeping S2 must be refused.
        let sleeping_stuck = SleepingCluster {
            sleeping: std::sync::Mutex::new(vec!["S2".to_string()]),
            wake_succeeds: false,
        };
        let pinned_err = pool
            .acquire_for_sidecar(&router, &sleeping_stuck, "Qwen4", None, Some("S2"))
            .await
            .err()
            .expect("pinned sleeping backend must fail");
        assert!(pinned_err.contains("drained or sleeping"), "got: {pinned_err}");

        // Unpinned sidecar request when S2 sleeps and fails to wake must NOT evict Primary from S1.
        let err = pool
            .acquire_for_sidecar(&router, &sleeping_stuck, "Qwen4", None, None)
            .await
            .err()
            .expect("must refuse to flip sole awake primary S1");
        assert!(!pool.is_sidecar_owned("S1"), "S1 must remain Primary (err={err})");

        // Formed wide TP group (TP2 on 2 boxes: S1 leads width=2, S2 follower is_drained=true,
        // nothing sleeping): sidecar flip on S1 MUST still be allowed just like on main.
        struct FormedTp2Cluster;
        #[async_trait::async_trait]
        impl ClusterApi for FormedTp2Cluster {
            fn is_drained(&self, backend_name: &str) -> bool {
                backend_name == "S2"
            }
            fn serving_width(&self, backend_name: &str) -> u32 {
                if backend_name == "S1" { 2 } else { 1 }
            }
        }
        let (chosen_tp2, guard_tp2) = pool
            .acquire_for_sidecar(&router, &FormedTp2Cluster, "Qwen4", None, None)
            .await
            .expect("formed TP2 leader must still be flippable for sidecar");
        assert_eq!(chosen_tp2.name, "S1");
        drop(guard_tp2);
        pool.reclaim_box_to_primary("S1").await.unwrap();

        // Post-wake window before SwitchController admits S2: sleeping=[], is_drained("S2")=true,
        // S1 standalone width=1. Must STILL refuse to evict Primary from S1!
        struct PostWakeUnadmittedCluster;
        #[async_trait::async_trait]
        impl ClusterApi for PostWakeUnadmittedCluster {
            fn is_drained(&self, backend_name: &str) -> bool {
                backend_name == "S2"
            }
        }
        let err = pool
            .acquire_for_sidecar(&router, &PostWakeUnadmittedCluster, "Qwen4", None, None)
            .await
            .err()
            .expect("must not evict sole awake Primary S1 while S2 is still unadmitted");
        assert!(!pool.is_sidecar_owned("S1"), "S1 must remain Primary (err={err})");

        // Lock-order regression: cluster.is_drained re-entering SidecarPool::is_sidecar_owned must
        // never deadlock (proves scale_out_state and rank_primary_candidates_for_flip never hold
        // SidecarPool::lock across cluster.is_drained).
        struct ReentrantCluster {
            pool: Arc<SidecarPool>,
        }
        #[async_trait::async_trait]
        impl ClusterApi for ReentrantCluster {
            fn is_drained(&self, backend_name: &str) -> bool {
                let _ = self.pool.is_sidecar_owned(backend_name);
                false
            }
        }
        let reentrant = ReentrantCluster {
            pool: Arc::clone(&pool),
        };
        let (chosen, guard) = pool
            .acquire_for_sidecar(&router, &reentrant, "Qwen4", None, None)
            .await
            .expect("re-entrant cluster.is_drained must not deadlock");
        assert_eq!(chosen.name, "S2");
        drop(guard);
        pool.reclaim_box_to_primary("S2").await.unwrap();

        // When wake succeeds, S2 wakes and flips to Sidecar while S1 stays Primary.
        let sleeping_wakes = SleepingCluster {
            sleeping: std::sync::Mutex::new(vec!["S2".to_string()]),
            wake_succeeds: true,
        };
        let (chosen, _guard) = pool
            .acquire_for_sidecar(&router, &sleeping_wakes, "Qwen4", None, None)
            .await
            .expect("should wake and flip S2");
        assert_eq!(chosen.name, "S2");
        assert!(!pool.is_sidecar_owned("S1"));
        assert!(pool.is_sidecar_owned("S2"));
    }
}
