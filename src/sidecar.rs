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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::net::TcpStream;

use crate::router::{Router, CONNECT_S};
use crate::types::{unix_now_s, BackendSpec, ClusterApi, SidecarConfig};
use crate::util::{emit_structured_log, parse_http_url};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineOwner {
    Primary,
    SwitchingToSidecar,
    Sidecar,
    SwitchingToPrimary,
}

impl EngineOwner {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::SwitchingToSidecar => "switching_to_sidecar",
            Self::Sidecar => "sidecar",
            Self::SwitchingToPrimary => "switching_to_primary",
        }
    }
}

struct BoxEntry {
    primary: BackendSpec,
    sidecar: BackendSpec,
    switch_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Debug, Clone)]
struct BoxState {
    owner: EngineOwner,
    sidecar_inflight: u64,
    last_sidecar_activity: f64,
    loaded_models: HashSet<String>,
    last_error: Option<String>,
}

impl Default for BoxState {
    fn default() -> Self {
        Self {
            owner: EngineOwner::Primary,
            sidecar_inflight: 0,
            last_sidecar_activity: 0.0,
            loaded_models: HashSet::new(),
            last_error: None,
        }
    }
}

struct PoolState {
    boxes: BTreeMap<String, BoxState>,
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
        let mut st = self.pool.state.lock().expect("sidecar pool lock poisoned");
        if let Some(bs) = st.boxes.get_mut(&self.backend_name) {
            bs.sidecar_inflight = bs.sidecar_inflight.saturating_sub(1);
            bs.last_sidecar_activity = now;
            if self.succeeded && bs.owner == EngineOwner::Sidecar {
                bs.loaded_models.insert(self.model.clone());
            }
        }
        if self.succeeded {
            if let Some(ref k) = self.sticky_key {
                if st.sticky.len() >= 4096 {
                    st.sticky.clear();
                }
                st.sticky.insert(k.clone(), self.backend_name.clone());
            }
        }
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
        let mut box_states = BTreeMap::new();
        let mut order = Vec::new();

        for spec in primary_specs {
            let Some(raw_url) = cfg.backends.get(&spec.name) else {
                continue;
            };
            let parsed = parse_http_url(raw_url)?;
            let sidecar_spec = BackendSpec {
                name: spec.name.clone(),
                url: raw_url.clone(),
                scheme: parsed.scheme,
                host: parsed.host,
                port: parsed.port,
                box_name: spec.box_name.clone(),
                mem_total_gb: spec.mem_total_gb,
                chip: spec.chip.clone(),
                cpu_cores: spec.cpu_cores,
                gpu_cores: spec.gpu_cores,
            };
            entries.insert(
                spec.name.clone(),
                BoxEntry {
                    primary: spec.clone(),
                    sidecar: sidecar_spec,
                    switch_lock: Arc::new(tokio::sync::Mutex::new(())),
                },
            );
            box_states.insert(spec.name.clone(), BoxState::default());
            order.push(spec.name.clone());
        }

        let mut model_match = HashSet::new();
        for m in &cfg.models {
            let trimmed = m.trim();
            if trimmed.is_empty() {
                continue;
            }
            model_match.insert(trimmed.to_ascii_lowercase());
            if let Some((_, tail)) = trimmed.rsplit_once('/') {
                if !tail.is_empty() {
                    model_match.insert(tail.to_ascii_lowercase());
                }
            }
        }

        Ok(Arc::new(Self {
            cfg,
            api_key,
            model_match,
            order,
            entries,
            state: Mutex::new(PoolState {
                boxes: box_states,
                sticky: HashMap::new(),
                flips_to_sidecar: 0,
                flips_to_primary: 0,
                flip_failures: 0,
            }),
        }))
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled && !self.entries.is_empty() && !self.model_match.is_empty()
    }

    /// Configured primary model ID, if non-empty.
    pub fn primary_model(&self) -> Option<&str> {
        let m = self.cfg.primary_model.trim();
        if m.is_empty() { None } else { Some(m) }
    }

    /// Probe every configured sidecar's `/v1/models` on router startup so a router restart
    /// preserves live ownership of any box whose sidecar already has models loaded in GPU memory.
    pub async fn reconcile_on_startup(&self) {
        if !self.enabled() {
            return;
        }
        let mut tasks = Vec::with_capacity(self.order.len());
        for name in &self.order {
            let Some(entry) = self.entries.get(name) else {
                continue;
            };
            let name = name.clone();
            let spec = entry.sidecar.clone();
            let api_key = self.api_key.clone();
            tasks.push(tokio::spawn(async move {
                let loaded = probe_loaded_models(&spec, api_key.as_deref()).await;
                (name, loaded)
            }));
        }
        let now = unix_now_s();
        for task in tasks {
            let Ok((name, loaded)) = task.await else {
                continue;
            };
            if loaded.is_empty() {
                continue;
            }
            {
                let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                if let Some(bs) = st.boxes.get_mut(&name) {
                    if bs.owner == EngineOwner::Primary && bs.sidecar_inflight == 0 {
                        bs.owner = EngineOwner::Sidecar;
                        bs.loaded_models = loaded.iter().cloned().collect();
                        bs.last_sidecar_activity = now;
                        bs.last_error = None;
                    }
                }
            }
            emit_structured_log(&json!({
                "event": "sidecar_reconcile",
                "backend": name,
                "owner": "sidecar",
                "loaded_models": loaded,
            }));
        }
    }

    /// True if `model` should be served by the `mlx-serve` sidecar pool rather than primary `sushi`.
    pub fn is_sidecar_model(&self, model: &str) -> bool {
        if !self.enabled() {
            return false;
        }
        let lower = model.trim().to_ascii_lowercase();
        if self.model_match.contains(&lower) {
            return true;
        }
        if let Some((_, tail)) = lower.rsplit_once('/') {
            return self.model_match.contains(tail);
        }
        false
    }

    /// True whenever a box is currently owned by the sidecar or mid-switch (must be barred from
    /// Primary DS4.1 routing, SwitchController TP2/TP4 formation, and Mover).
    pub fn is_sidecar_owned(&self, backend_name: &str) -> bool {
        let st = self.state.lock().expect("sidecar pool lock poisoned");
        st.boxes
            .get(backend_name)
            .is_some_and(|bs| bs.owner != EngineOwner::Primary)
    }

    /// All backend names currently unavailable to Primary DS4.1 because they are sidecar-owned or switching.
    pub fn barred_for_primary(&self) -> Vec<String> {
        let st = self.state.lock().expect("sidecar pool lock poisoned");
        st.boxes
            .iter()
            .filter(|(_, bs)| bs.owner != EngineOwner::Primary)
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
            return self
                .acquire_specific_sidecar(router, cluster, pg, model, sticky_key)
                .await;
        }

        // Fast path: check already-Sidecar boxes without acquiring any switch lock.
        if let Some((spec, guard)) = self.try_pick_warm_sidecar(model, sticky_key, false) {
            return Ok((spec, guard));
        }

        // Scale-out guard: when at least one Sidecar box already exists, keep at least half of the
        // cluster (rounded up, e.g. >= 2 of 4 boxes) on Primary DS4.1 rather than letting a sidecar
        // burst evict warm DS4.1 caches down to a single node.
        let (sidecar_count, primary_count) = {
            let st = self.state.lock().expect("sidecar pool lock poisoned");
            let sc = st
                .boxes
                .values()
                .filter(|bs| {
                    matches!(
                        bs.owner,
                        EngineOwner::Sidecar | EngineOwner::SwitchingToSidecar
                    )
                })
                .count();
            let pr = st
                .boxes
                .values()
                .filter(|bs| bs.owner == EngineOwner::Primary)
                .count();
            (sc, pr)
        };
        let total_boxes = self.order.len();
        let min_primary_keep = if total_boxes <= 1 {
            0
        } else {
            total_boxes.div_ceil(2)
        };
        let allow_scale_out = sidecar_count == 0 || primary_count > min_primary_keep;

        // Need to flip an idle Primary box (either 0 Sidecar boxes exist, or all Sidecar boxes
        // have >= SIDECAR_SCALE_OUT_INFLIGHT concurrent requests and Primary headroom allows scale-out).
        let candidates = if allow_scale_out {
            self.rank_primary_candidates_for_flip(router, cluster, sidecar_count > 0)
        } else {
            Vec::new()
        };
        let mut last_err: Option<String> = None;
        for name in candidates {
            match self
                .acquire_specific_sidecar(router, cluster, &name, model, sticky_key)
                .await
            {
                Ok(res) => return Ok(res),
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }

        // Fallback: if no Primary box could flip (all DS4.1 boxes busy), reuse the least-loaded
        // existing Sidecar box even if above the scale-out threshold.
        if let Some((spec, guard)) = self.try_pick_warm_sidecar(model, sticky_key, true) {
            return Ok((spec, guard));
        }

        Err(last_err.unwrap_or_else(|| "no idle box available to load sidecar model".to_string()))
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

        let now = unix_now_s();
        let reclaim_candidate: Option<String> = {
            let st = self.state.lock().expect("sidecar pool lock poisoned");
            let primary_names: Vec<&String> = st
                .boxes
                .iter()
                .filter(|(_, bs)| bs.owner == EngineOwner::Primary)
                .map(|(n, _)| n)
                .collect();

            let need_reclaim = if primary_names.is_empty() {
                true
            } else {
                let mut total_primary_inflight: u64 = 0;
                let mut any_primary_under_pressure = false;
                for n in &primary_names {
                    let inf = router.inflight_of(&[(*n).clone()]);
                    total_primary_inflight = total_primary_inflight.saturating_add(inf);
                    if inf >= PRIMARY_PRESSURE_INFLIGHT {
                        any_primary_under_pressure = true;
                    }
                }
                any_primary_under_pressure
                    || total_primary_inflight >= primary_names.len() as u64
            };

            if !need_reclaim {
                None
            } else {
                let require_idle_window = !primary_names.is_empty();
                st.boxes
                    .iter()
                    .filter(|(_, bs)| bs.owner == EngineOwner::Sidecar && bs.sidecar_inflight == 0)
                    .filter(|(_, bs)| {
                        !require_idle_window
                            || (now - bs.last_sidecar_activity) >= self.cfg.idle_reclaim_s
                    })
                    .min_by(|(_, a), (_, b)| {
                        a.last_sidecar_activity
                            .total_cmp(&b.last_sidecar_activity)
                    })
                    .map(|(n, _)| n.clone())
            }
        };

        if let Some(name) = reclaim_candidate {
            let _ = self.reclaim_box_to_primary(&name).await;
        }
        Ok(())
    }

    fn try_pick_warm_sidecar(
        self: &Arc<Self>,
        model: &str,
        sticky_key: Option<&str>,
        allow_overloaded: bool,
    ) -> Option<(BackendSpec, SidecarInflightGuard)> {
        let now = unix_now_s();
        let mut st = self.state.lock().expect("sidecar pool lock poisoned");

        let sticky_box = sticky_key.and_then(|k| st.sticky.get(k).cloned());

        // Candidate Sidecar boxes
        let mut warm: Vec<(u8, u64, usize, String)> = Vec::new();
        for (idx, name) in self.order.iter().enumerate() {
            let Some(bs) = st.boxes.get(name) else {
                continue;
            };
            if bs.owner != EngineOwner::Sidecar {
                continue;
            }
            if !allow_overloaded && bs.sidecar_inflight >= SIDECAR_SCALE_OUT_INFLIGHT {
                continue;
            }
            let is_sticky = sticky_box.as_deref() == Some(name.as_str());
            let has_model = bs.loaded_models.contains(model);
            let tier = match (is_sticky, has_model) {
                (true, true) => 0,
                (false, true) => 1,
                (true, false) => 2,
                (false, false) => 3,
            };
            warm.push((tier, bs.sidecar_inflight, idx, name.clone()));
        }

        warm.sort_by_key(|(tier, inf, idx, _)| (*tier, *inf, *idx));
        let chosen_name = warm.into_iter().next().map(|(_, _, _, n)| n)?;
        let spec = self.entries.get(&chosen_name)?.sidecar.clone();
        if let Some(bs) = st.boxes.get_mut(&chosen_name) {
            bs.sidecar_inflight += 1;
            bs.last_sidecar_activity = now;
        }
        let guard = SidecarInflightGuard {
            pool: Arc::clone(self),
            backend_name: chosen_name,
            model: model.to_string(),
            sticky_key: sticky_key.map(String::from),
            succeeded: false,
        };
        Some((spec, guard))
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

        // Accumulate sticky KV cache weight per Primary box:
        // - recent_hot: tokens touched within SCALE_OUT_PROTECT_AGE_S (120s)
        // - hot_tokens: tokens touched within FLIP_HOT_AGE_S (5m)
        // - warm_tokens: tokens touched within FLIP_WARM_AGE_S (30m)
        let mut recent_hot_by_box: HashMap<String, u64> = HashMap::new();
        let mut hot_by_box: HashMap<String, u64> = HashMap::new();
        let mut warm_by_box: HashMap<String, u64> = HashMap::new();
        for (k, home) in sticky_table {
            let Some(m) = key_meta.get(&k) else {
                continue;
            };
            let age = (now - m.last).max(0.0);
            let tok = m.tokens.unwrap_or(1);
            if age <= SCALE_OUT_PROTECT_AGE_S {
                *recent_hot_by_box.entry(home.clone()).or_insert(0) += tok;
            }
            if age <= FLIP_HOT_AGE_S {
                *hot_by_box.entry(home.clone()).or_insert(0) += tok;
            }
            if age <= FLIP_WARM_AGE_S {
                *warm_by_box.entry(home).or_insert(0) += tok;
            }
        }

        let st = self.state.lock().expect("sidecar pool lock poisoned");

        // Prefer zero-inflight healthy Primary boxes with the least hot/warm cached KV tokens,
        // breaking ties by higher-numbered Studio first (S4 > S3 > S2 > S1) so S1 (cluster leader)
        // stays on DS4.1 longest.
        let mut ranked: Vec<(u64, u64, std::cmp::Reverse<usize>, String)> = Vec::new();
        for (idx, name) in self.order.iter().enumerate() {
            let Some(bs) = st.boxes.get(name) else {
                continue;
            };
            if bs.owner != EngineOwner::Primary {
                continue;
            }
            if cluster.is_drained(name) {
                continue;
            }
            let down = groups
                .and_then(|g| g.get(name))
                .and_then(|b| b.get("down"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if down {
                continue;
            }
            let inf = router.inflight_of(std::slice::from_ref(name));
            if inf > 0 {
                continue;
            }
            let recent_hot = recent_hot_by_box.get(name).copied().unwrap_or(0);
            if protect_hot_sessions && recent_hot >= SCALE_OUT_PROTECT_TOKENS {
                continue;
            }
            let hot = hot_by_box.get(name).copied().unwrap_or(0);
            let warm = warm_by_box.get(name).copied().unwrap_or(0);
            ranked.push((hot, warm, std::cmp::Reverse(idx), name.clone()));
        }
        ranked.sort_by_key(|(hot, warm, rev_idx, _)| (*hot, *warm, *rev_idx));
        ranked.into_iter().map(|(_, _, _, n)| n).collect()
    }

    async fn acquire_specific_sidecar(
        self: &Arc<Self>,
        router: &Router,
        cluster: &dyn ClusterApi,
        backend_name: &str,
        model: &str,
        sticky_key: Option<&str>,
    ) -> Result<(BackendSpec, SidecarInflightGuard), String> {
        let entry = self
            .entries
            .get(backend_name)
            .ok_or_else(|| format!("no sidecar configured for {backend_name}"))?;
        let lock = Arc::clone(&entry.switch_lock);
        let primary_spec = entry.primary.clone();
        let sidecar_spec = entry.sidecar.clone();

        let _switch_guard = lock.lock().await;

        // Re-check under the per-box switch lock.
        let needs_flip = {
            let mut st = self.state.lock().expect("sidecar pool lock poisoned");
            let bs = st
                .boxes
                .get_mut(backend_name)
                .ok_or_else(|| format!("missing sidecar state for {backend_name}"))?;
            match bs.owner {
                EngineOwner::Sidecar => {
                    bs.sidecar_inflight += 1;
                    bs.last_sidecar_activity = unix_now_s();
                    false
                }
                EngineOwner::Primary => {
                    bs.owner = EngineOwner::SwitchingToSidecar;
                    bs.last_error = None;
                    true
                }
                EngineOwner::SwitchingToSidecar | EngineOwner::SwitchingToPrimary => {
                    return Err(format!("box {backend_name} is mid-switch"));
                }
            }
        };

        if !needs_flip {
            return Ok((
                sidecar_spec,
                SidecarInflightGuard {
                    pool: Arc::clone(self),
                    backend_name: backend_name.to_string(),
                    model: model.to_string(),
                    sticky_key: sticky_key.map(String::from),
                    succeeded: false,
                },
            ));
        }

        // Wait briefly for any in-flight DS4.1 request on this box to finish.
        let deadline = tokio::time::Instant::now() + DRAIN_WAIT_MAX;
        while router.inflight_of(&[backend_name.to_string()]) > 0 {
            if tokio::time::Instant::now() >= deadline {
                let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                if let Some(bs) = st.boxes.get_mut(backend_name) {
                    bs.owner = EngineOwner::Primary;
                    bs.last_error = Some("primary busy during drain".to_string());
                }
                st.flip_failures += 1;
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
        let unload_body = json!({ "model": self.cfg.primary_model }).to_string();
        match post_json(
            &primary_spec,
            "/v1/unload-model",
            &unload_body,
            self.api_key.as_deref(),
            UNLOAD_TIMEOUT,
        )
        .await
        {
            Ok((status, _)) if status.is_success() || status == StatusCode::NOT_FOUND => {
                let now = unix_now_s();
                let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                if let Some(bs) = st.boxes.get_mut(backend_name) {
                    bs.owner = EngineOwner::Sidecar;
                    bs.sidecar_inflight += 1;
                    bs.last_sidecar_activity = now;
                    bs.last_error = None;
                }
                st.flips_to_sidecar += 1;
                emit_structured_log(&json!({
                    "event": "sidecar_flip",
                    "backend": backend_name,
                    "from": "primary",
                    "to": "sidecar",
                    "model": model,
                }));
                Ok((
                    sidecar_spec,
                    SidecarInflightGuard {
                        pool: Arc::clone(self),
                        backend_name: backend_name.to_string(),
                        model: model.to_string(),
                        sticky_key: sticky_key.map(String::from),
                        succeeded: false,
                    },
                ))
            }
            Ok((status, body)) => {
                let msg = format!(
                    "primary unload returned {}: {}",
                    status.as_u16(),
                    String::from_utf8_lossy(&body)
                );
                let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                if let Some(bs) = st.boxes.get_mut(backend_name) {
                    bs.owner = EngineOwner::Primary;
                    bs.last_error = Some(msg.clone());
                }
                st.flip_failures += 1;
                emit_structured_log(&json!({
                    "event": "sidecar_flip_failed",
                    "backend": backend_name,
                    "target": "sidecar",
                    "error": msg,
                }));
                Err(msg)
            }
            Err(err) => {
                let msg = format!("primary unload failed: {err}");
                let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                if let Some(bs) = st.boxes.get_mut(backend_name) {
                    bs.owner = EngineOwner::Primary;
                    bs.last_error = Some(msg.clone());
                }
                st.flip_failures += 1;
                emit_structured_log(&json!({
                    "event": "sidecar_flip_failed",
                    "backend": backend_name,
                    "target": "sidecar",
                    "error": msg,
                }));
                Err(msg)
            }
        }
    }

    pub async fn reclaim_box_to_primary(&self, backend_name: &str) -> Result<(), String> {
        let entry = self
            .entries
            .get(backend_name)
            .ok_or_else(|| format!("no sidecar configured for {backend_name}"))?;
        let lock = Arc::clone(&entry.switch_lock);
        let sidecar_spec = entry.sidecar.clone();

        let _switch_guard = lock.lock().await;

        {
            let mut st = self.state.lock().expect("sidecar pool lock poisoned");
            let bs = st
                .boxes
                .get_mut(backend_name)
                .ok_or_else(|| format!("missing sidecar state for {backend_name}"))?;
            match bs.owner {
                EngineOwner::Primary => return Ok(()),
                EngineOwner::Sidecar => {
                    if bs.sidecar_inflight > 0 {
                        return Err(format!("box {backend_name} sidecar busy"));
                    }
                    bs.owner = EngineOwner::SwitchingToPrimary;
                }
                EngineOwner::SwitchingToSidecar | EngineOwner::SwitchingToPrimary => {
                    return Err(format!("box {backend_name} mid-switch"));
                }
            }
        }

        // Unload every configured sidecar model with if_idle: true before giving GPU back to Primary.
        for model in &self.cfg.models {
            let body = json!({ "model": model, "if_idle": true }).to_string();
            match post_json(
                &sidecar_spec,
                "/v1/unload-model",
                &body,
                self.api_key.as_deref(),
                UNLOAD_TIMEOUT,
            )
            .await
            {
                Ok((status, _)) if status.is_success() || status == StatusCode::NOT_FOUND => {}
                Ok((status, resp_body)) => {
                    let msg = format!(
                        "sidecar unload {model} returned {}: {}",
                        status.as_u16(),
                        String::from_utf8_lossy(&resp_body)
                    );
                    let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                    if let Some(bs) = st.boxes.get_mut(backend_name) {
                        bs.owner = EngineOwner::Sidecar;
                        bs.last_error = Some(msg.clone());
                    }
                    st.flip_failures += 1;
                    return Err(msg);
                }
                Err(err) => {
                    let msg = format!("sidecar unload {model} failed: {err}");
                    let mut st = self.state.lock().expect("sidecar pool lock poisoned");
                    if let Some(bs) = st.boxes.get_mut(backend_name) {
                        bs.owner = EngineOwner::Sidecar;
                        bs.last_error = Some(msg.clone());
                    }
                    st.flip_failures += 1;
                    return Err(msg);
                }
            }
        }

        let mut st = self.state.lock().expect("sidecar pool lock poisoned");
        if let Some(bs) = st.boxes.get_mut(backend_name) {
            bs.owner = EngineOwner::Primary;
            bs.loaded_models.clear();
            bs.last_error = None;
        }
        st.sticky.retain(|_, b| b != backend_name);
        st.flips_to_primary += 1;
        emit_structured_log(&json!({
            "event": "sidecar_flip",
            "backend": backend_name,
            "from": "sidecar",
            "to": "primary",
        }));
        Ok(())
    }

    /// Merge `/v1/models` from one healthy Primary and one healthy Sidecar, deduplicated by `id`.
    pub async fn merged_models_json(&self, auth_header: Option<&str>) -> Option<Value> {
        if !self.enabled() {
            return None;
        }
        let primary_specs: Vec<BackendSpec> = self
            .order
            .iter()
            .filter_map(|n| self.entries.get(n).map(|e| e.primary.clone()))
            .collect();
        let sidecar_specs: Vec<BackendSpec> = self
            .order
            .iter()
            .filter_map(|n| self.entries.get(n).map(|e| e.sidecar.clone()))
            .collect();

        let primary_json = fetch_first_models(&primary_specs, auth_header, self.api_key.as_deref()).await;
        let sidecar_json = fetch_first_models(&sidecar_specs, auth_header, self.api_key.as_deref()).await;

        let mut merged: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        for src in [primary_json, sidecar_json].into_iter().flatten() {
            if let Some(arr) = src.get("data").and_then(|v| v.as_array()) {
                for item in arr {
                    if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                        if seen.insert(id.to_string()) {
                            merged.push(item.clone());
                        }
                    }
                }
            }
        }
        if merged.is_empty() {
            return None;
        }
        Some(json!({
            "object": "list",
            "data": merged,
        }))
    }

    /// Live status snapshot for `/router.json`.
    pub fn report(&self) -> Value {
        let now = unix_now_s();
        let st = self.state.lock().expect("sidecar pool lock poisoned");
        let mut boxes = serde_json::Map::new();
        for name in &self.order {
            if let Some(bs) = st.boxes.get(name) {
                let mut loaded: Vec<String> = bs.loaded_models.iter().cloned().collect();
                loaded.sort();
                let idle_s = if bs.owner == EngineOwner::Sidecar && bs.sidecar_inflight == 0 && bs.last_sidecar_activity > 0.0 {
                    Some(((now - bs.last_sidecar_activity).max(0.0) * 10.0).round() / 10.0)
                } else {
                    None
                };
                boxes.insert(
                    name.clone(),
                    json!({
                        "owner": bs.owner.as_str(),
                        "sidecar_inflight": bs.sidecar_inflight,
                        "loaded_models": loaded,
                        "idle_s": idle_s,
                        "last_error": bs.last_error,
                    }),
                );
            }
        }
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

async fn probe_loaded_models(spec: &BackendSpec, api_key: Option<&str>) -> Vec<String> {
    let Ok((status, body)) =
        get_json(spec, "/v1/models", None, api_key, MODELS_FETCH_TIMEOUT).await
    else {
        return Vec::new();
    };
    if !status.is_success() {
        return Vec::new();
    }
    let Ok(val) = serde_json::from_slice::<Value>(&body) else {
        return Vec::new();
    };
    let Some(arr) = val.get("data").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut loaded = Vec::new();
    for item in arr {
        let is_loaded = item.get("loaded").and_then(|v| v.as_bool()).unwrap_or(false)
            || item
                .get("bytes_resident")
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
                > 0;
        if is_loaded {
            if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                loaded.push(id.to_string());
            }
        }
    }
    loaded
}

async fn fetch_first_models(
    specs: &[BackendSpec],
    auth_header: Option<&str>,
    api_key: Option<&str>,
) -> Option<Value> {
    for spec in specs {
        if let Ok((status, body)) =
            get_json(spec, "/v1/models", auth_header, api_key, MODELS_FETCH_TIMEOUT).await
        {
            if status.is_success() {
                if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                    return Some(val);
                }
            }
        }
    }
    None
}

async fn get_json(
    spec: &BackendSpec,
    path: &str,
    auth_header: Option<&str>,
    api_key: Option<&str>,
    timeout: Duration,
) -> Result<(StatusCode, Bytes), String> {
    let addr = spec.addr();
    let stream = tokio::time::timeout(Duration::from_secs_f64(CONNECT_S), TcpStream::connect(&addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect to {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| format!("handshake {addr}: {e}"))?;
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut rb = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(http::header::HOST, &addr);
    if let Some(ah) = auth_header {
        rb = rb.header(http::header::AUTHORIZATION, ah);
    } else if let Some(key) = api_key {
        rb = rb.header(http::header::AUTHORIZATION, format!("Bearer {key}"));
    }
    let req = rb
        .body(Full::new(Bytes::new()))
        .map_err(|e| format!("build request: {e}"))?;

    let res = tokio::time::timeout(timeout, async {
        let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let status = resp.status();
        let body = Limited::new(resp.into_body(), MAX_ADMIN_BODY_BYTES)
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok::<_, String>((status, body))
    })
    .await;
    conn_task.abort();
    match res {
        Ok(r) => r,
        Err(_) => Err(format!("timeout GET {path} on {addr}")),
    }
}

async fn post_json(
    spec: &BackendSpec,
    path: &str,
    body_str: &str,
    api_key: Option<&str>,
    timeout: Duration,
) -> Result<(StatusCode, Bytes), String> {
    let addr = spec.addr();
    let stream = tokio::time::timeout(Duration::from_secs_f64(CONNECT_S), TcpStream::connect(&addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect to {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| format!("handshake {addr}: {e}"))?;
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let bytes = Bytes::from(body_str.as_bytes().to_vec());
    let mut rb = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(http::header::HOST, &addr)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::CONTENT_LENGTH, bytes.len().to_string());
    if let Some(key) = api_key {
        rb = rb.header(http::header::AUTHORIZATION, format!("Bearer {key}"));
    }
    let req = rb
        .body(Full::new(bytes))
        .map_err(|e| format!("build request: {e}"))?;

    let res = tokio::time::timeout(timeout, async {
        let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let status = resp.status();
        let body = Limited::new(resp.into_body(), MAX_ADMIN_BODY_BYTES)
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok::<_, String>((status, body))
    })
    .await;
    conn_task.abort();
    match res {
        Ok(r) => r,
        Err(_) => Err(format!("timeout POST {path} on {addr}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::NoopCluster;
    use http::Response;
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
                if let Some(bs) = st.boxes.get_mut(name) {
                    bs.last_sidecar_activity = unix_now_s() - 120.0;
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
}
