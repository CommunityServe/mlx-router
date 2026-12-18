//! Background Mover for idle evacuation, rebalancing, and preimport (owned by V2-U6).

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::sync::{watch, Notify};

use crate::cluster::layout::{is_drained, read_borrow};
use crate::cluster::peer_fetch::{fetch_wait_cap, FetchOutcome, PeerFetchCoordinator};
use crate::types::{
    unix_now_s, BackendSpec, CacheTransport, MoverConfig, PeerFetchResult, PromptCredit,
};

/// Default tuning constants matching `ds41-router.py:72-80`.
pub const DEFAULT_ACTIVE_S: f64 = 120.0;
pub const DEFAULT_MOVE_COOLDOWN_S: f64 = 600.0;
pub const DEFAULT_MIXED_BUILD_PAIR_BLOCK_S: f64 = 10.0;
pub const DEFAULT_UNMOVABLE_S: f64 = 3600.0;
pub const DEFAULT_MOVE_FETCH_S: f64 = 60.0;
pub const DEFAULT_EVAC_ACTIVE_S: f64 = 600.0;
pub const DEFAULT_EVAC_IDLE_MAX_S: f64 = 6.0 * 3600.0;
pub const DEFAULT_EVAC_BUDGET_S: f64 = 60.0;

const MEMORY_REFUSAL_REASONS: &[&str] = &["memory_refused", "no_memory", "import_no_room"];

/// Configurable timing/budget knobs for `Mover`.
#[derive(Debug, Clone)]
pub struct MoverTuning {
    pub active_s: f64,
    pub move_cooldown_s: f64,
    pub mixed_build_pair_block_s: f64,
    pub unmovable_s: f64,
    pub move_fetch_s: f64,
    pub evac_active_s: f64,
    pub evac_idle_max_s: f64,
    pub evac_budget_s: f64,
}

impl Default for MoverTuning {
    fn default() -> Self {
        Self {
            active_s: DEFAULT_ACTIVE_S,
            move_cooldown_s: DEFAULT_MOVE_COOLDOWN_S,
            mixed_build_pair_block_s: DEFAULT_MIXED_BUILD_PAIR_BLOCK_S,
            unmovable_s: DEFAULT_UNMOVABLE_S,
            move_fetch_s: DEFAULT_MOVE_FETCH_S,
            evac_active_s: DEFAULT_EVAC_ACTIVE_S,
            evac_idle_max_s: DEFAULT_EVAC_IDLE_MAX_S,
            evac_budget_s: DEFAULT_EVAC_BUDGET_S,
        }
    }
}

/// Candidate metadata for idle evacuation and preimport ordering.
#[derive(Debug, Clone, PartialEq)]
pub struct IdleCandidate {
    pub key: String,
    pub tokens: Option<u64>,
    pub last: f64,
}

/// Classify a peer-fetch outcome into a `Mover` verdict (`"flip"`, `"mixed-build"`, `"pair"`, `"unmovable"`, `"key"`).
pub fn move_verdict(outcome: &str, import_message: &str) -> &'static str {
    if outcome == "imported" {
        return "flip";
    }
    if outcome == "mixed_build" {
        return "mixed-build";
    }
    if outcome == "import_409" || outcome == "pull_409" {
        let lower = import_message.to_ascii_lowercase();
        if lower.contains("stale or duplicate") || lower == "duplicate" {
            return "flip";
        }
    }
    if outcome == "import_422" || outcome == "pull_422" {
        return "pair";
    }
    if outcome == "export_422" || outcome == "offer_422" {
        return "unmovable";
    }
    "key"
}

fn text_is_memory_refusal(text: &str) -> bool {
    text.contains("does not fit in GPU memory")
        || (text.contains("requires ~") && text.contains("GPU memory but only"))
}

/// True if an import/pull failure represents destination GPU memory exhaustion.
pub fn import_memory_refusal(outcome: &str, message: &str) -> bool {
    if matches!(
        outcome,
        "import_507" | "pull_507" | "import_no_memory" | "import_no_room"
    ) {
        return true;
    }
    let reason = message.split(':').next().unwrap_or("").trim();
    if MEMORY_REFUSAL_REASONS.contains(&reason) {
        return true;
    }
    message.contains("\"reason\":\"memory_refused\"")
        || message.contains("\"reason\":\"import_no_room\"")
        || text_is_memory_refusal(message)
}

/// Order idle candidates: known token sizes largest-first, unknown sizes after known, ties by most recent `last`.
pub fn order_idle_candidates(items: &[IdleCandidate]) -> Vec<String> {
    let mut sorted: Vec<&IdleCandidate> = items.iter().collect();
    sorted.sort_by(|a, b| {
        let a_unk = a.tokens.is_none();
        let b_unk = b.tokens.is_none();
        a_unk
            .cmp(&b_unk)
            .then_with(|| b.tokens.unwrap_or(0).cmp(&a.tokens.unwrap_or(0)))
            .then_with(|| b.last.total_cmp(&a.last))
    });
    sorted.into_iter().map(|c| c.key.clone()).collect()
}

/// Return top `floor(budget_s / seconds_per_move)` ordered idle candidate keys.
pub fn idle_candidates_within_budget(
    items: &[IdleCandidate],
    seconds_per_move: f64,
    budget_s: f64,
) -> Vec<String> {
    if seconds_per_move <= 0.0 || budget_s <= 0.0 {
        return Vec::new();
    }
    let count = (budget_s / seconds_per_move).floor().max(0.0) as usize;
    order_idle_candidates(items)
        .into_iter()
        .take(count)
        .collect()
}

/// Kind of background move.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveKind {
    Rebalance,
    Evacuate,
    EvacuateIdle,
    Preimport,
}

impl MoveKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MoveKind::Rebalance => "rebalance",
            MoveKind::Evacuate => "evacuate",
            MoveKind::EvacuateIdle => "evacuate_idle",
            MoveKind::Preimport => "preimport",
        }
    }

    pub fn is_evacuation(self) -> bool {
        matches!(self, MoveKind::Evacuate | MoveKind::EvacuateIdle)
    }
}

/// Snapshot of a backend's routing/health/load state for `Mover` target selection.
#[derive(Debug, Clone)]
pub struct BackendMoverSnapshot {
    pub spec: BackendSpec,
    pub down: bool,
    pub drained: bool,
    pub admits: bool,
    pub tp_width: u32,
    pub inflight: usize,
    pub routed: u64,
    pub active_sessions: usize,
}

fn is_width_promotion(
    src: &BackendMoverSnapshot,
    dst: &BackendMoverSnapshot,
    dst_reserved_by_self: usize,
) -> bool {
    dst.tp_width > src.tp_width
        && src.active_sessions >= 1
        && dst.active_sessions == 0
        && dst.inflight.saturating_sub(dst_reserved_by_self) == 0
}

fn should_rebalance_pair(
    src: &BackendMoverSnapshot,
    dst: &BackendMoverSnapshot,
    dst_reserved_by_self: usize,
) -> bool {
    src.active_sessions >= dst.active_sessions + 2
        || is_width_promotion(src, dst, dst_reserved_by_self)
}

/// Result returned by `Mover::preimport`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreimportReport {
    pub enabled: bool,
    pub candidates: usize,
    pub moved: usize,
    pub cold: usize,
    pub untagged: usize,
}

/// Host abstraction bridging `Mover` to `Router` & `SwitchController`.
pub trait MoverHost: Send + Sync {
    fn layout_dir(&self) -> &Path;
    fn fetch_enabled(&self) -> bool;
    fn backends(&self) -> Vec<BackendMoverSnapshot>;
    fn table_home(&self, key: &str) -> Option<String>;
    fn export_sid(&self, key: &str) -> Option<String>;
    fn session_size(&self, key: &str) -> Option<u64>;
    fn active_session_keys(&self, backend_name: &str, max_age_s: f64) -> Vec<String>;
    fn idle_candidates(
        &self,
        backend_name: &str,
        max_age_s: f64,
        exclude: &HashSet<String>,
    ) -> Vec<IdleCandidate>;
    fn preimport_candidates(
        &self,
        leader_name: &str,
        max_age_s: f64,
    ) -> (Vec<(String, IdleCandidate)>, usize);
    fn acquire_inflight(&self, backend_name: &str);
    fn release_inflight(&self, backend_name: &str);
    /// False while a box is held for a layout transition or serves in a formed group:
    /// no cache moves in or out of it.
    fn transfer_open(&self, _backend_name: &str) -> bool {
        true
    }
    fn preimport_open(&self, backend_name: &str) -> bool {
        self.transfer_open(backend_name)
    }
    fn snapshot_credit(&self, key: &str, sid: &str, src: &str) -> Option<PromptCredit>;
    fn commit_flip(
        &self,
        key: &str,
        src: &str,
        dst: &str,
        sid: &str,
        credit: Option<PromptCredit>,
    ) -> bool;
    fn auth_headers(&self) -> HeaderMap;
    fn log_event(&self, entry: Value);
}

/// Transfer executor abstraction used by `Mover` (implemented by `PeerFetchCoordinator` or `CacheTransport`).
#[async_trait]
pub trait MoveTransferExecutor: Send + Sync {
    async fn execute_move(
        &self,
        key: &str,
        sid: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        auth_headers: &HeaderMap,
        timeout: Duration,
    ) -> PeerFetchResult;
}

/// Wraps `PeerFetchCoordinator` as a `MoveTransferExecutor`.
pub struct CoordinatorMoveExecutor {
    coordinator: Arc<PeerFetchCoordinator>,
}

impl CoordinatorMoveExecutor {
    pub fn new(coordinator: Arc<PeerFetchCoordinator>) -> Self {
        Self { coordinator }
    }
}

#[async_trait]
impl MoveTransferExecutor for CoordinatorMoveExecutor {
    async fn execute_move(
        &self,
        key: &str,
        sid: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        auth_headers: &HeaderMap,
        timeout: Duration,
    ) -> PeerFetchResult {
        // Mover already holds src & dst inflight across the entire move lifecycle.
        let outcome = self
            .coordinator
            .fetch_or_wait(key, sid, src, dst, auth_headers, Some(timeout), false)
            .await;
        match outcome {
            FetchOutcome::Leader(res) | FetchOutcome::WaitedImported(res) => res,
            FetchOutcome::WaitedFailed { result, .. } => result,
            FetchOutcome::WaitedTimeout => PeerFetchResult {
                ok: false,
                transport: "coordinator".to_string(),
                stage: Some("import".to_string()),
                outcome: "import_timeout".to_string(),
                message: format!(
                    "waited past {}s cap",
                    fetch_wait_cap(timeout.as_secs_f64()).as_secs()
                ),
                bytes: 0,
                offer_ms: None,
                transfer_ms: None,
                attach_ms: None,
                total_ms: timeout.as_secs_f64() * 1000.0,
                terminal: true,
                memory_refused: false,
                duplicate: false,
            },
        }
    }
}

/// Wraps any `CacheTransport` directly as a `MoveTransferExecutor`.
pub struct TransportMoveExecutor {
    transport: Arc<dyn CacheTransport>,
}

impl TransportMoveExecutor {
    pub fn new(transport: Arc<dyn CacheTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl MoveTransferExecutor for TransportMoveExecutor {
    async fn execute_move(
        &self,
        _key: &str,
        sid: &str,
        src: &BackendSpec,
        dst: &BackendSpec,
        auth_headers: &HeaderMap,
        timeout: Duration,
    ) -> PeerFetchResult {
        let deadline = tokio::time::Instant::now() + timeout;
        self.transport
            .transfer(src, dst, sid, auth_headers, deadline)
            .await
    }
}

#[derive(Debug, Clone)]
struct QueuedMove {
    key: String,
    src: String,
    dst: Option<String>,
    kind: MoveKind,
}

#[derive(Default)]
struct MoverState {
    queue: VecDeque<QueuedMove>,
    pending: HashSet<String>,
    pending_src: HashMap<String, String>,
    parked: HashMap<String, QueuedMove>,
    touched: HashSet<String>,
    key_inflight: HashMap<String, usize>,
    chat_keys: HashSet<String>,
    cooldown: HashMap<String, Instant>,
    pair_block: HashMap<(String, String), Instant>,
    unmovable: HashMap<String, Instant>,
    moved: u64,
    dropped: u64,
    failed: HashMap<String, u64>,
    evacuations: u64,
    drain_state: HashMap<String, bool>,
    evac_started: HashMap<String, Instant>,
    move_durations: VecDeque<f64>,
}

struct ReservedInflightGuard {
    host: Arc<dyn MoverHost>,
    src: String,
    dst: Option<String>,
    disarmed: bool,
}

impl ReservedInflightGuard {
    fn new(host: Arc<dyn MoverHost>, src: String, dst: Option<String>) -> Self {
        Self {
            host,
            src,
            dst,
            disarmed: false,
        }
    }

    fn retarget(&mut self, next_dst: Option<String>) {
        if self.dst == next_dst {
            return;
        }
        if let Some(ref prev) = self.dst {
            self.host.release_inflight(prev);
        }
        if let Some(ref next) = next_dst {
            self.host.acquire_inflight(next);
        }
        self.dst = next_dst;
    }

    /// Keep inflight reservations intact (used when parking an active-request evacuation).
    fn keep_parked(mut self) {
        self.disarmed = true;
    }
}

impl Drop for ReservedInflightGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        self.host.release_inflight(&self.src);
        if let Some(ref d) = self.dst {
            self.host.release_inflight(d);
        }
    }
}

struct MoveLog<'a> {
    key: &'a str,
    src: &'a str,
    dst: Option<&'a str>,
    kind: MoveKind,
    verdict: &'a str,
    outcome: &'a str,
    started: Instant,
    message: &'a str,
}

/// Background evacuation, rebalancing, and preimport controller.
pub struct Mover {
    config: MoverConfig,
    tuning: MoverTuning,
    host: Arc<dyn MoverHost>,
    executor: Arc<dyn MoveTransferExecutor>,
    state: std::sync::Mutex<MoverState>,
    wake: Arc<Notify>,
    pending_done: Arc<Notify>,
}

impl Mover {
    pub fn new(
        config: MoverConfig,
        host: Arc<dyn MoverHost>,
        executor: Arc<dyn MoveTransferExecutor>,
    ) -> Self {
        Self::with_tuning(config, MoverTuning::default(), host, executor)
    }

    pub fn with_tuning(
        config: MoverConfig,
        tuning: MoverTuning,
        host: Arc<dyn MoverHost>,
        executor: Arc<dyn MoveTransferExecutor>,
    ) -> Self {
        let mut drain_state = HashMap::new();
        for b in host.backends() {
            drain_state.insert(b.spec.name, false);
        }
        Self {
            config,
            tuning,
            host,
            executor,
            state: std::sync::Mutex::new(MoverState {
                drain_state,
                ..Default::default()
            }),
            wake: Arc::new(Notify::new()),
            pending_done: Arc::new(Notify::new()),
        }
    }

    pub fn enabled(&self) -> bool {
        self.config.enabled && self.host.fetch_enabled()
    }

    fn enqueue_locked(
        state: &mut MoverState,
        host: &dyn MoverHost,
        key: &str,
        src: &str,
        dst: Option<&str>,
        kind: MoveKind,
        front: bool,
    ) -> bool {
        let now = Instant::now();
        if state.pending.contains(key) || state.unmovable.get(key).is_some_and(|&exp| exp > now) {
            return false;
        }
        let mv = QueuedMove {
            key: key.to_string(),
            src: src.to_string(),
            dst: dst.map(ToString::to_string),
            kind,
        };
        if front {
            state.queue.push_front(mv);
        } else {
            state.queue.push_back(mv);
        }
        state.pending.insert(key.to_string());
        state.pending_src.insert(key.to_string(), src.to_string());
        host.acquire_inflight(src);
        if let Some(d) = dst {
            host.acquire_inflight(d);
        }
        if kind == MoveKind::Evacuate {
            state.evacuations += 1;
        }
        true
    }

    /// Enqueue a background move. Holds `src` (and `dst` if provided) inflight until processed or dropped.
    pub fn enqueue(&self, key: &str, src: &str, dst: Option<&str>, kind: MoveKind, front: bool) -> bool {
        let ok = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            Self::enqueue_locked(&mut state, self.host.as_ref(), key, src, dst, kind, front)
        };
        if ok {
            self.wake.notify_one();
        }
        ok
    }

    /// Track request arrival for `key` so active-key evacuations park and in-flight flips are suppressed.
    pub fn begin_key_request(&self, key: &str, exportable: bool) {
        let mut state = self.state.lock().expect("mover mutex poisoned");
        *state.key_inflight.entry(key.to_string()).or_insert(0) += 1;
        if exportable {
            state.chat_keys.insert(key.to_string());
        }
        if state.pending.contains(key) {
            state.touched.insert(key.to_string());
        }
    }

    /// Release request tracking for `key`, waking any parked evacuation or considering rebalance.
    pub fn finish_key_request(&self, key: &str) {
        let mut should_wake = false;
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            let count = state.key_inflight.get(key).copied().unwrap_or(0);
            if count > 1 {
                state.key_inflight.insert(key.to_string(), count - 1);
                return;
            }
            state.key_inflight.remove(key);
            let had_chat = state.chat_keys.remove(key);
            if let Some(parked_mv) = state.parked.remove(key) {
                state.queue.push_front(parked_mv);
                should_wake = true;
            } else if had_chat {
                should_wake = self.consider_locked(&mut state, key);
            }
        }
        if should_wake {
            self.wake.notify_one();
        }
    }

    /// Consider rebalancing `key` if its home backend leads the lightest target by >= 2 active sessions.
    pub fn consider_key(&self, key: &str) -> bool {
        let enqueued = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            self.consider_locked(&mut state, key)
        };
        if enqueued {
            self.wake.notify_one();
        }
        enqueued
    }

    fn consider_locked(&self, state: &mut MoverState, key: &str) -> bool {
        let now = Instant::now();
        if !self.enabled()
            || state.pending.contains(key)
            || state.unmovable.get(key).is_some_and(|&exp| exp > now)
        {
            return false;
        }
        if self.host.export_sid(key).is_none() {
            return false;
        }
        if state.cooldown.get(key).is_some_and(|&exp| exp > now) {
            return false;
        }
        let Some(home_name) = self.host.table_home(key) else {
            return false;
        };
        let snapshots = self.host.backends();
        let Some(home) = snapshots.iter().find(|b| b.spec.name == home_name) else {
            return false;
        };
        if home.down || home.drained || !self.host.transfer_open(&home_name) {
            return false;
        }
        let Some(target) = self.best_rebalance_target(
            state,
            &snapshots,
            home,
            None,
            now,
        ) else {
            return false;
        };
        Self::enqueue_locked(
            state,
            self.host.as_ref(),
            key,
            &home_name,
            Some(&target.spec.name),
            MoveKind::Rebalance,
            false,
        )
    }

    fn best_rebalance_target<'a>(
        &self,
        state: &MoverState,
        snapshots: &'a [BackendMoverSnapshot],
        src: &BackendMoverSnapshot,
        reserved_dst: Option<&str>,
        now: Instant,
    ) -> Option<&'a BackendMoverSnapshot> {
        Self::ranked_targets(snapshots, &src.spec.name, &HashSet::new())
            .into_iter()
            .find(|b| {
                let reserved = usize::from(reserved_dst == Some(b.spec.name.as_str()));
                self.host.transfer_open(&b.spec.name)
                    && should_rebalance_pair(src, b, reserved)
                    && state
                        .pair_block
                        .get(&(src.spec.name.clone(), b.spec.name.clone()))
                        .is_none_or(|&exp| exp <= now)
            })
    }

    fn ranked_targets<'a>(
        snapshots: &'a [BackendMoverSnapshot],
        src_name: &str,
        tried: &HashSet<String>,
    ) -> Vec<&'a BackendMoverSnapshot> {
        let mut cands: Vec<&BackendMoverSnapshot> = snapshots
            .iter()
            .filter(|b| {
                b.spec.name != src_name
                    && !b.down
                    && !b.drained
                    && b.admits
                    && !tried.contains(&b.spec.name)
            })
            .collect();
        cands.sort_by_key(|b| {
            (
                b.active_sessions,
                b.inflight,
                std::cmp::Reverse(b.tp_width.max(1)),
                b.routed,
            )
        });
        cands
    }

    /// Scan `layout_dir` drains/borrows and enqueue evacuations on newly drained backends.
    pub fn scan_drains(&self) {
        let enabled = self.enabled();
        let snapshots = self.host.backends();
        let layout_dir = self.host.layout_dir();
        let mut woke = false;

        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            for b in &snapshots {
                let name = &b.spec.name;
                let drained = b.drained || is_drained(layout_dir, name);
                let was_drained = state.drain_state.get(name).copied().unwrap_or(false);
                state.drain_state.insert(name.clone(), drained);
                if !drained {
                    state.evac_started.remove(name);
                }
                if !enabled || !drained || was_drained {
                    continue;
                }
                // Stopped source cannot export over HTTP; skip queuing doomed exports.
                if read_borrow(layout_dir, name)
                    .and_then(|info| info.phase)
                    .as_deref()
                    == Some("stopped")
                {
                    continue;
                }

                let active_keys = self.host.active_session_keys(name, self.tuning.evac_active_s);
                for key in &active_keys {
                    if Self::enqueue_locked(
                        &mut state,
                        self.host.as_ref(),
                        key,
                        name,
                        None,
                        MoveKind::Evacuate,
                        false,
                    ) {
                        woke = true;
                    }
                }
                let mut exclude: HashSet<String> = active_keys.into_iter().collect();
                exclude.extend(state.pending.iter().cloned());
                let idle = self
                    .host
                    .idle_candidates(name, self.tuning.evac_idle_max_s, &exclude);
                let estimate = if state.move_durations.is_empty() {
                    1.0
                } else {
                    state.move_durations.iter().sum::<f64>() / state.move_durations.len() as f64
                };
                for key in idle_candidates_within_budget(&idle, estimate, self.tuning.evac_budget_s)
                {
                    if Self::enqueue_locked(
                        &mut state,
                        self.host.as_ref(),
                        &key,
                        name,
                        None,
                        MoveKind::EvacuateIdle,
                        false,
                    ) {
                        woke = true;
                    }
                }
            }
        }

        if woke {
            self.wake.notify_one();
        }
    }

    /// Proactively enqueue idle active sessions from overloaded backends onto lighter healthy
    /// backends so step-downs (e.g. TP4 -> 2xTP2 / 4xTP1) redistribute KV caches immediately.
    pub fn scan_rebalance(&self) {
        if !self.enabled() {
            return;
        }
        let snapshots = self.host.backends();
        let eligible: Vec<&BackendMoverSnapshot> = snapshots
            .iter()
            .filter(|b| !b.down && !b.drained && b.admits && self.host.transfer_open(&b.spec.name))
            .collect();
        if eligible.len() < 2 {
            return;
        }
        let Some(min_active) = eligible.iter().map(|b| b.active_sessions).min() else {
            return;
        };
        let mut woke = false;
        let candidates: Vec<(String, usize, Vec<String>)> = eligible
            .iter()
            .filter_map(|src| {
                let load_budget = if src.active_sessions >= min_active + 2 {
                    (src.active_sessions - min_active) / 2
                } else {
                    0
                };
                let promo_budget = if eligible
                    .iter()
                    .any(|dst| dst.spec.name != src.spec.name && is_width_promotion(src, dst, 0))
                {
                    1
                } else {
                    0
                };
                let budget = load_budget.max(promo_budget);
                if budget == 0 {
                    return None;
                }
                let keys = self
                    .host
                    .active_session_keys(&src.spec.name, self.tuning.evac_active_s);
                Some((src.spec.name.clone(), budget, keys))
            })
            .collect();
        if candidates.is_empty() {
            return;
        }
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            for (src_name, budget, keys) in candidates {
                let pending_for_src = state
                    .pending_src
                    .values()
                    .filter(|s| s.as_str() == src_name.as_str())
                    .count();
                let mut need = budget.saturating_sub(pending_for_src);
                if need == 0 {
                    continue;
                }
                for key in keys {
                    if need == 0 {
                        break;
                    }
                    if state.key_inflight.get(&key).copied().unwrap_or(0) > 0 {
                        continue;
                    }
                    if self.host.table_home(&key).as_deref() != Some(src_name.as_str()) {
                        continue;
                    }
                    if self.consider_locked(&mut state, &key) {
                        need -= 1;
                        woke = true;
                    }
                }
            }
        }
        if woke {
            self.wake.notify_one();
        }
    }

    /// Move active sessions from all other backends onto `leader_name` before a TP4 step-up.
    pub async fn preimport(&self, leader_name: &str, budget: Duration) -> PreimportReport {
        self.preimport_from(leader_name, None, budget).await
    }

    /// `preimport` limited to sessions homed on `sources`, for a group that covers only some boxes.
    pub async fn preimport_from(
        &self,
        leader_name: &str,
        sources: Option<&[String]>,
        budget: Duration,
    ) -> PreimportReport {
        if !self.enabled() {
            return PreimportReport {
                enabled: false,
                candidates: 0,
                moved: 0,
                cold: 0,
                untagged: 0,
            };
        }

        let (mut tagged_items, untagged) = self
            .host
            .preimport_candidates(leader_name, self.tuning.evac_active_s);
        if let Some(sources) = sources {
            tagged_items.retain(|(home, _)| sources.contains(home));
        }
        let home_map: HashMap<String, String> = tagged_items
            .iter()
            .map(|(home, c)| (c.key.clone(), home.clone()))
            .collect();
        let candidates_only: Vec<IdleCandidate> =
            tagged_items.into_iter().map(|(_, c)| c).collect();
        let ordered_keys = order_idle_candidates(&candidates_only);

        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            for key in &ordered_keys {
                if let Some(src) = home_map.get(key) {
                    Self::enqueue_locked(
                        &mut state,
                        self.host.as_ref(),
                        key,
                        src,
                        Some(leader_name),
                        MoveKind::Preimport,
                        false,
                    );
                }
            }
        }
        if !ordered_keys.is_empty() {
            self.wake.notify_one();
        }

        let deadline = tokio::time::Instant::now() + budget;
        let key_set: HashSet<&str> = ordered_keys.iter().map(String::as_str).collect();
        loop {
            // Register for pending_done BEFORE inspecting state.pending so notify_waiters()
            // cannot fire in between and cause a lost wakeup until `deadline`.
            let notified = self.pending_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let any_pending = {
                let state = self.state.lock().expect("mover mutex poisoned");
                key_set.iter().any(|k| state.pending.contains(*k))
            };
            if !any_pending {
                break;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let _ = tokio::time::timeout(deadline.saturating_duration_since(now), notified).await;
        }

        let moved = ordered_keys
            .iter()
            .filter(|k| self.host.table_home(k).as_deref() == Some(leader_name))
            .count();
        let total_candidates = ordered_keys.len() + untagged;
        PreimportReport {
            enabled: true,
            candidates: total_candidates,
            moved,
            cold: total_candidates.saturating_sub(moved),
            untagged,
        }
    }

    /// Synchronously evacuate active sticky sessions off `backend_name` onto other healthy
    /// Primary backends before `backend_name` unloads its primary model (e.g., for a sidecar flip).
    /// Returns the number of sessions moved off `backend_name` within `budget`.
    pub async fn evacuate_backend(&self, backend_name: &str, budget: Duration) -> usize {
        if !self.enabled() || budget.is_zero() {
            return 0;
        }
        let active_keys = self
            .host
            .active_session_keys(backend_name, self.tuning.evac_active_s);
        if active_keys.is_empty() {
            return 0;
        }
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            for key in &active_keys {
                Self::enqueue_locked(
                    &mut state,
                    self.host.as_ref(),
                    key,
                    backend_name,
                    None,
                    MoveKind::Evacuate,
                    true,
                );
            }
        }
        self.wake.notify_one();

        let deadline = tokio::time::Instant::now() + budget;
        let key_set: HashSet<&str> = active_keys.iter().map(String::as_str).collect();
        loop {
            let notified = self.pending_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let any_pending = {
                let state = self.state.lock().expect("mover mutex poisoned");
                key_set.iter().any(|k| state.pending.contains(*k))
            };
            if !any_pending {
                break;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let _ = tokio::time::timeout(deadline.saturating_duration_since(now), notified).await;
        }

        active_keys
            .iter()
            .filter(|k| self.host.table_home(k).as_deref() != Some(backend_name))
            .count()
    }

    fn evacuation_budget_remaining(
        state: &MoverState,
        evac_budget_s: f64,
        src: &str,
        now: Instant,
    ) -> f64 {
        match state.evac_started.get(src) {
            Some(&started) => evac_budget_s - now.saturating_duration_since(started).as_secs_f64(),
            None => evac_budget_s,
        }
    }

    fn drop_reason(
        &self,
        state: &MoverState,
        mv: &QueuedMove,
        dst: Option<&BackendMoverSnapshot>,
        snapshots: &[BackendMoverSnapshot],
        now: Instant,
    ) -> Option<&'static str> {
        if !self.enabled() {
            return Some("disabled");
        }
        if state.key_inflight.get(&mv.key).copied().unwrap_or(0) > 0 {
            return Some("busy");
        }
        if self.host.table_home(&mv.key).as_deref() != Some(mv.src.as_str()) {
            return Some("moved");
        }
        let Some(src_snap) = snapshots.iter().find(|b| b.spec.name == mv.src) else {
            return Some("moved");
        };
        if src_snap.down {
            return Some("moved");
        }
        let is_open = |name: &str| {
            if mv.kind == MoveKind::Preimport {
                self.host.preimport_open(name)
            } else {
                self.host.transfer_open(name)
            }
        };
        if !is_open(&mv.src) || dst.is_some_and(|d| !is_open(&d.spec.name)) {
            return Some("closed");
        }
        if mv.kind.is_evacuation()
            && read_borrow(self.host.layout_dir(), &mv.src)
                .and_then(|info| info.phase)
                .as_deref()
                == Some("stopped")
        {
            return Some("stopped");
        }
        let Some(dst_snap) = dst else {
            return Some(if mv.kind == MoveKind::EvacuateIdle {
                "no_room"
            } else {
                "no_target"
            });
        };
        if mv.kind != MoveKind::Rebalance {
            return None;
        }
        let dst_reserved_by_self =
            usize::from(mv.dst.as_deref() == Some(dst_snap.spec.name.as_str()));
        if !should_rebalance_pair(src_snap, dst_snap, dst_reserved_by_self) {
            return Some("balanced");
        }
        if state
            .pair_block
            .get(&(mv.src.clone(), dst_snap.spec.name.clone()))
            .is_some_and(|&exp| exp > now)
        {
            return Some("pair_blocked");
        }
        None
    }

    fn apply_verdict(
        &self,
        key: &str,
        src: &str,
        dst: &str,
        sid: &str,
        credit: Option<PromptCredit>,
        verdict: &'static str,
    ) -> &'static str {
        let now = Instant::now();
        let mut state = self.state.lock().expect("mover mutex poisoned");
        if verdict == "mixed-build" {
            let expiry = now + Duration::from_secs_f64(self.tuning.mixed_build_pair_block_s);
            state
                .pair_block
                .entry((src.to_string(), dst.to_string()))
                .and_modify(|prev| {
                    if expiry > *prev {
                        *prev = expiry;
                    }
                })
                .or_insert(expiry);
            return verdict;
        }

        state.cooldown.retain(|_, &mut exp| exp > now);
        state.cooldown.insert(
            key.to_string(),
            now + Duration::from_secs_f64(self.tuning.move_cooldown_s),
        );

        if verdict == "pair" {
            state.pair_block.insert(
                (src.to_string(), dst.to_string()),
                now + Duration::from_secs_f64(self.tuning.move_cooldown_s),
            );
        }
        if verdict == "unmovable" {
            state.unmovable.retain(|_, &mut exp| exp > now);
            state.unmovable.insert(
                key.to_string(),
                now + Duration::from_secs_f64(self.tuning.unmovable_s),
            );
        }
        if verdict != "flip" {
            return verdict;
        }

        let busy = state.key_inflight.get(key).copied().unwrap_or(0) > 0;
        let touched = state.touched.contains(key);
        if busy || touched || !self.host.commit_flip(key, src, dst, sid, credit) {
            state.dropped += 1;
            return "drop";
        }
        state.moved += 1;
        "flip"
    }

    fn log_move(&self, log: MoveLog<'_>) {
        let size = self.host.session_size(log.key);
        let ms = (log.started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
        let key_prefix: String = log.key.chars().take(16).collect();
        let mut entry = json!({
            "ts": unix_now_s(),
            "event": "move",
            "key": key_prefix,
            "src": log.src,
            "dst": log.dst,
            "kind": log.kind.as_str(),
            "verdict": log.verdict,
            "outcome": log.outcome,
            "size": size,
            "size_estimated": false,
            "ms": ms,
        });
        if !log.message.is_empty() {
            entry["message"] = Value::String(log.message.to_string());
        }
        self.host.log_event(entry);
    }

    fn release_pending(&self, key: &str) {
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            state.pending.remove(key);
            state.pending_src.remove(key);
            state.touched.remove(key);
        }
        self.pending_done.notify_waiters();
    }

    /// The best destination not yet tried that may take a transfer right now.
    fn next_target(&self, src: &str, tried: &HashSet<String>) -> Option<BackendSpec> {
        let snapshots = self.host.backends();
        Self::ranked_targets(&snapshots, src, tried)
            .into_iter()
            .find(|b| self.host.transfer_open(&b.spec.name))
            .map(|b| b.spec.clone())
    }

    /// Give up a move whose slots are already held.
    fn drop_claimed(
        &self,
        mv: &QueuedMove,
        inflight_guard: ReservedInflightGuard,
        dst: &str,
        reason: &'static str,
        started: Instant,
    ) {
        self.state.lock().expect("mover mutex poisoned").dropped += 1;
        self.release_pending(&mv.key);
        drop(inflight_guard);
        self.log_move(MoveLog {
            key: &mv.key,
            src: &mv.src,
            dst: Some(dst),
            kind: mv.kind,
            verdict: "drop",
            outcome: reason,
            started,
            message: "",
        });
    }

    /// Process a single queued move if one is available. Returns `true` if a move was popped and handled.
    pub async fn process_next(&self) -> bool {
        let mv = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            state.queue.pop_front()
        };
        let Some(mv) = mv else {
            return false;
        };
        self.process_move(mv).await;
        true
    }

    async fn process_move(&self, mv: QueuedMove) {
        let started = Instant::now();
        let mut inflight_guard =
            ReservedInflightGuard::new(Arc::clone(&self.host), mv.src.clone(), mv.dst.clone());

        let snapshots = self.host.backends();
        let now = Instant::now();

        enum Claim {
            Ready(Box<(BackendSpec, BackendSpec)>),
            Parked,
            Dropped(Option<String>, &'static str),
        }

        let claim = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            if mv.kind == MoveKind::Rebalance {
                inflight_guard.retarget(None);
            }
            if mv.kind == MoveKind::Evacuate
                && state.key_inflight.get(&mv.key).copied().unwrap_or(0) > 0
                && self.enabled()
            {
                state.parked.insert(mv.key.clone(), mv.clone());
                Claim::Parked
            } else {
                if mv.kind == MoveKind::EvacuateIdle {
                    state.evac_started.entry(mv.src.clone()).or_insert(now);
                }
                if mv.kind == MoveKind::EvacuateIdle
                    && Self::evacuation_budget_remaining(
                        &state,
                        self.tuning.evac_budget_s,
                        &mv.src,
                        now,
                    ) <= 0.0
                {
                    state.dropped += 1;
                    Claim::Dropped(None, "evac_budget")
                } else {
                    let chosen_dst_snap: Option<&BackendMoverSnapshot> =
                        if mv.kind == MoveKind::Preimport {
                            mv.dst
                                .as_deref()
                                .and_then(|d| snapshots.iter().find(|b| b.spec.name == d))
                        } else if mv.kind == MoveKind::Rebalance {
                            snapshots
                                .iter()
                                .find(|b| b.spec.name == mv.src)
                                .and_then(|src_snap| {
                                    self.best_rebalance_target(
                                        &state,
                                        &snapshots,
                                        src_snap,
                                        mv.dst.as_deref(),
                                        now,
                                    )
                                })
                        } else {
                            Self::ranked_targets(&snapshots, &mv.src, &HashSet::new())
                                .into_iter()
                                .find(|b| self.host.transfer_open(&b.spec.name))
                        };

                    if let Some(reason) =
                        self.drop_reason(&state, &mv, chosen_dst_snap, &snapshots, now)
                    {
                        state.dropped += 1;
                        Claim::Dropped(
                            chosen_dst_snap.map(|b| b.spec.name.clone()),
                            reason,
                        )
                    } else {
                        let src_spec = snapshots
                            .iter()
                            .find(|b| b.spec.name == mv.src)
                            .expect("drop_reason checked src exists")
                            .spec
                            .clone();
                        let dst_spec = chosen_dst_snap
                            .expect("drop_reason checked dst exists")
                            .spec
                            .clone();
                        inflight_guard.retarget(Some(dst_spec.name.clone()));
                        state.touched.remove(&mv.key);
                        Claim::Ready(Box::new((src_spec, dst_spec)))
                    }
                }
            }
        };

        let (src_spec, mut dst_spec) = match claim {
            Claim::Parked => {
                // Keep src.inflight & pending reserved while parked!
                inflight_guard.keep_parked();
                return;
            }
            Claim::Dropped(dst_name, reason) => {
                self.release_pending(&mv.key);
                drop(inflight_guard);
                self.log_move(MoveLog {
                    key: &mv.key,
                    src: &mv.src,
                    dst: dst_name.as_deref(),
                    kind: mv.kind,
                    verdict: "drop",
                    outcome: reason,
                    started,
                    message: "",
                });
                return;
            }
            Claim::Ready(pair) => *pair,
        };

        let auth = self.host.auth_headers();
        let mut tried: HashSet<String> = HashSet::new();
        let (res, last_sid, last_credit) = loop {
            // Both slots are held here. A layout transition reserves a box and then reads its
            // slots, so one that began after this destination was chosen is visible now.
            let is_open = |name: &str| {
                if mv.kind == MoveKind::Preimport {
                    self.host.preimport_open(name)
                } else {
                    self.host.transfer_open(name)
                }
            };
            let src_open = is_open(&src_spec.name);
            if !src_open || !is_open(&dst_spec.name) {
                tried.insert(dst_spec.name.clone());
                let retarget = src_open && mv.kind.is_evacuation();
                let Some(next_dst) = retarget.then(|| self.next_target(&mv.src, &tried)).flatten() else {
                    self.drop_claimed(&mv, inflight_guard, &dst_spec.name, "closed", started);
                    return;
                };
                inflight_guard.retarget(Some(next_dst.name.clone()));
                dst_spec = next_dst;
                continue;
            }

            let mut timeout_s = self.tuning.move_fetch_s;
            if mv.kind == MoveKind::EvacuateIdle {
                let rem_budget = {
                    let state = self.state.lock().expect("mover mutex poisoned");
                    Self::evacuation_budget_remaining(
                        &state,
                        self.tuning.evac_budget_s,
                        &mv.src,
                        Instant::now(),
                    )
                };
                timeout_s = timeout_s.min(rem_budget);
                if timeout_s <= 0.0 {
                    self.drop_claimed(&mv, inflight_guard, &dst_spec.name, "evac_budget", started);
                    return;
                }
            }

            let sid = self
                .host
                .export_sid(&mv.key)
                .unwrap_or_else(|| mv.key.clone());
            let credit = self
                .host
                .snapshot_credit(&mv.key, &sid, &src_spec.name);
            let res = self
                .executor
                .execute_move(
                    &mv.key,
                    &sid,
                    &src_spec,
                    &dst_spec,
                    &auth,
                    crate::util::safe_duration_secs(
                        timeout_s,
                        0.001,
                        crate::util::MAX_SAFE_DURATION_SECS,
                    ),
                )
                .await;
            tried.insert(dst_spec.name.clone());

            let is_mem_refusal =
                res.memory_refused || import_memory_refusal(&res.outcome, &res.message);

            if !res.ok && mv.kind.is_evacuation() && is_mem_refusal {
                if let Some(next_dst) = self.next_target(&mv.src, &tried) {
                    {
                        let mut state = self.state.lock().expect("mover mutex poisoned");
                        *state.failed.entry(res.outcome.clone()).or_insert(0) += 1;
                    }
                    self.log_move(MoveLog {
                        key: &mv.key,
                        src: &mv.src,
                        dst: Some(&dst_spec.name),
                        kind: mv.kind,
                        verdict: "retry",
                        outcome: &res.outcome,
                        started,
                        message: &res.message,
                    });
                    inflight_guard.retarget(Some(next_dst.name.clone()));
                    dst_spec = next_dst;
                    continue;
                }
            }

            break (res, sid, credit);
        };
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            if state.move_durations.len() >= 32 {
                state.move_durations.pop_front();
            }
            state.move_durations.push_back(started.elapsed().as_secs_f64());
        }

        let verdict_kind = if res.ok || res.duplicate {
            "flip"
        } else {
            move_verdict(&res.outcome, &res.message)
        };
        let applied = self.apply_verdict(
            &mv.key,
            &src_spec.name,
            &dst_spec.name,
            &last_sid,
            last_credit,
            verdict_kind,
        );
        if applied != "flip" {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            *state.failed.entry(res.outcome.clone()).or_insert(0) += 1;
        }

        self.release_pending(&mv.key);
        drop(inflight_guard);

        let logged_outcome = if applied == "drop" {
            "touched"
        } else if res.ok {
            "imported"
        } else {
            &res.outcome
        };
        self.log_move(MoveLog {
            key: &mv.key,
            src: &src_spec.name,
            dst: Some(&dst_spec.name),
            kind: mv.kind,
            verdict: applied,
            outcome: logged_outcome,
            started,
            message: &res.message,
        });
    }

    /// Background `Mover` loop driven until `shutdown` signals `true`.
    pub async fn run(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let interval = crate::util::safe_duration_secs(
            self.config.interval_s,
            0.2,
            crate::util::MAX_SAFE_DURATION_SECS,
        );
        let mut scan_tick = tokio::time::interval(interval);
        scan_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let max_conc = self.config.max_concurrent.max(1);

        if max_conc == 1 {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if self.process_next().await {
                    continue;
                }
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = scan_tick.tick() => {
                        self.scan_drains();
                        self.scan_rebalance();
                    }
                    _ = self.wake.notified() => {}
                }
            }
        } else {
            let sem = Arc::new(tokio::sync::Semaphore::new(max_conc));
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let mv = {
                    let mut state = self.state.lock().expect("mover mutex poisoned");
                    state.queue.pop_front()
                };
                if let Some(mv) = mv {
                    let permit = tokio::select! {
                        p = Arc::clone(&sem).acquire_owned() => p.ok(),
                        _ = shutdown.changed() => None,
                    };
                    let Some(permit) = permit else {
                        // Release pending and inflight reservations held for this popped move on shutdown.
                        let _guard = ReservedInflightGuard::new(
                            Arc::clone(&self.host),
                            mv.src.clone(),
                            mv.dst.clone(),
                        );
                        self.release_pending(&mv.key);
                        break;
                    };
                    let me = Arc::clone(&self);
                    tokio::spawn(async move {
                        let _permit = permit;
                        me.process_move(mv).await;
                    });
                    continue;
                }
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = scan_tick.tick() => {
                        self.scan_drains();
                        self.scan_rebalance();
                    }
                    _ = self.wake.notified() => {}
                }
            }
        }
    }

    /// Snapshot for `/stats.json["cluster"]["mover"]` (and legacy `/stats.json["mover"]`).
    pub fn stats(&self) -> Value {
        let state = self.state.lock().expect("mover mutex poisoned");
        let mut failed_map = Map::new();
        for (k, v) in &state.failed {
            failed_map.insert(k.clone(), json!(*v));
        }
        json!({
            "enabled": self.enabled(),
            "queued": state.queue.len(),
            "parked": state.parked.len(),
            "moved": state.moved,
            "dropped": state.dropped,
            "failed": Value::Object(failed_map),
            "evacuations": state.evacuations,
        })
    }

    /// Current Unix timestamp helper (exposed for host implementations).
    pub fn wall_now_s() -> f64 {
        unix_now_s()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use tempfile::TempDir;

    struct MockHost {
        layout_dir: PathBuf,
        backends: Mutex<Vec<BackendMoverSnapshot>>,
        table: Mutex<HashMap<String, String>>,
        sids: Mutex<HashMap<String, String>>,
        key_meta: Mutex<HashMap<String, (f64, Option<u64>)>>,
        active_keys: Mutex<HashMap<String, (f64, String)>>,
        inflight: Mutex<HashMap<String, usize>>,
        logs: Mutex<Vec<Value>>,
        closed: Mutex<HashSet<String>>,
        closes_once_held: Mutex<HashSet<String>>,
    }

    impl MockHost {
        fn new(layout_dir: PathBuf, names: &[&str]) -> Self {
            let mut snaps = Vec::new();
            let mut inf = HashMap::new();
            for (i, &n) in names.iter().enumerate() {
                snaps.push(BackendMoverSnapshot {
                    spec: BackendSpec {
                        name: n.to_string(),
                        url: format!("http://127.0.0.1:{}", 11301 + i),
                        scheme: "http".to_string(),
                        host: "127.0.0.1".to_string(),
                        port: 11301 + i as u16,
                        box_name: format!("studio{}", i + 1),
                        mem_total_gb: None,
                        chip: None,
                        cpu_cores: None,
                        gpu_cores: None,
                    },
                    down: false,
                    drained: false,
                    admits: true,
                    tp_width: 1,
                    inflight: 0,
                    routed: 0,
                    active_sessions: 0,
                });
                inf.insert(n.to_string(), 0);
            }
            Self {
                layout_dir,
                backends: Mutex::new(snaps),
                table: Mutex::new(HashMap::new()),
                sids: Mutex::new(HashMap::new()),
                key_meta: Mutex::new(HashMap::new()),
                active_keys: Mutex::new(HashMap::new()),
                inflight: Mutex::new(inf),
                logs: Mutex::new(Vec::new()),
                closed: Mutex::new(HashSet::new()),
                closes_once_held: Mutex::new(HashSet::new()),
            }
        }

        fn inflight_of(&self, name: &str) -> usize {
            *self.inflight.lock().unwrap().get(name).unwrap_or(&0)
        }
    }

    impl MoverHost for MockHost {
        fn layout_dir(&self) -> &Path {
            &self.layout_dir
        }

        fn fetch_enabled(&self) -> bool {
            crate::cluster::layout::fetch_on(&self.layout_dir)
        }

        fn transfer_open(&self, backend_name: &str) -> bool {
            !self.closed.lock().unwrap().contains(backend_name)
        }

        fn backends(&self) -> Vec<BackendMoverSnapshot> {
            let snaps = self.backends.lock().unwrap().clone();
            let inf = self.inflight.lock().unwrap();
            snaps
                .into_iter()
                .map(|mut s| {
                    s.inflight = *inf.get(&s.spec.name).unwrap_or(&0);
                    s.drained = is_drained(&self.layout_dir, &s.spec.name);
                    s
                })
                .collect()
        }

        fn table_home(&self, key: &str) -> Option<String> {
            self.table.lock().unwrap().get(key).cloned()
        }

        fn export_sid(&self, key: &str) -> Option<String> {
            self.sids.lock().unwrap().get(key).cloned()
        }

        fn session_size(&self, key: &str) -> Option<u64> {
            self.key_meta.lock().unwrap().get(key).and_then(|m| m.1)
        }

        fn active_session_keys(&self, backend_name: &str, _max_age_s: f64) -> Vec<String> {
            let sids = self.sids.lock().unwrap();
            let act = self.active_keys.lock().unwrap();
            let mut items: Vec<(f64, String)> = act
                .iter()
                .filter(|(k, (_, home))| home == backend_name && sids.contains_key(*k))
                .map(|(k, (ts, _))| (*ts, k.clone()))
                .collect();
            items.sort_by(|a, b| b.0.total_cmp(&a.0));
            items.into_iter().map(|(_, k)| k).collect()
        }

        fn idle_candidates(
            &self,
            backend_name: &str,
            max_age_s: f64,
            exclude: &HashSet<String>,
        ) -> Vec<IdleCandidate> {
            let now = unix_now_s();
            let table = self.table.lock().unwrap();
            let sids = self.sids.lock().unwrap();
            let meta = self.key_meta.lock().unwrap();
            meta.iter()
                .filter(|(k, (last, _))| {
                    table.get(*k).map(String::as_str) == Some(backend_name)
                        && !exclude.contains(*k)
                        && now - *last <= max_age_s
                        && sids.contains_key(*k)
                })
                .map(|(k, (last, tokens))| IdleCandidate {
                    key: k.clone(),
                    tokens: *tokens,
                    last: *last,
                })
                .collect()
        }

        fn preimport_candidates(
            &self,
            leader_name: &str,
            _max_age_s: f64,
        ) -> (Vec<(String, IdleCandidate)>, usize) {
            let act = self.active_keys.lock().unwrap();
            let sids = self.sids.lock().unwrap();
            let meta = self.key_meta.lock().unwrap();
            let mut tagged = Vec::new();
            let mut untagged = 0usize;
            for (k, (_, home)) in act.iter() {
                if home == leader_name {
                    continue;
                }
                if !sids.contains_key(k) {
                    untagged += 1;
                    continue;
                }
                let (last, tokens) = meta.get(k).copied().unwrap_or((0.0, None));
                tagged.push((
                    home.clone(),
                    IdleCandidate {
                        key: k.clone(),
                        tokens,
                        last,
                    },
                ));
            }
            (tagged, untagged)
        }

        fn acquire_inflight(&self, backend_name: &str) {
            if self.closes_once_held.lock().unwrap().contains(backend_name) {
                self.closed.lock().unwrap().insert(backend_name.to_string());
            }
            *self
                .inflight
                .lock()
                .unwrap()
                .entry(backend_name.to_string())
                .or_insert(0) += 1;
        }

        fn release_inflight(&self, backend_name: &str) {
            let mut inf = self.inflight.lock().unwrap();
            if let Some(v) = inf.get_mut(backend_name) {
                *v = v.saturating_sub(1);
            }
        }

        fn snapshot_credit(&self, _key: &str, _sid: &str, _src: &str) -> Option<PromptCredit> {
            None
        }

        fn commit_flip(
            &self,
            key: &str,
            src: &str,
            dst: &str,
            _sid: &str,
            _credit: Option<PromptCredit>,
        ) -> bool {
            let mut table = self.table.lock().unwrap();
            if table.get(key).map(String::as_str) != Some(src) {
                return false;
            }
            table.insert(key.to_string(), dst.to_string());
            if let Some((_, home)) = self.active_keys.lock().unwrap().get_mut(key) {
                *home = dst.to_string();
            }
            let mut snaps = self.backends.lock().unwrap();
            for s in snaps.iter_mut() {
                if s.spec.name == src {
                    s.active_sessions = s.active_sessions.saturating_sub(1);
                } else if s.spec.name == dst {
                    s.active_sessions += 1;
                }
            }
            true
        }

        fn auth_headers(&self) -> HeaderMap {
            HeaderMap::new()
        }

        fn log_event(&self, entry: Value) {
            self.logs.lock().unwrap().push(entry);
        }
    }

    type ExecFn = Box<dyn Fn(&str, &str, &str) -> PeerFetchResult + Send + Sync>;

    struct ScriptedExecutor {
        f: ExecFn,
        attempts: Mutex<Vec<String>>,
    }

    impl ScriptedExecutor {
        fn new(f: impl Fn(&str, &str, &str) -> PeerFetchResult + Send + Sync + 'static) -> Self {
            Self {
                f: Box::new(f),
                attempts: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl MoveTransferExecutor for ScriptedExecutor {
        async fn execute_move(
            &self,
            key: &str,
            _sid: &str,
            src: &BackendSpec,
            dst: &BackendSpec,
            _auth_headers: &HeaderMap,
            _timeout: Duration,
        ) -> PeerFetchResult {
            self.attempts.lock().unwrap().push(dst.name.clone());
            (self.f)(key, &src.name, &dst.name)
        }
    }

    fn ok_res() -> PeerFetchResult {
        PeerFetchResult {
            ok: true,
            transport: "rdma".to_string(),
            stage: None,
            outcome: "imported".to_string(),
            message: String::new(),
            bytes: 1024,
            offer_ms: Some(1.0),
            transfer_ms: Some(1.0),
            attach_ms: Some(0.5),
            total_ms: 2.5,
            terminal: false,
            memory_refused: false,
            duplicate: false,
        }
    }

    fn mem_refusal_res() -> PeerFetchResult {
        PeerFetchResult {
            ok: false,
            transport: "rdma".to_string(),
            stage: Some("pull".to_string()),
            outcome: "import_no_room".to_string(),
            message: "import_no_room".to_string(),
            bytes: 0,
            offer_ms: Some(1.0),
            transfer_ms: None,
            attach_ms: None,
            total_ms: 1.5,
            terminal: true,
            memory_refused: true,
            duplicate: false,
        }
    }

    #[test]
    fn verdict_and_idle_ordering_helpers() {
        assert_eq!(move_verdict("imported", ""), "flip");
        assert_eq!(
            move_verdict("import_409", "cache import refused: stale or duplicate entry"),
            "flip"
        );
        assert_eq!(move_verdict("pull_409", "duplicate"), "flip");
        assert_eq!(move_verdict("import_422", "bad"), "pair");
        assert_eq!(move_verdict("export_422", "media"), "unmovable");
        assert_eq!(move_verdict("mixed_build", ""), "mixed-build");
        assert_eq!(move_verdict("import_503", ""), "key");

        assert!(import_memory_refusal("import_507", ""));
        assert!(import_memory_refusal("import_400", "import_no_room"));
        assert!(import_memory_refusal("import_409", "memory_refused: x"));

        let items = vec![
            IdleCandidate { key: "small".into(), tokens: Some(10), last: 2.0 },
            IdleCandidate { key: "large".into(), tokens: Some(20), last: 1.0 },
            IdleCandidate { key: "tie-old".into(), tokens: Some(20), last: 0.0 },
            IdleCandidate { key: "tie-new".into(), tokens: Some(20), last: 3.0 },
            IdleCandidate { key: "unk-old".into(), tokens: None, last: 4.0 },
            IdleCandidate { key: "unk-new".into(), tokens: None, last: 5.0 },
        ];
        assert_eq!(
            order_idle_candidates(&items),
            vec!["tie-new", "large", "tie-old", "small", "unk-new", "unk-old"]
        );
        assert_eq!(
            idle_candidates_within_budget(&items, 2.0, 4.0),
            vec!["tie-new", "large"]
        );
    }

    #[tokio::test]
    async fn mover_evacuation_retries_memory_refusal_and_releases_inflight() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();

        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["A", "B", "C", "D"]));
        host.table.lock().unwrap().insert("k1".into(), "A".into());
        host.sids.lock().unwrap().insert("k1".into(), "k1".into());

        let host_c = Arc::clone(&host);
        let exec = Arc::new(ScriptedExecutor::new(move |_k, src, dst| {
            assert_eq!(host_c.inflight_of(src), 1);
            assert_eq!(host_c.inflight_of(dst), 1);
            if dst == "B" || dst == "C" {
                mem_refusal_res()
            } else {
                ok_res()
            }
        }));

        let mover = Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.5,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        );

        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);

        assert_eq!(*exec.attempts.lock().unwrap(), vec!["B", "C", "D"]);
        assert_eq!(host.table_home("k1").as_deref(), Some("D"));
        for n in ["A", "B", "C", "D"] {
            assert_eq!(host.inflight_of(n), 0);
        }
        let st = mover.stats();
        assert_eq!(st["moved"], 1);
        assert_eq!(st["evacuations"], 1);
        assert_eq!(st["failed"]["import_no_room"], 2);
    }

    fn evacuation_rig(names: &[&str]) -> (TempDir, Arc<MockHost>, Arc<ScriptedExecutor>, Mover) {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), names));
        host.table.lock().unwrap().insert("k1".into(), "A".into());
        host.sids.lock().unwrap().insert("k1".into(), "k1".into());
        let slots = Arc::clone(&host);
        let exec = Arc::new(ScriptedExecutor::new(move |_k, src, dst| {
            assert_eq!((slots.inflight_of(src), slots.inflight_of(dst)), (1, 1));
            if dst == "B" {
                mem_refusal_res()
            } else {
                ok_res()
            }
        }));
        let mover = Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.5,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        );
        (dir, host, exec, mover)
    }

    #[tokio::test]
    async fn an_evacuation_retry_skips_a_box_that_takes_no_transfer() {
        let (_dir, host, exec, mover) = evacuation_rig(&["A", "B", "C", "D"]);
        host.closed.lock().unwrap().insert("C".to_string());

        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);

        assert_eq!(*exec.attempts.lock().unwrap(), vec!["B", "D"]);
        assert_eq!(host.table_home("k1").as_deref(), Some("D"));
        for n in ["A", "B", "C", "D"] {
            assert_eq!(host.inflight_of(n), 0, "{n}");
        }
        let st = mover.stats();
        assert_eq!(st["moved"], 1);
        assert_eq!(st["failed"]["import_no_room"], 1);
    }

    #[tokio::test]
    async fn a_destination_reserved_after_its_slot_is_taken_gets_no_transfer() {
        // C looks open when it is chosen and is reserved by the time its slot is held.
        let (_dir, host, exec, mover) = evacuation_rig(&["A", "C", "D"]);
        host.closes_once_held.lock().unwrap().insert("C".to_string());
        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);
        assert_eq!(*exec.attempts.lock().unwrap(), vec!["D"], "C was rechecked under its slot");
        assert_eq!(host.table_home("k1").as_deref(), Some("D"));
        for n in ["A", "C", "D"] {
            assert_eq!(host.inflight_of(n), 0, "{n}");
        }

        // The same on a retry: B refuses for memory, C is reserved as its slot is taken.
        let (_dir, host, exec, mover) = evacuation_rig(&["A", "B", "C", "D"]);
        host.closes_once_held.lock().unwrap().insert("C".to_string());
        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);
        assert_eq!(*exec.attempts.lock().unwrap(), vec!["B", "D"]);
        assert_eq!(host.table_home("k1").as_deref(), Some("D"));

        // With nowhere else to go the move is dropped and every slot is given back.
        let (_dir, host, exec, mover) = evacuation_rig(&["A", "C"]);
        host.closes_once_held.lock().unwrap().insert("C".to_string());
        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);
        assert!(exec.attempts.lock().unwrap().is_empty());
        assert_eq!(host.table_home("k1").as_deref(), Some("A"));
        assert_eq!((host.inflight_of("A"), host.inflight_of("C")), (0, 0));
        assert_eq!(mover.stats()["dropped"], 1);
    }

    #[tokio::test]
    async fn mover_flips_on_409_duplicate_and_parks_active_request() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();

        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["A", "B"]));
        host.table.lock().unwrap().insert("k-dup".into(), "A".into());
        host.sids.lock().unwrap().insert("k-dup".into(), "k-dup".into());
        host.table.lock().unwrap().insert("k-park".into(), "A".into());
        host.sids.lock().unwrap().insert("k-park".into(), "k-park".into());

        let exec = Arc::new(ScriptedExecutor::new(|k, _src, _dst| {
            if k == "k-dup" {
                PeerFetchResult {
                    ok: false,
                    transport: "rdma".to_string(),
                    stage: Some("pull".to_string()),
                    outcome: "pull_409".to_string(),
                    message: "stale or duplicate".to_string(),
                    bytes: 0,
                    offer_ms: None,
                    transfer_ms: None,
                    attach_ms: None,
                    total_ms: 1.0,
                    terminal: true,
                    memory_refused: false,
                    duplicate: true,
                }
            } else {
                ok_res()
            }
        }));

        let mover = Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.5,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        );

        // 409 duplicate flips the mapping without failing!
        assert!(mover.enqueue("k-dup", "A", Some("B"), MoveKind::Preimport, false));
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k-dup").as_deref(), Some("B"));
        assert_eq!(mover.stats()["moved"], 1);

        // Active request parks evacuation and wakes on finish_key_request.
        mover.begin_key_request("k-park", true);
        assert!(mover.enqueue("k-park", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);
        assert_eq!(mover.stats()["parked"], 1);
        assert_eq!(host.inflight_of("A"), 1);

        mover.finish_key_request("k-park");
        assert_eq!(mover.stats()["parked"], 0);
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k-park").as_deref(), Some("B"));
        assert_eq!(host.inflight_of("A"), 0);
    }

    #[tokio::test]
    async fn mover_scan_drains_stopped_source_and_preimport_budget() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();

        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["A", "B"]));
        host.table.lock().unwrap().insert("k1".into(), "A".into());
        host.sids.lock().unwrap().insert("k1".into(), "k1".into());
        host.active_keys
            .lock()
            .unwrap()
            .insert("k1".into(), (100.0, "A".into()));
        host.active_keys
            .lock()
            .unwrap()
            .insert("untagged".into(), (100.0, "A".into()));

        let exec = Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res()));
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        ));

        // Stopped source does not enqueue doomed exports.
        fs::write(dir.path().join("borrow.A"), "phase=stopped\n").unwrap();
        mover.scan_drains();
        assert_eq!(mover.stats()["queued"], 0);

        // Remove stopped borrow -> preimport moves active tagged session to B within budget!
        fs::remove_file(dir.path().join("borrow.A")).unwrap();
        let (tx_stop, rx_stop) = watch::channel(false);
        let loop_task = tokio::spawn(Arc::clone(&mover).run(rx_stop));

        let rep = mover.preimport("B", Duration::from_secs(2)).await;
        assert!(rep.enabled);
        assert_eq!(rep.candidates, 2);
        assert_eq!(rep.untagged, 1);
        assert_eq!(rep.moved, 1);
        assert_eq!(rep.cold, 1);
        assert_eq!(host.table_home("k1").as_deref(), Some("B"));

        let _ = tx_stop.send(true);
        let _ = loop_task.await;
    }

    #[tokio::test]
    async fn preimport_from_moves_only_sessions_homed_on_the_named_sources() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["A", "B", "C"]));
        for (key, home) in [("pair", "A"), ("other", "C")] {
            host.table.lock().unwrap().insert(key.into(), home.into());
            host.sids.lock().unwrap().insert(key.into(), key.into());
            host.active_keys.lock().unwrap().insert(key.into(), (100.0, home.into()));
        }
        let exec = Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res()));
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        ));
        let (tx_stop, rx_stop) = watch::channel(false);
        let loop_task = tokio::spawn(Arc::clone(&mover).run(rx_stop));

        let sources = ["A".to_string()];
        let rep = mover.preimport_from("B", Some(&sources), Duration::from_secs(2)).await;
        assert_eq!((rep.candidates, rep.moved), (1, 1));
        assert_eq!(host.table_home("pair").as_deref(), Some("B"));
        assert_eq!(host.table_home("other").as_deref(), Some("C"), "a box outside the group keeps its session");

        // A box held for a transition, or serving in a formed group, gives up no cache.
        host.closed.lock().unwrap().insert("C".to_string());
        let held = ["C".to_string()];
        let rep = mover.preimport_from("B", Some(&held), Duration::from_millis(300)).await;
        assert_eq!((rep.candidates, rep.moved), (1, 0));
        assert_eq!(host.table_home("other").as_deref(), Some("C"));

        let _ = tx_stop.send(true);
        let _ = loop_task.await;
    }

    #[tokio::test]
    async fn scan_rebalance_proactively_moves_idle_sessions_off_overloaded_leader() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S1", "S2", "S3", "S4"]));
        for i in 1..=8 {
            let key = format!("k{i}");
            host.table.lock().unwrap().insert(key.clone(), "S1".into());
            host.sids.lock().unwrap().insert(key.clone(), key.clone());
            host.active_keys.lock().unwrap().insert(key, (100.0, "S1".into()));
        }
        host.backends.lock().unwrap()[0].active_sessions = 8;
        let exec = Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res()));
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        ));

        // Repeated scan_rebalance + drain cycles spread 8 idle sessions across S1..S4 (2 each).
        for _ in 0..4 {
            mover.scan_rebalance();
            while mover.process_next().await {}
        }
        let mut counts: HashMap<String, usize> = HashMap::new();
        for i in 1..=8 {
            let h = host.table_home(&format!("k{i}")).unwrap();
            *counts.entry(h).or_insert(0) += 1;
        }
        for n in ["S1", "S2", "S3", "S4"] {
            assert_eq!(counts.get(n).copied().unwrap_or(0), 2, "expected 2 sessions on {n}, got {counts:?}");
        }
    }

    #[tokio::test]
    async fn rebalance_skips_pair_blocked_lightest_target_and_moves_to_next_peer() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S1", "S2", "S3"]));
        for i in 1..=4 {
            let key = format!("k{i}");
            host.table.lock().unwrap().insert(key.clone(), "S1".into());
            host.sids.lock().unwrap().insert(key.clone(), key.clone());
            host.active_keys.lock().unwrap().insert(key, (100.0, "S1".into()));
        }
        host.backends.lock().unwrap()[0].active_sessions = 4;
        host.backends.lock().unwrap()[2].active_sessions = 1; // S2 (0) is strictly lighter than S3 (1)
        let exec = Arc::new(ScriptedExecutor::new(|_k, _src, dst| {
            if dst == "S2" {
                PeerFetchResult {
                    ok: false,
                    transport: "rdma".to_string(),
                    stage: Some("export".to_string()),
                    outcome: "mixed_build".to_string(),
                    message: "mismatched S2".to_string(),
                    bytes: 0,
                    offer_ms: None,
                    transfer_ms: None,
                    attach_ms: None,
                    total_ms: 1.0,
                    terminal: true,
                    memory_refused: false,
                    duplicate: false,
                }
            } else {
                ok_res()
            }
        }));
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        ));

        // First move hits S2 -> pair-blocks (S1, S2). Next rebalance must pick S3 and succeed!
        assert!(mover.consider_key("k1"));
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k1").as_deref(), Some("S1"));

        assert!(mover.consider_key("k2"));
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k2").as_deref(), Some("S3"), "rebalance must skip pair-blocked S2 and transfer to S3");
    }

    #[tokio::test]
    async fn scan_rebalance_promotes_tp1_session_to_idle_tp2_leader_without_oscillating() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S2", "S3"]));
        {
            let mut snaps = host.backends.lock().unwrap();
            snaps[0].tp_width = 1; // S2 (TP1)
            snaps[0].active_sessions = 1;
            snaps[1].tp_width = 2; // S3 (TP2 leader)
            snaps[1].active_sessions = 0;
        }
        host.table.lock().unwrap().insert("k1".into(), "S2".into());
        host.sids.lock().unwrap().insert("k1".into(), "sid-1".into());
        host.active_keys
            .lock()
            .unwrap()
            .insert("k1".into(), (100.0, "S2".into()));

        let exec = Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res()));
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::clone(&exec) as Arc<dyn MoveTransferExecutor>,
        ));

        mover.scan_rebalance();
        assert!(mover.process_next().await);
        assert_eq!(
            host.table_home("k1").as_deref(),
            Some("S3"),
            "idle TP1 session must promote onto idle TP2 leader S3"
        );

        // Now S3 holds the lone session and S2 is idle -> must never demote back to S2.
        mover.scan_rebalance();
        assert!(
            !mover.process_next().await,
            "TP2 session must not oscillate back to idle TP1 backend"
        );
        assert_eq!(host.table_home("k1").as_deref(), Some("S3"));
    }
}
