//! Background Mover for idle evacuation, rebalancing, and preimport (owned by V2-U6).

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{watch, Notify};

use crate::cluster::layout::{is_drained, read_borrow};
use crate::cluster::peer_fetch::{fetch_wait_cap, FetchOutcome, PeerFetchCoordinator};
use crate::types::{unix_now_s, BackendSpec, MoverConfig, PeerFetchResult, PromptCredit};
use crate::util::{text_is_memory_refusal, MEMORY_REFUSAL_REASONS};

/// Default tuning constants matching `ds41-router.py:72-80`.
pub const DEFAULT_ACTIVE_S: f64 = 120.0;
pub const DEFAULT_MOVE_COOLDOWN_S: f64 = 600.0;
pub const DEFAULT_MIXED_BUILD_PAIR_BLOCK_S: f64 = 10.0;
pub const DEFAULT_UNMOVABLE_S: f64 = 3600.0;
pub const DEFAULT_MOVE_FETCH_S: f64 = 60.0;
pub const DEFAULT_EVAC_ACTIVE_S: f64 = 600.0;
pub const DEFAULT_EVAC_IDLE_MAX_S: f64 = 6.0 * 3600.0;
pub const DEFAULT_EVAC_BUDGET_S: f64 = 60.0;

/// Consecutive transient failures of one key before it gets the full cooldown.
const TRANSIENT_STRIKE_CAP: u32 = 3;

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

/// What a finished peer fetch means for the key, the pair, and the sticky table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveVerdict {
    Flip,
    MixedBuild,
    Pair,
    Unmovable,
    Transient,
    Key,
}

impl MoveVerdict {
    /// What `res` means for its key. Only `res.duplicate` marks an entry `dst` already holds;
    /// a refusal whose text mentions "duplicate" moved nothing.
    pub fn of(res: &PeerFetchResult) -> Self {
        if res.ok {
            MoveVerdict::Flip
        } else if refused_for_memory(res) {
            MoveVerdict::Key
        } else if res.duplicate {
            MoveVerdict::Flip
        } else {
            refusal_verdict(&res.outcome)
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            MoveVerdict::Flip => "flip",
            MoveVerdict::MixedBuild => "mixed-build",
            MoveVerdict::Pair => "pair",
            MoveVerdict::Unmovable => "unmovable",
            MoveVerdict::Transient => "transient",
            MoveVerdict::Key => "key",
        }
    }
}

fn is_props_5xx(outcome: &str) -> bool {
    outcome
        .strip_prefix("props_http_")
        .and_then(|status| status.parse::<u16>().ok())
        .is_some_and(|status| (500..=599).contains(&status))
}

/// Classify the outcome of a transfer that moved nothing.
fn refusal_verdict(outcome: &str) -> MoveVerdict {
    match outcome {
        "mixed_build" => MoveVerdict::MixedBuild,
        "import_422" | "pull_422" => MoveVerdict::Pair,
        "export_422" | "offer_422" => MoveVerdict::Unmovable,
        "accept_503" | "offer_503" | "pull_503" | "export_503" | "import_503" => {
            MoveVerdict::Transient
        }
        "accept_identity_pending"
        | "offer_identity_pending"
        | "pull_identity_pending"
        | "export_identity_pending"
        | "import_identity_pending" => MoveVerdict::Transient,
        "props_timeout" | "props_io_error" => MoveVerdict::Transient,
        _ if is_props_5xx(outcome) => MoveVerdict::Transient,
        _ => MoveVerdict::Key,
    }
}

/// A verdict after the flip itself was attempted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppliedVerdict {
    Flipped,
    /// The import landed, but a request touched the key or the table moved under it.
    Touched,
    Refused(MoveVerdict),
}

impl AppliedVerdict {
    fn as_str(self) -> &'static str {
        match self {
            AppliedVerdict::Flipped => "flip",
            AppliedVerdict::Touched => "drop",
            AppliedVerdict::Refused(verdict) => verdict.as_str(),
        }
    }
}

/// Why a popped move was given up without a transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropReason {
    Disabled,
    Busy,
    Moved,
    Closed,
    Stopped,
    NoRoom,
    NoTarget,
    Balanced,
    PairBlocked,
    EvacBudget,
    Budget,
    Undrained,
}

impl DropReason {
    fn as_str(self) -> &'static str {
        match self {
            DropReason::Disabled => "disabled",
            DropReason::Busy => "busy",
            DropReason::Moved => "moved",
            DropReason::Closed => "closed",
            DropReason::Stopped => "stopped",
            DropReason::NoRoom => "no_room",
            DropReason::NoTarget => "no_target",
            DropReason::Balanced => "balanced",
            DropReason::PairBlocked => "pair_blocked",
            DropReason::EvacBudget => "evac_budget",
            DropReason::Budget => "budget",
            DropReason::Undrained => "undrained",
        }
    }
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

fn refused_for_memory(res: &PeerFetchResult) -> bool {
    res.memory_refused || import_memory_refusal(&res.outcome, &res.message)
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

/// True while `group`'s borrow is in the `stopped` phase, so it cannot export.
fn is_stopped(layout_dir: &Path, group: &str) -> bool {
    read_borrow(layout_dir, group).is_some_and(|info| info.is_stopped())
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
    src_holds: usize,
    dst_holds: usize,
) -> bool {
    if is_width_promotion(src, dst, dst_holds) {
        return true;
    }
    let src_inf = src.inflight.saturating_sub(src_holds);
    let dst_inf = dst.inflight.saturating_sub(dst_holds);
    // Never rebalance onto a backend carrying more real active requests than src.
    if dst_inf > src_inf {
        return false;
    }
    // Shed active load when src leads dst by at least 2 real inflight requests.
    if src_inf >= dst_inf + 2 {
        return true;
    }
    // Never yank work off a 1r node onto another active (>= 1r) node or flip 2r/1r -> 1r/2r.
    // Only balance session counts when dst is idle (0r) and src holds at most 1r.
    src_inf <= 1 && dst_inf == 0 && src.active_sessions >= dst.active_sessions + 2
}

/// Result returned by `Mover::preimport`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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

/// Transfer executor abstraction used by `Mover` (production: `CoordinatorMoveExecutor`).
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

/// What a move is for, with the destination it holds a slot on while it waits.
#[derive(Debug, Clone)]
enum MoveSpec {
    Rebalance { hint: Option<String> },
    Evacuate,
    EvacuateIdle,
    Preimport { leader: String },
}

impl MoveSpec {
    /// `None` for a preimport without a leader. Evacuations pick their destination when they run.
    fn new(kind: MoveKind, dst: Option<&str>) -> Option<Self> {
        let dst = dst.map(ToString::to_string);
        match kind {
            MoveKind::Rebalance => Some(MoveSpec::Rebalance { hint: dst }),
            MoveKind::Evacuate => Some(MoveSpec::Evacuate),
            MoveKind::EvacuateIdle => Some(MoveSpec::EvacuateIdle),
            MoveKind::Preimport => dst.map(|leader| MoveSpec::Preimport { leader }),
        }
    }

    fn kind(&self) -> MoveKind {
        match self {
            MoveSpec::Rebalance { .. } => MoveKind::Rebalance,
            MoveSpec::Evacuate => MoveKind::Evacuate,
            MoveSpec::EvacuateIdle => MoveKind::EvacuateIdle,
            MoveSpec::Preimport { .. } => MoveKind::Preimport,
        }
    }

    fn reserved_dst(&self) -> Option<&str> {
        match self {
            MoveSpec::Rebalance { hint } => hint.as_deref(),
            MoveSpec::Preimport { leader } => Some(leader),
            MoveSpec::Evacuate | MoveSpec::EvacuateIdle => None,
        }
    }
}

/// Shared cancellation + deadline signal for bounded preimport legs.
struct MoveCancel {
    flag: std::sync::atomic::AtomicBool,
    notify: Notify,
    deadline: Instant,
}

impl MoveCancel {
    fn new(deadline: Instant) -> Self {
        Self {
            flag: std::sync::atomic::AtomicBool::new(false),
            notify: Notify::new(),
            deadline,
        }
    }

    fn cancel(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(std::sync::atomic::Ordering::Acquire) || Instant::now() >= self.deadline
    }

    fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

/// Cancels queued and running preimport moves if the caller returns or is timed out externally.
struct PreimportCancelGuard<'a> {
    mover: &'a Mover,
    keys: &'a [String],
    cancel: Arc<MoveCancel>,
    done: bool,
}

impl PreimportCancelGuard<'_> {
    fn cancel_now(&mut self) {
        if self.done {
            return;
        }
        self.done = true;
        self.cancel.cancel();
        let mut guards = Vec::new();
        {
            let key_set: HashSet<&str> = self.keys.iter().map(String::as_str).collect();
            let mut state = self.mover.state.lock().expect("mover mutex poisoned");
            let drop_queued: HashSet<String> = self
                .keys
                .iter()
                .filter(|k| {
                    key_set.contains(k.as_str())
                        && state.active.get(*k).is_some_and(|mv| {
                            mv.phase == KeyMovePhase::Queued
                                && mv
                                    .cancel
                                    .as_ref()
                                    .is_some_and(|c| Arc::ptr_eq(c, &self.cancel))
                        })
                })
                .cloned()
                .collect();
            if !drop_queued.is_empty() {
                state.queue.retain(|k| !drop_queued.contains(k));
                for k in &drop_queued {
                    if let Some(mv) = state.active.remove(k) {
                        state.dropped += 1;
                        guards.push(ReservedInflightGuard::new(
                            Arc::clone(&self.mover.host),
                            mv.src,
                            mv.held_dst,
                        ));
                    }
                }
            }
        }
        drop(guards);
        self.mover.pending_done.notify_waiters();
    }
}

impl Drop for PreimportCancelGuard<'_> {
    fn drop(&mut self) {
        self.cancel_now();
    }
}

/// A move taken off the queue.
struct QueuedMove {
    key: String,
    src: String,
    spec: MoveSpec,
    cancel: Option<Arc<MoveCancel>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyMovePhase {
    Queued,
    Running,
    /// Evacuation waiting for the key's requests to finish; keeps its slots.
    Parked,
}

struct ActiveMove {
    src: String,
    spec: MoveSpec,
    /// Destination slot currently held by `ReservedInflightGuard` (follows retargets).
    held_dst: Option<String>,
    phase: KeyMovePhase,
    /// A request arrived since the transfer was claimed, so its copy may be stale.
    touched: bool,
    cancel: Option<Arc<MoveCancel>>,
}

struct ActiveKeyReq {
    count: NonZeroUsize,
    /// Any of the key's live requests can be exported, so the key is worth rebalancing.
    exportable: bool,
}

#[derive(Default)]
struct MoverState {
    /// Keys of `active` in `Queued` phase, in service order.
    queue: VecDeque<String>,
    active: HashMap<String, ActiveMove>,
    key_reqs: HashMap<String, ActiveKeyReq>,
    cooldown: HashMap<String, Instant>,
    pair_block: HashMap<(String, String), Instant>,
    unmovable: HashMap<String, Instant>,
    /// Consecutive transient failures per key, and when they are forgotten.
    transient_strikes: HashMap<String, (u32, Instant)>,
    moved: u64,
    dropped: u64,
    failed: HashMap<String, u64>,
    evacuations: u64,
    /// Backends drained at the last scan, with when their idle evacuation began.
    drained: HashMap<String, Option<Instant>>,
    move_durations: VecDeque<f64>,
}

impl MoverState {
    /// Block `src -> dst` until `until`, never shortening a block already in place.
    fn block_pair(&mut self, src: &str, dst: &str, until: Instant) {
        let pair = (src.to_string(), dst.to_string());
        let current = self.pair_block.entry(pair).or_insert(until);
        *current = until.max(*current);
    }

    /// Count a transient verdict against `key`, turning the last allowed one into `Key`.
    /// Any other verdict ends the streak.
    fn escalate_transient(
        &mut self,
        key: &str,
        verdict: MoveVerdict,
        forget_at: Instant,
    ) -> MoveVerdict {
        let strikes = self.transient_strikes.remove(key).map_or(0, |(n, _)| n) + 1;
        if verdict != MoveVerdict::Transient {
            return verdict;
        }
        if strikes >= TRANSIENT_STRIKE_CAP {
            return MoveVerdict::Key;
        }
        self.transient_strikes
            .insert(key.to_string(), (strikes, forget_at));
        verdict
    }
}

fn mover_holds_on(state: &MoverState, name: &str) -> usize {
    state
        .active
        .values()
        .filter(|mv| mv.src == name || mv.held_dst.as_deref() == Some(name))
        .count()
}

fn set_held_dst(state: &mut MoverState, key: &str, dst: Option<&str>) {
    if let Some(mv) = state.active.get_mut(key) {
        mv.held_dst = dst.map(ToString::to_string);
    }
}

fn best_rebalance_target_check(
    src: &BackendMoverSnapshot,
    dst: &BackendMoverSnapshot,
    state: &MoverState,
) -> bool {
    let src_holds = mover_holds_on(state, &src.spec.name);
    let dst_holds = mover_holds_on(state, &dst.spec.name);
    should_rebalance_pair(src, dst, src_holds, dst_holds)
}

impl MoverState {
    fn busy(&self, key: &str) -> bool {
        self.key_reqs.contains_key(key)
    }

    /// Put `key` back at the head of the queue if its move is in phase `from`.
    fn requeue(&mut self, key: &str, from: KeyMovePhase) -> bool {
        let Some(mv) = self.active.get_mut(key).filter(|mv| mv.phase == from) else {
            return false;
        };
        mv.phase = KeyMovePhase::Queued;
        self.queue.push_front(key.to_string());
        true
    }

    fn pop_queued(&mut self) -> Option<QueuedMove> {
        let key = self.queue.pop_front()?;
        let mv = self.active.get_mut(&key)?;
        mv.phase = KeyMovePhase::Running;
        Some(QueuedMove {
            src: mv.src.clone(),
            spec: mv.spec.clone(),
            cancel: mv.cancel.clone(),
            key,
        })
    }
}

struct ReservedInflightGuard {
    host: Arc<dyn MoverHost>,
    /// Held `(src, dst)` slots; `None` once a parked move has taken them over.
    slots: Option<(String, Option<String>)>,
}

impl ReservedInflightGuard {
    fn new(host: Arc<dyn MoverHost>, src: String, dst: Option<String>) -> Self {
        Self {
            host,
            slots: Some((src, dst)),
        }
    }

    fn retarget(&mut self, next_dst: Option<String>) {
        let Some((_, dst)) = self.slots.as_mut() else {
            return;
        };
        if *dst == next_dst {
            return;
        }
        if let Some(ref prev) = dst {
            self.host.release_inflight(prev);
        }
        if let Some(ref next) = next_dst {
            self.host.acquire_inflight(next);
        }
        *dst = next_dst;
    }

    /// Keep inflight reservations intact (used when parking an active-request evacuation).
    fn keep_parked(mut self) {
        self.slots = None;
    }
}

impl Drop for ReservedInflightGuard {
    fn drop(&mut self) {
        let Some((src, dst)) = self.slots.take() else {
            return;
        };
        self.host.release_inflight(&src);
        if let Some(d) = dst {
            self.host.release_inflight(&d);
        }
    }
}

enum Claim {
    Ready(Box<(BackendSpec, BackendSpec)>),
    Parked,
    Dropped(Option<String>, DropReason),
}

struct MoveLog<'a> {
    key: &'a str,
    src: &'a str,
    dst: Option<&'a str>,
    kind: MoveKind,
    verdict: &'static str,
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
        Self {
            config,
            tuning,
            host,
            executor,
            state: std::sync::Mutex::default(),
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
        spec: MoveSpec,
        front: bool,
        cancel: Option<Arc<MoveCancel>>,
    ) -> bool {
        let now = Instant::now();
        if state.active.contains_key(key) || state.unmovable.get(key).is_some_and(|&exp| exp > now) {
            return false;
        }
        if front {
            state.queue.push_front(key.to_string());
        } else {
            state.queue.push_back(key.to_string());
        }
        host.acquire_inflight(src);
        if let Some(d) = spec.reserved_dst() {
            host.acquire_inflight(d);
        }
        if spec.kind() == MoveKind::Evacuate {
            state.evacuations += 1;
        }
        let held_dst = spec.reserved_dst().map(ToString::to_string);
        let mv = ActiveMove {
            src: src.to_string(),
            spec,
            held_dst,
            phase: KeyMovePhase::Queued,
            touched: false,
            cancel,
        };
        state.active.insert(key.to_string(), mv);
        true
    }

    /// Enqueue a background move. Holds `src` inflight until processed or dropped, plus `dst` for a
    /// rebalance or preimport. A preimport without `dst` is refused.
    pub fn enqueue(&self, key: &str, src: &str, dst: Option<&str>, kind: MoveKind, front: bool) -> bool {
        let Some(spec) = MoveSpec::new(kind, dst) else {
            return false;
        };
        let ok = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            Self::enqueue_locked(&mut state, self.host.as_ref(), key, src, spec, front, None)
        };
        if ok {
            self.wake.notify_one();
        }
        ok
    }

    /// Track request arrival for `key` so active-key evacuations park and in-flight flips are suppressed.
    pub fn begin_key_request(&self, key: &str, exportable: bool) {
        let mut state = self.state.lock().expect("mover mutex poisoned");
        state
            .key_reqs
            .entry(key.to_string())
            .and_modify(|req| {
                req.count = req.count.saturating_add(1);
                req.exportable |= exportable;
            })
            .or_insert(ActiveKeyReq {
                count: NonZeroUsize::MIN,
                exportable,
            });
        if let Some(mv) = state.active.get_mut(key) {
            mv.touched = true;
        }
    }

    /// Release request tracking for `key`, waking any parked evacuation or considering rebalance.
    pub fn finish_key_request(&self, key: &str) {
        let mut should_wake = false;
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            let mut had_chat = false;
            if let Some(req) = state.key_reqs.get_mut(key) {
                if let Some(rest) = NonZeroUsize::new(req.count.get() - 1) {
                    req.count = rest;
                    return;
                }
                had_chat = req.exportable;
                state.key_reqs.remove(key);
            }
            if state.requeue(key, KeyMovePhase::Parked) {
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
            || state.active.contains_key(key)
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
            MoveSpec::Rebalance {
                hint: Some(target.spec.name.clone()),
            },
            false,
            None,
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
        Self::ranked_targets_with_reserved(snapshots, &src.spec.name, &HashSet::new(), reserved_dst)
            .into_iter()
            .find(|b| {
                self.host.transfer_open(&b.spec.name)
                    && best_rebalance_target_check(src, b, state)
                    && state
                        .pair_block
                        .get(&(src.spec.name.clone(), b.spec.name.clone()))
                        .is_none_or(|&exp| exp <= now)
            })
    }

    /// Record a proxy `route_move` so rebalance does not immediately ping-pong the same key back.
    pub fn note_route_move(&self, key: &str) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let mut state = self.state.lock().expect("mover mutex poisoned");
        state.cooldown.retain(|_, &mut exp| exp > now);
        state.cooldown.insert(
            key.to_string(),
            now + Duration::from_secs_f64(self.tuning.move_cooldown_s),
        );
    }

    fn ranked_targets<'a>(
        snapshots: &'a [BackendMoverSnapshot],
        src_name: &str,
        tried: &HashSet<String>,
    ) -> Vec<&'a BackendMoverSnapshot> {
        Self::ranked_targets_with_reserved(snapshots, src_name, tried, None)
    }

    fn ranked_targets_with_reserved<'a>(
        snapshots: &'a [BackendMoverSnapshot],
        src_name: &str,
        tried: &HashSet<String>,
        reserved_dst: Option<&str>,
    ) -> Vec<&'a BackendMoverSnapshot> {
        let mut cands: Vec<&'a BackendMoverSnapshot> = snapshots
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
            let eff_inf = b
                .inflight
                .saturating_sub(usize::from(reserved_dst == Some(b.spec.name.as_str())));
            (
                eff_inf,
                b.active_sessions,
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
                if !(b.drained || is_drained(layout_dir, name)) {
                    state.drained.remove(name);
                    continue;
                }
                let was_drained = state.drained.contains_key(name);
                state.drained.entry(name.clone()).or_insert(None);
                if !enabled || was_drained {
                    continue;
                }
                // Stopped source cannot export over HTTP; skip queuing doomed exports.
                if is_stopped(layout_dir, name) {
                    continue;
                }

                let active_keys = self.host.active_session_keys(name, self.tuning.evac_active_s);
                for key in &active_keys {
                    let host = self.host.as_ref();
                    woke |= Self::enqueue_locked(&mut state, host, key, name, MoveSpec::Evacuate, false, None);
                }
                let mut exclude: HashSet<String> = active_keys.into_iter().collect();
                exclude.extend(state.active.keys().cloned());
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
                    let spec = MoveSpec::EvacuateIdle;
                    let host = self.host.as_ref();
                    woke |= Self::enqueue_locked(&mut state, host, &key, name, spec, false, None);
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
        let holds: HashMap<String, usize> = {
            let state = self.state.lock().expect("mover mutex poisoned");
            eligible
                .iter()
                .map(|b| (b.spec.name.clone(), mover_holds_on(&state, &b.spec.name)))
                .collect()
        };
        let real_inf = |b: &BackendMoverSnapshot| {
            let h = holds.get(&b.spec.name).copied().unwrap_or(0);
            b.inflight.saturating_sub(h)
        };
        let min_inflight = eligible.iter().map(|b| real_inf(b)).min().unwrap_or(0);
        let mut woke = false;
        let candidates: Vec<(String, usize, Vec<String>)> = eligible
            .iter()
            .filter_map(|src| {
                let active_budget = if src.active_sessions >= min_active + 2 {
                    (src.active_sessions - min_active) / 2
                } else {
                    0
                };
                let src_inf = real_inf(src);
                let inflight_budget = if src_inf >= min_inflight + 2 {
                    (src_inf - min_inflight) / 2
                } else {
                    0
                };
                let load_budget = active_budget.max(inflight_budget);
                let promo_budget = if eligible.iter().any(|dst| {
                    dst.spec.name != src.spec.name
                        && is_width_promotion(
                            src,
                            dst,
                            holds.get(&dst.spec.name).copied().unwrap_or(0),
                        )
                }) {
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
                    .active
                    .values()
                    .filter(|mv| mv.src == src_name)
                    .count();
                let mut need = budget.saturating_sub(pending_for_src);
                if need == 0 {
                    continue;
                }
                for key in keys {
                    if need == 0 {
                        break;
                    }
                    if state.busy(&key) {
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
        self.preimport_from_inner(leader_name, sources, budget, None)
            .await
    }

    /// Like `preimport_from`, but caps enqueued candidates to `floor(candidates * fraction)`
    /// (ordered largest-first) so a split rebalance moves only a share of active sessions.
    pub async fn preimport_from_fraction(
        &self,
        leader_name: &str,
        sources: Option<&[String]>,
        budget: Duration,
        fraction: f64,
    ) -> PreimportReport {
        let clamped = if fraction.is_finite() {
            fraction.clamp(0.0, 1.0)
        } else {
            0.0
        };
        self.preimport_from_inner(leader_name, sources, budget, Some(clamped))
            .await
    }

    async fn preimport_from_inner(
        &self,
        leader_name: &str,
        sources: Option<&[String]>,
        budget: Duration,
        max_fraction: Option<f64>,
    ) -> PreimportReport {
        if !self.enabled() {
            return PreimportReport::default();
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
        let mut ordered_keys = order_idle_candidates(&candidates_only);
        if let Some(frac) = max_fraction {
            let keep = ((ordered_keys.len() as f64) * frac).floor().max(0.0) as usize;
            ordered_keys.truncate(keep);
        }

        if budget.is_zero() {
            let total_candidates = ordered_keys.len() + untagged;
            return PreimportReport {
                enabled: true,
                candidates: total_candidates,
                moved: 0,
                cold: total_candidates,
                untagged,
            };
        }

        let cancel = Arc::new(MoveCancel::new(Instant::now() + budget));
        let mut enqueued = Vec::with_capacity(ordered_keys.len());
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            for key in &ordered_keys {
                if let Some(src) = home_map.get(key) {
                    if Self::enqueue_locked(
                        &mut state,
                        self.host.as_ref(),
                        key,
                        src,
                        MoveSpec::Preimport {
                            leader: leader_name.to_string(),
                        },
                        false,
                        Some(Arc::clone(&cancel)),
                    ) {
                        enqueued.push(key.clone());
                    }
                }
            }
        }
        let mut cancel_guard = PreimportCancelGuard {
            mover: self,
            keys: &enqueued,
            cancel,
            done: false,
        };
        if !enqueued.is_empty() {
            self.wake.notify_one();
        }

        self.wait_for_pending(&ordered_keys, budget, Some(&cancel_guard.cancel))
            .await;
        cancel_guard.cancel_now();
        // Wait briefly for any in-flight move woken by `cancel_now()` to drop its slot guard.
        if !enqueued.is_empty() {
            self.wait_for_pending(
                &enqueued,
                Duration::from_millis(250),
                Some(&cancel_guard.cancel),
            )
            .await;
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
                    MoveSpec::Evacuate,
                    true,
                    None,
                );
            }
        }
        self.wake.notify_one();

        self.wait_for_pending(&active_keys, budget, None).await;

        active_keys
            .iter()
            .filter(|k| self.host.table_home(k).as_deref() != Some(backend_name))
            .count()
    }

    /// Wait until none of `keys` is pending, or `budget` elapses.
    async fn wait_for_pending(
        &self,
        keys: &[String],
        budget: Duration,
        cancel: Option<&Arc<MoveCancel>>,
    ) {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            // Register for pending_done BEFORE inspecting state.active so notify_waiters()
            // cannot fire in between and cause a lost wakeup until `deadline`.
            let notified = self.pending_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let any_pending = {
                let state = self.state.lock().expect("mover mutex poisoned");
                keys.iter().any(|k| {
                    state.active.get(k).is_some_and(|mv| match cancel {
                        Some(c) => mv.cancel.as_ref().is_some_and(|mc| Arc::ptr_eq(mc, c)),
                        None => true,
                    })
                })
            };
            if !any_pending || tokio::time::Instant::now() >= deadline {
                break;
            }
            let _ = tokio::time::timeout_at(deadline, notified).await;
        }
    }

    /// True while `name` may take part in a move of `kind`.
    fn is_open(&self, kind: MoveKind, name: &str) -> bool {
        if kind == MoveKind::Preimport {
            self.host.preimport_open(name)
        } else {
            self.host.transfer_open(name)
        }
    }

    fn evacuation_budget_remaining(
        state: &MoverState,
        evac_budget_s: f64,
        src: &str,
        now: Instant,
    ) -> f64 {
        match state.drained.get(src).copied().flatten() {
            Some(started) => evac_budget_s - now.saturating_duration_since(started).as_secs_f64(),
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
    ) -> Option<DropReason> {
        if !self.enabled() {
            return Some(DropReason::Disabled);
        }
        if state.busy(&mv.key) {
            return Some(DropReason::Busy);
        }
        if self.host.table_home(&mv.key).as_deref() != Some(mv.src.as_str()) {
            return Some(DropReason::Moved);
        }
        let Some(src_snap) = snapshots.iter().find(|b| b.spec.name == mv.src) else {
            return Some(DropReason::Moved);
        };
        if src_snap.down {
            return Some(DropReason::Moved);
        }
        let kind = mv.spec.kind();
        let open = |name: &str| self.is_open(kind, name);
        if !open(&mv.src) || dst.is_some_and(|d| !open(&d.spec.name)) {
            return Some(DropReason::Closed);
        }
        if kind.is_evacuation() && is_stopped(self.host.layout_dir(), &mv.src) {
            return Some(DropReason::Stopped);
        }
        let Some(dst_snap) = dst else {
            return Some(if kind == MoveKind::EvacuateIdle {
                DropReason::NoRoom
            } else {
                DropReason::NoTarget
            });
        };
        if kind != MoveKind::Rebalance {
            return None;
        }
        if !best_rebalance_target_check(src_snap, dst_snap, state) {
            return Some(DropReason::Balanced);
        }
        if state
            .pair_block
            .get(&(mv.src.clone(), dst_snap.spec.name.clone()))
            .is_some_and(|&exp| exp > now)
        {
            return Some(DropReason::PairBlocked);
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
        verdict: MoveVerdict,
    ) -> AppliedVerdict {
        let now = Instant::now();
        let mut state = self.state.lock().expect("mover mutex poisoned");
        state.pair_block.retain(|_, until| *until > now);
        state.transient_strikes.retain(|_, (_, until)| *until > now);

        let cooldown_until = now + Duration::from_secs_f64(self.tuning.move_cooldown_s);
        if matches!(verdict, MoveVerdict::MixedBuild | MoveVerdict::Transient) {
            let block = Duration::from_secs_f64(self.tuning.mixed_build_pair_block_s);
            state.block_pair(src, dst, now + block);
        }
        let verdict = state.escalate_transient(key, verdict, cooldown_until);
        if matches!(verdict, MoveVerdict::MixedBuild | MoveVerdict::Transient) {
            return AppliedVerdict::Refused(verdict);
        }

        state.cooldown.retain(|_, &mut exp| exp > now);
        state.cooldown.insert(key.to_string(), cooldown_until);

        if verdict == MoveVerdict::Pair {
            state.block_pair(src, dst, cooldown_until);
        }
        if verdict == MoveVerdict::Unmovable {
            state.unmovable.retain(|_, &mut exp| exp > now);
            state.unmovable.insert(
                key.to_string(),
                now + Duration::from_secs_f64(self.tuning.unmovable_s),
            );
        }
        if verdict != MoveVerdict::Flip {
            return AppliedVerdict::Refused(verdict);
        }

        let touched = state.active.get(key).is_some_and(|mv| mv.touched);
        if state.busy(key) || touched || !self.host.commit_flip(key, src, dst, sid, credit) {
            state.dropped += 1;
            return AppliedVerdict::Touched;
        }
        state.moved += 1;
        AppliedVerdict::Flipped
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
            state.active.remove(key);
        }
        self.pending_done.notify_waiters();
    }

    /// On shutdown, give back the slots of every move still queued or parked.
    fn abandon_unstarted(&self) {
        {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            state.queue.clear();
            state.active.retain(|_, mv| {
                if mv.phase == KeyMovePhase::Running {
                    return true;
                }
                drop(ReservedInflightGuard::new(
                    Arc::clone(&self.host),
                    mv.src.clone(),
                    mv.spec.reserved_dst().map(ToString::to_string),
                ));
                false
            });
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
        dst: Option<&str>,
        reason: DropReason,
        started: Instant,
    ) {
        self.state.lock().expect("mover mutex poisoned").dropped += 1;
        drop(inflight_guard);
        self.release_pending(&mv.key);
        self.log_move(MoveLog {
            key: &mv.key,
            src: &mv.src,
            dst,
            kind: mv.spec.kind(),
            verdict: AppliedVerdict::Touched.as_str(),
            outcome: reason.as_str(),
            started,
            message: "",
        });
    }

    fn count_failure(&self, outcome: &str) {
        let mut state = self.state.lock().expect("mover mutex poisoned");
        *state.failed.entry(outcome.to_string()).or_insert(0) += 1;
    }

    fn pop_queued(&self) -> Option<QueuedMove> {
        let mut state = self.state.lock().expect("mover mutex poisoned");
        state.pop_queued()
    }

    /// The destination a popped move would use now.
    fn choose_destination<'a>(
        &self,
        state: &MoverState,
        mv: &QueuedMove,
        snapshots: &'a [BackendMoverSnapshot],
        now: Instant,
    ) -> Option<&'a BackendMoverSnapshot> {
        match &mv.spec {
            MoveSpec::Preimport { leader } => snapshots.iter().find(|b| b.spec.name == *leader),
            MoveSpec::Rebalance { hint } => {
                let src = snapshots.iter().find(|b| b.spec.name == mv.src)?;
                self.best_rebalance_target(state, snapshots, src, hint.as_deref(), now)
            }
            MoveSpec::Evacuate | MoveSpec::EvacuateIdle => {
                Self::ranked_targets(snapshots, &mv.src, &HashSet::new())
                    .into_iter()
                    .find(|b| self.host.transfer_open(&b.spec.name))
            }
        }
    }

    /// Decide whether a popped move transfers, parks, or is dropped.
    fn claim_locked(
        &self,
        state: &mut MoverState,
        mv: &QueuedMove,
        snapshots: &[BackendMoverSnapshot],
        now: Instant,
    ) -> Claim {
        if matches!(mv.spec, MoveSpec::Evacuate) && state.busy(&mv.key) && self.enabled() {
            if let Some(active) = state.active.get_mut(&mv.key) {
                active.phase = KeyMovePhase::Parked;
            }
            return Claim::Parked;
        }
        if matches!(mv.spec, MoveSpec::EvacuateIdle) {
            let src_live_drained = snapshots
                .iter()
                .find(|b| b.spec.name == mv.src)
                .is_some_and(|b| b.drained);
            if !src_live_drained {
                return Claim::Dropped(None, DropReason::Undrained);
            }
            let Some(clock) = state.drained.get_mut(&mv.src) else {
                return Claim::Dropped(None, DropReason::Undrained);
            };
            clock.get_or_insert(now);
            let budget = self.tuning.evac_budget_s;
            if Self::evacuation_budget_remaining(state, budget, &mv.src, now) <= 0.0 {
                return Claim::Dropped(None, DropReason::EvacBudget);
            }
        }
        let chosen = self.choose_destination(state, mv, snapshots, now);
        if let Some(reason) = self.drop_reason(state, mv, chosen, snapshots, now) {
            return Claim::Dropped(chosen.map(|b| b.spec.name.clone()), reason);
        }
        let src_spec = snapshots
            .iter()
            .find(|b| b.spec.name == mv.src)
            .expect("drop_reason checked src exists")
            .spec
            .clone();
        let dst_spec = chosen.expect("drop_reason checked dst exists").spec.clone();
        if let Some(active) = state.active.get_mut(&mv.key) {
            active.touched = false;
        }
        Claim::Ready(Box::new((src_spec, dst_spec)))
    }

    /// Process a single queued move if one is available. Returns `true` if a move was popped and handled.
    pub async fn process_next(&self) -> bool {
        let Some(mv) = self.pop_queued() else {
            return false;
        };
        self.process_move(mv).await;
        true
    }

    async fn process_move(&self, mv: QueuedMove) {
        let started = Instant::now();
        let kind = mv.spec.kind();
        let mut inflight_guard = ReservedInflightGuard::new(
            Arc::clone(&self.host),
            mv.src.clone(),
            mv.spec.reserved_dst().map(ToString::to_string),
        );

        if mv.cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            let dst = mv.spec.reserved_dst();
            self.drop_claimed(&mv, inflight_guard, dst, DropReason::Budget, started);
            return;
        }

        if kind == MoveKind::Rebalance {
            inflight_guard.retarget(None);
            set_held_dst(
                &mut self.state.lock().expect("mover mutex poisoned"),
                &mv.key,
                None,
            );
        }
        let snapshots = self.host.backends();
        let now = Instant::now();

        let claim = {
            let mut state = self.state.lock().expect("mover mutex poisoned");
            let claim = self.claim_locked(&mut state, &mv, &snapshots, now);
            if let Claim::Ready(pair) = &claim {
                inflight_guard.retarget(Some(pair.1.name.clone()));
                set_held_dst(&mut state, &mv.key, Some(&pair.1.name));
            }
            claim
        };

        let (src_spec, mut dst_spec) = match claim {
            Claim::Parked => {
                // The parked entry keeps `src` inflight reserved.
                inflight_guard.keep_parked();
                return;
            }
            Claim::Dropped(dst, reason) => {
                self.drop_claimed(&mv, inflight_guard, dst.as_deref(), reason, started);
                return;
            }
            Claim::Ready(pair) => *pair,
        };

        let auth = self.host.auth_headers();
        let mut tried: HashSet<String> = HashSet::new();
        let (res, last_sid, last_credit) = loop {
            // Both slots are held here. A layout transition reserves a box and then reads its
            // slots, so one that began after this destination was chosen is visible now.
            let src_open = self.is_open(kind, &src_spec.name);
            if !src_open || !self.is_open(kind, &dst_spec.name) {
                tried.insert(dst_spec.name.clone());
                let retarget = src_open && kind.is_evacuation();
                let Some(next_dst) = retarget.then(|| self.next_target(&mv.src, &tried)).flatten() else {
                    let dst = Some(dst_spec.name.as_str());
                    self.drop_claimed(&mv, inflight_guard, dst, DropReason::Closed, started);
                    return;
                };
                inflight_guard.retarget(Some(next_dst.name.clone()));
                set_held_dst(&mut self.state.lock().expect("mover mutex poisoned"), &mv.key, Some(&next_dst.name));
                dst_spec = next_dst;
                continue;
            }

            let mut timeout_s = self.tuning.move_fetch_s;
            if let Some(cancel) = &mv.cancel {
                if cancel.is_cancelled() {
                    let dst = Some(dst_spec.name.as_str());
                    self.drop_claimed(&mv, inflight_guard, dst, DropReason::Budget, started);
                    return;
                }
                timeout_s = timeout_s.min(cancel.remaining().as_secs_f64());
            }
            if kind == MoveKind::EvacuateIdle {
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
                    let dst = Some(dst_spec.name.as_str());
                    self.drop_claimed(&mv, inflight_guard, dst, DropReason::EvacBudget, started);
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
            let exec_fut = self.executor.execute_move(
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
            );
            let res = if let Some(cancel) = &mv.cancel {
                let notified = cancel.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if cancel.is_cancelled() {
                    let dst = Some(dst_spec.name.as_str());
                    self.drop_claimed(&mv, inflight_guard, dst, DropReason::Budget, started);
                    return;
                }
                let rem = cancel.remaining();
                tokio::select! {
                    biased;
                    _ = notified => {
                        let dst = Some(dst_spec.name.as_str());
                        self.drop_claimed(&mv, inflight_guard, dst, DropReason::Budget, started);
                        return;
                    }
                    r = tokio::time::timeout(rem, exec_fut) => match r {
                        Ok(v) => v,
                        Err(_) => {
                            let dst = Some(dst_spec.name.as_str());
                            self.drop_claimed(&mv, inflight_guard, dst, DropReason::Budget, started);
                            return;
                        }
                    }
                }
            } else {
                exec_fut.await
            };
            tried.insert(dst_spec.name.clone());

            if !res.ok
                && kind.is_evacuation()
                && refused_for_memory(&res)
                && !matches!(res.stage.as_deref(), Some("offer" | "export"))
            {
                if let Some(next_dst) = self.next_target(&mv.src, &tried) {
                    self.count_failure(&res.outcome);
                    self.log_move(MoveLog {
                        key: &mv.key,
                        src: &mv.src,
                        dst: Some(&dst_spec.name),
                        kind,
                        verdict: "retry",
                        outcome: &res.outcome,
                        started,
                        message: &res.message,
                    });
                    inflight_guard.retarget(Some(next_dst.name.clone()));
                    set_held_dst(&mut self.state.lock().expect("mover mutex poisoned"), &mv.key, Some(&next_dst.name));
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

        let applied = self.apply_verdict(
            &mv.key,
            &src_spec.name,
            &dst_spec.name,
            &last_sid,
            last_credit,
            MoveVerdict::of(&res),
        );
        if applied != AppliedVerdict::Flipped {
            self.count_failure(&res.outcome);
        }

        self.release_pending(&mv.key);
        drop(inflight_guard);

        let logged_outcome = if applied == AppliedVerdict::Touched {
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
            kind,
            verdict: applied.as_str(),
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
        let sem = Arc::new(tokio::sync::Semaphore::new(max_conc));

        let mut spawned = tokio::task::JoinSet::new();

        while !*shutdown.borrow() {
            while spawned.try_join_next().is_some() {}
            let has_queued = {
                let state = self.state.lock().expect("mover mutex poisoned");
                !state.queue.is_empty()
            };
            if has_queued {
                // Keep queued moves cancelable (`KeyMovePhase::Queued`) while awaiting a permit.
                let permit = tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    p = Arc::clone(&sem).acquire_owned() => match p {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };
                if *shutdown.borrow() {
                    break;
                }
                let Some(mv) = self.pop_queued() else {
                    continue;
                };
                let me = Arc::clone(&self);
                let task = async move {
                    let _permit = permit;
                    me.process_move(mv).await;
                };
                if max_conc == 1 {
                    task.await;
                } else {
                    spawned.spawn(task);
                }
                continue;
            }
            tokio::select! {
                _ = shutdown.changed() => {}
                _ = scan_tick.tick() => {
                    self.scan_drains();
                    self.scan_rebalance();
                }
                _ = self.wake.notified() => {}
            }
        }
        while spawned.join_next().await.is_some() {}
        self.abandon_unstarted();
    }

    /// Snapshot for `/stats.json["cluster"]["mover"]` (and legacy `/stats.json["mover"]`).
    pub fn stats(&self) -> Value {
        let state = self.state.lock().expect("mover mutex poisoned");
        json!({
            "enabled": self.enabled(),
            "queued": state.queue.len(),
            "parked": state
                .active
                .values()
                .filter(|mv| mv.phase == KeyMovePhase::Parked)
                .count(),
            "moved": state.moved,
            "dropped": state.dropped,
            "failed": state.failed,
            "evacuations": state.evacuations,
        })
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

    fn refused_res(outcome: &str) -> PeerFetchResult {
        PeerFetchResult {
            ok: false,
            outcome: outcome.to_string(),
            terminal: true,
            ..ok_res()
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
        let verdict = |outcome| refusal_verdict(outcome).as_str();
        assert_eq!(verdict("import_409"), "key");
        assert_eq!(verdict("import_422"), "pair");
        assert_eq!(verdict("export_422"), "unmovable");
        assert_eq!(verdict("mixed_build"), "mixed-build");
        assert_eq!(verdict("import_503"), "transient");
        assert_eq!(verdict("offer_503"), "transient");
        assert_eq!(verdict("pull_503"), "transient");
        assert_eq!(verdict("export_503"), "transient");
        assert_eq!(verdict("props_http_502"), "transient");
        assert_eq!(verdict("props_http_599"), "transient");
        assert_eq!(verdict("props_http_499"), "key");
        assert_eq!(verdict("props_http_600"), "key");
        assert_eq!(verdict("props_timeout"), "transient");
        assert_eq!(verdict("props_io_error"), "transient");
        assert_eq!(verdict("offer_identity_pending"), "transient");
        assert_eq!(verdict("pull_identity_pending"), "transient");
        assert_eq!(verdict("export_identity_pending"), "transient");
        assert_eq!(verdict("import_identity_pending"), "transient");
        assert_eq!(verdict("offer_422"), "unmovable");
        assert_eq!(verdict("pull_422"), "pair");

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
    async fn shutdown_returns_the_slots_of_parked_and_queued_moves() {
        let (_dir, host, _exec, mover) = evacuation_rig(&["A", "B"]);
        let mover = Arc::new(mover);
        mover.begin_key_request("k1", true);
        assert!(mover.enqueue("k1", "A", None, MoveKind::Evacuate, false));
        assert!(mover.process_next().await);
        assert!(mover.enqueue("k2", "A", Some("B"), MoveKind::Preimport, false));
        assert_eq!((host.inflight_of("A"), host.inflight_of("B")), (2, 1));

        let (tx_stop, rx_stop) = watch::channel(true);
        Arc::clone(&mover).run(rx_stop).await;
        drop(tx_stop);

        assert_eq!((host.inflight_of("A"), host.inflight_of("B")), (0, 0));
        let st = mover.stats();
        assert_eq!((st["queued"].as_u64(), st["parked"].as_u64()), (Some(0), Some(0)));
        mover.finish_key_request("k1");
        assert!(!mover.process_next().await, "an abandoned move never comes back");
    }

    #[tokio::test]
    async fn idle_evacuations_left_over_from_a_lifted_drain_are_dropped() {
        let (dir, host, exec, mover) = evacuation_rig(&["A", "C"]);
        host.key_meta
            .lock()
            .unwrap()
            .insert("k1".into(), (unix_now_s(), Some(10)));

        fs::write(dir.path().join("drain.A"), "").unwrap();
        mover.scan_drains();
        assert_eq!(mover.stats()["queued"], 1);

        fs::remove_file(dir.path().join("drain.A")).unwrap();
        mover.scan_drains();
        assert!(mover.process_next().await);

        assert!(exec.attempts.lock().unwrap().is_empty());
        assert_eq!(host.table_home("k1").as_deref(), Some("A"));
        assert_eq!((host.inflight_of("A"), host.inflight_of("C")), (0, 0));
        assert_eq!(host.logs.lock().unwrap()[0]["outcome"], "undrained");
    }

    #[tokio::test]
    async fn idle_evacuation_dropped_even_without_rescan_after_drain_lift() {
        let (dir, host, exec, mover) = evacuation_rig(&["A", "C"]);
        host.key_meta
            .lock()
            .unwrap()
            .insert("k1".into(), (unix_now_s(), Some(10)));

        fs::write(dir.path().join("drain.A"), "").unwrap();
        mover.scan_drains();
        assert_eq!(mover.stats()["queued"], 1);

        // Remove drain.A WITHOUT calling scan_drains(); claim_locked must check live drained state.
        fs::remove_file(dir.path().join("drain.A")).unwrap();
        assert!(mover.process_next().await);

        assert!(exec.attempts.lock().unwrap().is_empty());
        assert_eq!(host.table_home("k1").as_deref(), Some("A"));
        assert_eq!((host.inflight_of("A"), host.inflight_of("C")), (0, 0));
        assert_eq!(host.logs.lock().unwrap()[0]["outcome"], "undrained");
    }

    #[test]
    fn a_preimport_without_a_leader_is_refused_and_holds_nothing() {
        let (_dir, host, _exec, mover) = evacuation_rig(&["A", "B"]);
        assert!(!mover.enqueue("k1", "A", None, MoveKind::Preimport, false));
        assert_eq!(host.inflight_of("A"), 0);
        assert_eq!(mover.stats()["queued"], 0);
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
    async fn preimport_from_fraction_moves_only_share_of_sessions() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S1", "S3"]));
        for key in ["k1", "k2", "k3", "k4"] {
            host.table.lock().unwrap().insert(key.into(), "S1".into());
            host.sids.lock().unwrap().insert(key.into(), key.into());
            host.active_keys.lock().unwrap().insert(key.into(), (100.0, "S1".into()));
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

        let sources = ["S1".to_string()];
        let rep = mover
            .preimport_from_fraction("S3", Some(&sources), Duration::from_secs(2), 0.5)
            .await;
        assert_eq!((rep.candidates, rep.moved), (2, 2));
        let on_s3 = ["k1", "k2", "k3", "k4"]
            .iter()
            .filter(|k| host.table_home(k).as_deref() == Some("S3"))
            .count();
        assert_eq!(on_s3, 2, "half of S1's active sessions should move to S3");

        // Lone session is never migrated away by a 0.5 share.
        host.table.lock().unwrap().retain(|k, _| *k == "k1");
        host.active_keys.lock().unwrap().retain(|k, _| *k == "k1");
        host.table.lock().unwrap().insert("k1".into(), "S1".into());
        host.active_keys.lock().unwrap().insert("k1".into(), (100.0, "S1".into()));
        let rep_lone = mover
            .preimport_from_fraction("S3", Some(&sources), Duration::from_secs(1), 0.5)
            .await;
        assert_eq!((rep_lone.candidates, rep_lone.moved), (0, 0));
        assert_eq!(host.table_home("k1").as_deref(), Some("S1"));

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

    /// `n` sessions `k1..` on S1, with S2 to S5 idle, and an executor answering per `(key, dst)`.
    fn rebalance_rig(
        n: usize,
        exec: impl Fn(&str, &str) -> PeerFetchResult + Send + Sync + 'static,
    ) -> (TempDir, Arc<MockHost>, Mover) {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let names = ["S1", "S2", "S3", "S4", "S5"];
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &names));
        for i in 1..=n {
            let key = format!("k{i}");
            host.table.lock().unwrap().insert(key.clone(), "S1".into());
            host.sids.lock().unwrap().insert(key.clone(), key.clone());
            host.active_keys.lock().unwrap().insert(key, (100.0, "S1".into()));
        }
        host.backends.lock().unwrap()[0].active_sessions = n;
        let mover = Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::new(ScriptedExecutor::new(move |key, _src, dst| exec(key, dst))),
        );
        (dir, host, mover)
    }

    fn blocked_for(state: &MoverState, dst: &str) -> Option<Duration> {
        let until = state.pair_block.get(&("S1".to_string(), dst.to_string()))?;
        Some(until.saturating_duration_since(Instant::now()))
    }

    fn apply(mover: &Mover, key: &str, dst: &str, verdict: MoveVerdict) -> AppliedVerdict {
        mover.apply_verdict(key, "S1", dst, key, None, verdict)
    }

    const REFUSED_TRANSIENT: AppliedVerdict = AppliedVerdict::Refused(MoveVerdict::Transient);
    const REFUSED_KEY: AppliedVerdict = AppliedVerdict::Refused(MoveVerdict::Key);

    #[tokio::test]
    async fn third_transient_failure_in_a_row_cools_the_key_down() {
        let (_dir, host, mover) = rebalance_rig(8, |key, _dst| match key {
            "k1" => refused_res("import_503"),
            _ => ok_res(),
        });

        for (failures, dst) in [(1, "S2"), (2, "S3"), (3, "S4")] {
            assert!(mover.consider_key("k1"), "failure {failures}");
            assert!(mover.process_next().await);
            let state = mover.state.lock().unwrap();
            let blocked = blocked_for(&state, dst).unwrap();
            assert!(blocked > Duration::from_secs(5) && blocked <= Duration::from_secs(10));
            assert_eq!(state.cooldown.contains_key("k1"), failures == 3);
            assert_eq!(state.transient_strikes.contains_key("k1"), failures < 3);
        }
        {
            let state = mover.state.lock().unwrap();
            let cooldown = state.cooldown["k1"].saturating_duration_since(Instant::now());
            assert!(cooldown > Duration::from_secs(590));
            assert_eq!(state.failed["import_503"], 3);
        }

        assert!(!mover.consider_key("k1"), "S5 is open but k1 is cooling down");
        assert!(mover.consider_key("k2"));
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k2").as_deref(), Some("S5"));
    }

    #[tokio::test]
    async fn duplicate_flag_moves_a_session_and_duplicate_wording_does_not() {
        for outcome in ["pull_409", "import_409"] {
            for (duplicate, memory_refused, message, home) in [
                (true, false, "duplicate", "S2"),
                (true, true, "no_memory: duplicate", "S1"),
                (false, true, "no_memory: stale or duplicate", "S1"),
                (false, false, "stale or duplicate", "S1"),
            ] {
                let case = format!("{outcome} {duplicate} {memory_refused} {message}");
                let (_dir, host, mover) = rebalance_rig(8, move |_key, _dst| PeerFetchResult {
                    message: message.to_string(),
                    memory_refused,
                    duplicate,
                    ..refused_res(outcome)
                });
                assert!(mover.consider_key("k1"));
                assert!(mover.process_next().await);

                assert_eq!(host.table_home("k1").as_deref(), Some(home), "{case}");
                let state = mover.state.lock().unwrap();
                assert_eq!(state.moved, u64::from(home == "S2"), "{case}");
                assert!(state.cooldown.contains_key("k1"), "{case}");
                assert!(state.pair_block.is_empty(), "{case}");
            }
        }
    }

    #[test]
    fn any_other_verdict_or_expiry_ends_a_transient_streak() {
        for ending in [
            MoveVerdict::Flip,
            MoveVerdict::MixedBuild,
            MoveVerdict::Pair,
            MoveVerdict::Unmovable,
            MoveVerdict::Key,
        ] {
            let (_dir, _host, mover) = rebalance_rig(2, |_, _| ok_res());
            for _ in 0..2 {
                assert_eq!(apply(&mover, "k1", "S2", MoveVerdict::Transient), REFUSED_TRANSIENT);
            }
            apply(&mover, "k1", "S2", ending);
            assert!(mover.state.lock().unwrap().transient_strikes.is_empty(), "{ending:?}");
            assert_eq!(apply(&mover, "k1", "S2", MoveVerdict::Transient), REFUSED_TRANSIENT);
        }

        let (_dir, _host, mover) = rebalance_rig(2, |_, _| ok_res());
        for _ in 0..2 {
            apply(&mover, "k1", "S2", MoveVerdict::Transient);
        }
        mover.state.lock().unwrap().transient_strikes.get_mut("k1").unwrap().1 = Instant::now();
        apply(&mover, "k2", "S2", MoveVerdict::Transient);
        assert!(!mover.state.lock().unwrap().transient_strikes.contains_key("k1"));
        assert_eq!(apply(&mover, "k1", "S2", MoveVerdict::Transient), REFUSED_TRANSIENT);
    }

    #[test]
    fn transient_strikes_are_counted_per_key() {
        let (_dir, _host, mover) = rebalance_rig(3, |_, _| ok_res());
        for key in ["k1", "k2", "k3", "k1", "k2", "k3"] {
            assert_eq!(apply(&mover, key, "S2", MoveVerdict::Transient), REFUSED_TRANSIENT);
        }
        assert!(mover.state.lock().unwrap().cooldown.is_empty());
        assert_eq!(apply(&mover, "k1", "S2", MoveVerdict::Transient), REFUSED_KEY);
        let state = mover.state.lock().unwrap();
        assert_eq!(state.cooldown.keys().collect::<Vec<_>>(), ["k1"]);
        assert_eq!(state.transient_strikes.len(), 2);
    }

    #[test]
    fn short_block_verdicts_prune_expired_pairs_and_keep_longer_blocks() {
        for storm in [MoveVerdict::MixedBuild, MoveVerdict::Transient] {
            let (_dir, _host, mover) = rebalance_rig(2, |_, _| ok_res());
            apply(&mover, "k1", "S3", MoveVerdict::Pair);
            // Seeded after `Pair`, so only the storm itself can prune it.
            let expired = ("gone".to_string(), "S2".to_string());
            mover.state.lock().unwrap().pair_block.insert(expired, Instant::now());
            apply(&mover, "k2", "S2", storm);
            apply(&mover, "k2", "S3", storm);

            let state = mover.state.lock().unwrap();
            assert_eq!(state.pair_block.len(), 2, "{storm:?}");
            assert!(blocked_for(&state, "S2").unwrap() <= Duration::from_secs(10));
            assert!(blocked_for(&state, "S3").unwrap() > Duration::from_secs(590));
            assert!(!state.cooldown.contains_key("k2"), "{storm:?}");
        }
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

    fn test_spec(name: &str, port: u16) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: name.to_string(),
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    #[test]
    fn should_rebalance_pair_respects_inflight_and_prevents_ping_pong() {
        let mk = |name: &str, inflight: usize, active_sessions: usize| BackendMoverSnapshot {
            spec: test_spec(name, 11311),
            down: false,
            drained: false,
            admits: true,
            tp_width: 1,
            inflight,
            routed: 0,
            active_sessions,
        };
        // Exact production bug: S3(1r, 5s) must NEVER rebalance to S4(1r, 1s) or S2(3r, 1s).
        assert!(!should_rebalance_pair(&mk("S3", 1, 5), &mk("S4", 1, 1), 0, 0));
        assert!(!should_rebalance_pair(&mk("S3", 1, 5), &mk("S2", 3, 1), 0, 0));
        assert!(!should_rebalance_pair(&mk("S2", 2, 5), &mk("S4", 1, 1), 0, 0));
        assert!(!should_rebalance_pair(&mk("S3", 1, 1), &mk("S4", 0, 1), 0, 0));

        // Self-held slot on src (true 2r vs 1r, inflated to 3r vs 1r) must NOT falsely trigger a 2r -> 1r flip.
        assert!(!should_rebalance_pair(&mk("S2", 3, 5), &mk("S4", 1, 1), 1, 0));

        // Shedding overloaded inflight MUST fire even when session counts match.
        assert!(should_rebalance_pair(&mk("S2", 5, 5), &mk("S3", 0, 5), 0, 0));
        assert!(should_rebalance_pair(&mk("S2", 3, 5), &mk("S4", 1, 1), 0, 0));
        assert!(should_rebalance_pair(&mk("S2", 2, 5), &mk("S3", 0, 5), 0, 0));

        // Warm idle cache balancing still works when dst is idle.
        assert!(should_rebalance_pair(&mk("S3", 0, 5), &mk("S4", 0, 1), 0, 0));
        assert!(should_rebalance_pair(&mk("S3", 1, 5), &mk("S4", 0, 1), 0, 0));

        // Self-reserved slot on dst does not falsely suppress a valid rebalance move.
        assert!(should_rebalance_pair(&mk("S2", 3, 5), &mk("S4", 2, 1), 0, 1));
    }

    #[test]
    fn ranked_targets_prefers_least_inflight_before_active_sessions() {
        let snaps = vec![
            BackendMoverSnapshot {
                spec: test_spec("S2", 11312),
                down: false,
                drained: false,
                admits: true,
                tp_width: 1,
                inflight: 4,
                routed: 10,
                active_sessions: 5,
            },
            BackendMoverSnapshot {
                spec: test_spec("S3", 11313),
                down: false,
                drained: false,
                admits: true,
                tp_width: 1,
                inflight: 0,
                routed: 10,
                active_sessions: 5,
            },
            BackendMoverSnapshot {
                spec: test_spec("S4", 11314),
                down: false,
                drained: false,
                admits: true,
                tp_width: 1,
                inflight: 1,
                routed: 1,
                active_sessions: 1,
            },
        ];
        let ranked = Mover::ranked_targets(&snaps, "S2", &HashSet::new());
        assert_eq!(ranked[0].spec.name, "S3", "idle S3 (0r) must beat busy S4 (1r)");
        assert_eq!(ranked[1].spec.name, "S4");
    }

    #[tokio::test]
    async fn note_route_move_blocks_immediate_mover_ping_pong() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S2", "S3"]));
        {
            let mut snaps = host.backends.lock().unwrap();
            snaps[0].active_sessions = 5; // S2
            snaps[1].active_sessions = 0; // S3
        }
        host.table.lock().unwrap().insert("hot".into(), "S2".into());
        host.sids.lock().unwrap().insert("hot".into(), "sid-hot".into());
        host.active_keys
            .lock()
            .unwrap()
            .insert("hot".into(), (100.0, "S2".into()));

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

        mover.note_route_move("hot");
        mover.scan_rebalance();
        assert!(
            !mover.process_next().await,
            "key recently moved by proxy route_move must stay in cooldown"
        );
        assert_eq!(host.table_home("hot").as_deref(), Some("S2"));
    }

    #[tokio::test]
    async fn chaos_aba_preserves_replacement_evacuation() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S1", "S3", "S4"]));
        host.table.lock().unwrap().insert("k".into(), "S1".into());
        host.sids.lock().unwrap().insert("k".into(), "sid-k".into());
        host.active_keys
            .lock()
            .unwrap()
            .insert("k".into(), (100.0, "S1".into()));

        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res())),
        ));
        let old_cancel = Arc::new(MoveCancel::new(Instant::now() + Duration::from_millis(80)));
        let enqueued = vec!["k".to_string()];
        {
            let mut state = mover.state.lock().unwrap();
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "k",
                "S1",
                MoveSpec::Preimport {
                    leader: "S3".to_string(),
                },
                false,
                Some(Arc::clone(&old_cancel)),
            ));
        }
        // Complete the preimport, then enqueue an unrelated evacuation on the same key from S3.
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k").as_deref(), Some("S3"));
        {
            let mut state = mover.state.lock().unwrap();
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "k",
                "S3",
                MoveSpec::Evacuate,
                true,
                None,
            ));
        }
        assert_eq!(host.inflight_of("S3"), 1);

        // Expiring the old preimport guard must leave the replacement evacuation untouched.
        let mut guard = PreimportCancelGuard {
            mover: &mover,
            keys: &enqueued,
            cancel: old_cancel,
            done: false,
        };
        guard.cancel_now();
        mover
            .wait_for_pending(&enqueued, Duration::from_millis(80), Some(&guard.cancel))
            .await;
        assert_eq!(host.inflight_of("S3"), 1, "replacement evacuation inflight must remain 1");
        assert!(
            mover.state.lock().unwrap().active.contains_key("k"),
            "replacement evacuation must remain queued"
        );
    }

    #[tokio::test]
    async fn chaos_aba_preserves_replacement_preimport() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["S1", "S3", "S4"]));
        host.table.lock().unwrap().insert("k".into(), "S1".into());
        host.sids.lock().unwrap().insert("k".into(), "sid-k".into());
        host.active_keys
            .lock()
            .unwrap()
            .insert("k".into(), (100.0, "S1".into()));

        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.1,
                max_concurrent: 1,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            Arc::new(ScriptedExecutor::new(|_k, _src, _dst| ok_res())),
        ));
        let old_cancel = Arc::new(MoveCancel::new(Instant::now() + Duration::from_millis(80)));
        let new_cancel = Arc::new(MoveCancel::new(Instant::now() + Duration::from_secs(5)));
        let enqueued = vec!["k".to_string()];
        {
            let mut state = mover.state.lock().unwrap();
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "k",
                "S1",
                MoveSpec::Preimport {
                    leader: "S3".to_string(),
                },
                false,
                Some(Arc::clone(&old_cancel)),
            ));
        }
        assert!(mover.process_next().await);
        assert_eq!(host.table_home("k").as_deref(), Some("S3"));
        {
            let mut state = mover.state.lock().unwrap();
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "k",
                "S3",
                MoveSpec::Preimport {
                    leader: "S4".to_string(),
                },
                false,
                Some(Arc::clone(&new_cancel)),
            ));
        }
        assert_eq!(host.inflight_of("S3"), 1);

        // Expiring the old preimport guard must leave the replacement preimport (with new_cancel) untouched.
        let mut guard = PreimportCancelGuard {
            mover: &mover,
            keys: &enqueued,
            cancel: old_cancel,
            done: false,
        };
        guard.cancel_now();
        mover
            .wait_for_pending(&enqueued, Duration::from_millis(80), Some(&guard.cancel))
            .await;
        assert_eq!(
            host.inflight_of("S3"),
            1,
            "replacement preimport inflight must remain 1"
        );
        assert!(
            mover.state.lock().unwrap().active.contains_key("k"),
            "replacement preimport must remain queued"
        );
        assert!(!new_cancel.is_cancelled(), "replacement cancel token must stay live");
    }

    #[tokio::test]
    async fn chaos_permit_cancel_releases_queued_move_while_permits_busy() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("fetch.on"), "").unwrap();
        let host = Arc::new(MockHost::new(dir.path().to_path_buf(), &["A1", "A2", "B1", "B2", "S1", "S3"]));
        for (k, src) in [("a1", "A1"), ("a2", "A2"), ("k1", "S1")] {
            host.table.lock().unwrap().insert(k.into(), src.into());
            host.sids.lock().unwrap().insert(k.into(), k.into());
            host.active_keys
                .lock()
                .unwrap()
                .insert(k.into(), (100.0, src.into()));
        }
        let entered = Arc::new(tokio::sync::Notify::new());
        let started_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        struct BlockingExec {
            entered: Arc<tokio::sync::Notify>,
            started: Arc<std::sync::atomic::AtomicUsize>,
            release: Arc<tokio::sync::Notify>,
        }
        #[async_trait]
        impl MoveTransferExecutor for BlockingExec {
            async fn execute_move(
                &self,
                _key: &str,
                _sid: &str,
                _src: &BackendSpec,
                _dst: &BackendSpec,
                _auth: &HeaderMap,
                _timeout: Duration,
            ) -> PeerFetchResult {
                self.started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.entered.notify_waiters();
                self.release.notified().await;
                ok_res()
            }
        }
        let exec = Arc::new(BlockingExec {
            entered: Arc::clone(&entered),
            started: Arc::clone(&started_count),
            release: Arc::clone(&release),
        });
        let mover = Arc::new(Mover::new(
            MoverConfig {
                enabled: true,
                interval_s: 0.5,
                max_concurrent: 2,
            },
            Arc::clone(&host) as Arc<dyn MoverHost>,
            exec,
        ));
        {
            let mut state = mover.state.lock().unwrap();
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "a1",
                "A1",
                MoveSpec::Preimport { leader: "B1".into() },
                false,
                None,
            ));
            assert!(Mover::enqueue_locked(
                &mut state,
                mover.host.as_ref(),
                "a2",
                "A2",
                MoveSpec::Preimport { leader: "B2".into() },
                false,
                None,
            ));
        }
        let (tx_stop, rx_stop) = watch::channel(false);
        let loop_task = tokio::spawn(Arc::clone(&mover).run(rx_stop));
        mover.wake.notify_one();
        while started_count.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            entered.notified().await;
        }
        // Both permits are now occupied by A1->B1 and A2->B2.
        let rep = mover
            .preimport_from_fraction("S3", Some(&["S1".to_string()]), Duration::from_millis(50), 1.0)
            .await;
        assert_eq!(rep.cold, 1);
        assert_eq!(rep.moved, 0);
        assert_eq!(host.inflight_of("S1"), 0, "S1 slot must not leak on permit-wait cancel");
        assert_eq!(host.inflight_of("S3"), 0, "S3 slot must not leak on permit-wait cancel");

        release.notify_waiters();
        let _ = tx_stop.send(true);
        let _ = loop_task.await;
    }
}
