//! Live TP1 <-> TP4 SwitchController state machine (owned by V2-U7).
//!
//! With `switcher.groups` configured the same controller runs the 3-state layout
//! (`4xTP1 <-> 2xTP2 <-> TP4`); that policy lives in `switcher_groups.rs`.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::{os::unix::fs::PermissionsExt, sync::atomic::Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use crate::util::{
    atomic_write_bytes_in_existing_dir, atomic_write_if_absent, join_all, lock_unpoisoned,
    round_dp,
};
use serde_json::{json, Value};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::cluster::admission::{AdmissionQueue, ReqKind};
use crate::cluster::internal::{drained_clean, valid_mode_report};
use crate::cluster::layout::{
    pin_on_disk, read_switch_n, read_width_max_prompt_tokens, remove_switch_on,
    resolve_switch_groups, SwitchGroup,
};
use crate::cluster::rdma_topology::{RdmaTopologySnapshot, RdmaTopologyStore};
use crate::solver::policy::{SolverAction, StandDownReason, WaiterSnapshot};
use crate::solver::signature::{classify_topology_snapshot, TopologyClass};
use crate::solver::SolverPolicy;
use crate::types::{
    unix_now_s, BackendSpec, InternalApi, ModeReport, RdmaLinkConfig, SwitcherConfig,
};

/// Maximum number of group tenure records retained in `SwitchInner::tenure_history`.
pub const TENURE_HISTORY_CAP: usize = 64;

/// Authoritative RDMA topology snapshot captured once when sending a group's `form`/`join` payloads.
#[derive(Debug, Clone, PartialEq)]
pub struct FormedTopology {
    pub snapshot: RdmaTopologySnapshot,
    pub class: TopologyClass,
    pub edge_matrix: Vec<Vec<u8>>,
    pub boxes: Vec<String>,
}

impl FormedTopology {
    pub fn from_snapshot(snapshot: RdmaTopologySnapshot, boxes: Vec<String>) -> Self {
        let (class, edge_matrix) = classify_topology_snapshot(&snapshot, &boxes);
        Self {
            snapshot,
            class,
            edge_matrix,
            boxes,
        }
    }
}

/// One recorded group tenure transition (adoption, formation, release, or fault).
#[derive(Debug, Clone, PartialEq)]
pub struct TenureRecord {
    pub tenure: u64,
    pub group: String,
    pub leader: String,
    pub members: Vec<String>,
    pub formed_topology: Option<FormedTopology>,
    pub start_ts: f64,
    pub end_ts: Option<f64>,
    pub reason: String,
}

/// Per-backend authoritative attribution state exported to the solver without holding `SwitchInner`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendSolverSnapshot {
    pub tenure: u64,
    pub unresolved: bool,
    pub reserved: bool,
    pub leased_or_sidecar: bool,
    pub healthy: bool,
    pub transfer_open: bool,
    pub room_mib: Option<u64>,
}

/// Per-group read-only snapshot exported to the solver without holding `SwitchInner`.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupSolverSnapshot {
    pub name: String,
    pub members: Vec<String>,
    pub leader: String,
    pub formed: bool,
    pub formed_topology: Option<FormedTopology>,
    pub room_mib: Option<u64>,
    pub transfer_open: bool,
    pub healthy: bool,
    pub leased_or_sidecar: bool,
}

/// Read-only snapshot of `SwitchController` state for solver decisions.
///
/// Always obtained under a single brief `SwitchInner` lock that is dropped before returning.
#[derive(Debug, Clone, PartialEq)]
pub struct SwitchSolverSnapshot {
    pub manual_mode_auto: bool,
    pub manual_epoch: u64,
    pub layout_rev: u64,
    /// Narrowest group the current load allows (`1` unless a width floor applies).
    pub width_floor: u32,
    pub has_active_lease_or_sidecar: bool,
    pub member_waiters: usize,
    pub backend_states: BTreeMap<String, BackendSolverSnapshot>,
    pub groups: Vec<GroupSolverSnapshot>,
    pub tenure_history: Vec<TenureRecord>,
}

/// Default `tp4.floor_mib` when `layout_dir/tp4.floor_mib` is absent.
pub const TP4_DEFAULT_FLOOR_MIB: u64 = 16384;
/// Default formation epoch deadline (ms).
pub const FORMATION_DEADLINE_MS: u64 = 1900;
/// Poll grace added past formation epoch deadline (seconds).
pub const FORMATION_POLL_GRACE_S: f64 = 0.1;
/// Time a drain command may take to answer after its wait window closes.
pub(crate) const DRAIN_RESPONSE_MARGIN: Duration = Duration::from_millis(500);
/// Outcome of a formation leg that did not fit the hold its members share.
pub(crate) const DEFERRED_BUDGET: &str = "deferred:budget";
const POLL_TIMEOUT: Duration = Duration::from_millis(500);
const STRAGGLER_ABORT_TIMEOUT: Duration = Duration::from_millis(500);

/// The instant by which members held for a transition must be serving again or be in
/// rollback. Every leg that holds the same members shares it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HoldBudget {
    work_until: Instant,
}

impl HoldBudget {
    pub(crate) fn starting_now(hold: Duration, cleanup: Duration) -> Self {
        Self {
            work_until: Instant::now() + hold.saturating_sub(cleanup),
        }
    }

    pub(crate) fn work_until(&self) -> Instant {
        self.work_until
    }

    pub(crate) fn left(&self) -> Duration {
        self.work_until.saturating_duration_since(Instant::now())
    }

    /// Time left once `need` is set aside for a later step.
    pub(crate) fn spare(&self, need: Duration) -> Duration {
        self.left().saturating_sub(need)
    }
}

const OK_STATES: [&str; 3] = ["idle", "released", "aborted"];
const TRANSIENT_STATES: [&str; 4] = ["draining", "forming", "aborting", "releasing"];

/// Clock abstraction returning monotonic-style seconds (`f64`).
pub type Clock = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Default monotonic clock (starts at `1.0` so `0.0` deadlines are always in the past).
pub fn default_clock() -> Clock {
    let start = Instant::now();
    Arc::new(move || 1.0 + start.elapsed().as_secs_f64())
}

/// Host callbacks decoupling `SwitchController` from `RouterCore`/`Mover`/`Layout` internals.
#[async_trait]
pub trait SwitchHost: Send + Sync {
    fn total_inflight(&self) -> u64 {
        0
    }

    fn take_generation_peak(&self) -> u64 {
        0
    }

    fn is_borrowed_or_drained(&self, _backend_name: &str) -> bool {
        false
    }

    /// True once `IdleSleepController` has dispatched sleep (past `Draining`), so mode polling and
    /// abort-chase restart orders must not probe or restart the sleeping box.
    fn is_sleeping(&self, _backend_name: &str) -> bool {
        false
    }

    fn is_backend_down(&self, _backend_name: &str) -> bool {
        false
    }

    fn mark_backend_down(&self, _backend_name: &str) {}

    /// Active sticky sessions across the cluster, each counted once.
    fn active_sessions(&self) -> u64 {
        0
    }

    /// Long prefills running at the router (marks the workload as mixed prefill + decode).
    fn long_prefills(&self) -> u64 {
        0
    }

    /// Live concurrent generation requests running at the router (the demand signal for grouped auto mode).
    fn active_generations(&self) -> u64 {
        0
    }

    /// In-flight requests on the named backends only (the member-scoped idle check).
    fn inflight_of(&self, _backend_names: &[String]) -> u64 {
        self.total_inflight()
    }

    fn invalidate_prompt_credits(&self, _backend_names: &[String]) {}

    async fn preimport(&self, _leader: &BackendSpec, _budget_s: f64) -> Value {
        json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0})
    }

    /// `preimport` for a group that covers only some boxes: move sessions homed on `sources`.
    async fn preimport_from(&self, _leader: &BackendSpec, _sources: &[String], _budget_s: f64) -> Value {
        json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0})
    }

    /// `preimport_from` capped to `fraction` (in `0.0..=1.0`) of active sessions on `sources`.
    /// Defaults to disabled (fail-closed) until a host wires `Mover::preimport_from_fraction`.
    async fn preimport_from_fraction(
        &self,
        _leader: &BackendSpec,
        _sources: &[String],
        _budget_s: f64,
        _fraction: f64,
    ) -> Value {
        json!({"enabled": false, "candidates": 0, "moved": 0, "cold": 0})
    }

    fn log_event(&self, event: Value) {
        if let Ok(line) = serde_json::to_string(&event) {
            println!("{line}");
        }
    }
}

/// Default no-op host logging structured JSON events to stdout.
#[derive(Debug, Default)]
pub struct DefaultSwitchHost;

#[async_trait]
impl SwitchHost for DefaultSwitchHost {}

/// Tuning overrides for `SwitchController` (defaults match `ds41-router.py:2835-2838`).
#[derive(Debug, Clone)]
pub struct SwitchTuning {
    pub drain_s: f64,
    pub down_s: f64,
    pub abort_silent_s: f64,
    pub preimport_s: f64,
    pub poll_s: f64,
    pub skew_ms: f64,
    pub miss_limit: u64,
    pub pin_fails: usize,
    pub pin_window_s: f64,
    pub formation_deadline_ms: u64,
}

impl Default for SwitchTuning {
    fn default() -> Self {
        Self {
            drain_s: 1.0,
            down_s: 2.0,
            abort_silent_s: 2.0,
            preimport_s: 10.0,
            poll_s: 1.0,
            skew_ms: 150.0,
            miss_limit: 3,
            pin_fails: 3,
            pin_window_s: 600.0,
            formation_deadline_ms: FORMATION_DEADLINE_MS,
        }
    }
}

/// Whether the model server on a box speaks the mode protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Support {
    #[default]
    Unknown,
    Supported,
    Unsupported,
}

impl Support {
    fn flag(self) -> Option<bool> {
        match self {
            Self::Unknown => None,
            Self::Supported => Some(true),
            Self::Unsupported => Some(false),
        }
    }
}

/// What the mode polls of one box have shown.
#[derive(Default)]
struct BackendPollState {
    /// The last report that parsed. It outlives failed polls.
    report: Option<ModeReport>,
    misses: u64,
    support: Support,
    /// Whether the latest poll parsed.
    poll_ok: bool,
    seq: u64,
    status: Option<u16>,
    offset_ms: Option<f64>,
}

/// Where a box that needs recovery stands.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RecoveryState {
    Needed,
    /// An abort is out: a box still not in TP1 `abort_silent_s` after `since` is restarted.
    Aborting { since: f64 },
}

/// The drain that precedes a TP4 step-down.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DrainState {
    Ready,
    /// Admission is held while in-flight work finishes.
    Draining { since: f64 },
    Cooldown { until: f64 },
}

/// The committed layout. A drain exists only for a formed 2-state TP4.
#[derive(Debug)]
enum Layout {
    /// 2-state, every box plain TP1. `last_n` is the attempt of the last TP4.
    Tp1 { last_n: u64 },
    Tp4 { n: u64, drain: DrainState },
    /// Committed groups and the attempt each one formed at.
    Grouped { formed: BTreeMap<String, u64>, last_n: u64 },
}

impl Default for Layout {
    fn default() -> Self {
        Self::Tp1 { last_n: 0 }
    }
}

impl Layout {
    fn n(&self) -> u64 {
        match *self {
            Self::Tp1 { last_n } | Self::Grouped { last_n, .. } => last_n,
            Self::Tp4 { n, .. } => n,
        }
    }
}

/// The transition a 2-state controller is running. A grouped controller reads it off the
/// reservations instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Up,
    Down,
}

/// `layout_dir/switch.n`, the attempt counter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum SwitchCounter {
    #[default]
    Unloaded,
    Unavailable,
    Loaded(u64),
}

impl SwitchCounter {
    fn value(self) -> Option<u64> {
        match self {
            Self::Loaded(n) => Some(n),
            Self::Unloaded | Self::Unavailable => None,
        }
    }
}

/// Whether the router has placed every box since it started.
enum StartupAdoption {
    /// `resolved` boxes are placed: adopted into a group, or left as plain TP1.
    Pending { resolved: HashSet<String> },
    Adopted,
}

impl Default for StartupAdoption {
    fn default() -> Self {
        Self::Pending {
            resolved: HashSet::new(),
        }
    }
}

/// Automatic demand-driven switching, or the operator's pin.
#[derive(Debug, Clone, Copy)]
enum ControlMode {
    Auto {
        /// Latched once TP4 has seen two concurrent generations.
        concurrent: bool,
        idle_since: Option<f64>,
        /// Width cap and deadline `(width, until)` held across a demand-driven step-down drain
        /// and its target formation, so draining requests cannot cancel it.
        step_down: Option<(u32, f64)>,
    },
    Manual { width: u32 },
}

impl Default for ControlMode {
    fn default() -> Self {
        Self::Auto {
            concurrent: false,
            idle_since: None,
            step_down: None,
        }
    }
}

impl ControlMode {
    fn pinned(self) -> Option<u32> {
        match self {
            Self::Manual { width } => Some(width),
            Self::Auto { .. } => None,
        }
    }

    fn step_down(self) -> Option<(u32, f64)> {
        match self {
            Self::Auto { step_down, .. } => step_down,
            Self::Manual { .. } => None,
        }
    }

    fn set_step_down(&mut self, latch: Option<(u32, f64)>) {
        if let Self::Auto { step_down, .. } = self {
            *step_down = latch;
        }
    }
}

/// Counts operator pin changes, so work planned under an older pin can tell.
#[derive(Debug, Clone, Copy, Default)]
struct ManualEpoch {
    current: u64,
    /// Latest `current` the policy loop has acted on.
    applied: u64,
}

/// Whether `switch.pinned` turns switching off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum PinState {
    #[default]
    Unpinned,
    Persisted,
    /// The breaker tripped and the file could not be written.
    Unwritten,
}

/// The layout demand asks for, and when it may be acted on.
struct DesiredTarget {
    groups: Vec<String>,
    due_at: f64,
}

/// What currently stops a formation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Blocker {
    Prompt,
    Off,
    Manual,
    Backoff,
    Calm,
    Box,
    State,
    Busy,
    Counter,
    Pinned,
    Budget,
    Cap,
}

impl Blocker {
    fn as_str(self) -> &'static str {
        match self {
            Self::Prompt => "prompt",
            Self::Off => "off",
            Self::Manual => "manual",
            Self::Backoff => "backoff",
            Self::Calm => "calm",
            Self::Box => "box",
            Self::State => "state",
            Self::Busy => "busy",
            Self::Counter => "counter",
            Self::Pinned => "pinned",
            Self::Budget => "budget",
            Self::Cap => "cap",
        }
    }
}

/// Non-reentrant state protected by `std::sync::Mutex` (never held across `.await`).
#[derive(Default)]
struct SwitchInner {
    layout: Layout,
    phase: Option<Phase>,
    counter: SwitchCounter,
    last_attempt: u64,
    max_seen: u64,
    adoption: StartupAdoption,
    polls: HashMap<String, BackendPollState>,
    recovery: HashMap<String, RecoveryState>,
    backoff_until: f64,
    calm_until: f64,
    control: ControlMode,
    epoch: ManualEpoch,
    failures: Vec<f64>,
    pin: PinState,
    switches_up: u64,
    switches_down: u64,
    aborts: u64,
    failed_count: u64,
    skipped_count: u64,
    mixed_falls: u64,
    restarts_ordered: u64,
    history: VecDeque<Value>,
    generation: u64,
    prompt_waiters: usize,
    reserved: HashMap<String, Reservation>,
    /// Highest attempt sent to each member: its own fence floor.
    sent_n: HashMap<String, u64>,
    desired: Option<DesiredTarget>,
    group_backoff: HashMap<String, f64>,
    release_retry_at: HashMap<String, f64>,
    form_drain_retry_at: HashMap<String, f64>,
    member_waiters: usize,
    /// Sticky home of each request waiting to run as TP1 (`None`: no home yet).
    prompt_homes: Vec<Option<String>>,
    /// Recent failure times per group, for the breaker that pins only that group.
    group_failures: HashMap<String, Vec<f64>>,
    /// Groups pinned off whose pin file could not be written.
    unwritten_group_pins: HashSet<String>,
    /// Counts the role changes of each box: reserved, formed, adopted, released or fallen.
    /// Something observed on a box holds only while this number stays the same.
    tenure: HashMap<String, u64>,
    /// Monotonic revision bumped on every tenure transition so sibling faults are never masked by max().
    layout_rev: u64,
    /// Authoritative formation-bound RDMA snapshot for each currently formed group.
    /// Absent for adopted groups so callers treat them as `TopologyClass::Unknown`.
    formed_matrices: HashMap<String, FormedTopology>,
    /// Bounded ring (capped at `TENURE_HISTORY_CAP`) of group tenure transitions.
    tenure_history: VecDeque<TenureRecord>,
    /// Last logged grouped policy-state signature so `policy_state` logs on every meaningful change without spam.
    last_policy_sig: Option<String>,
    /// Active immutable action handed off from `SolverEngine` when `policy == "solver"`.
    active_solver_action: Option<SolverAction>,
    /// Latched when `SolverEngine` falls back to legacy policy.
    solver_fallback_legacy: bool,
    /// Subset of `member_waiters` currently held by `active_solver_action`'s own reservations.
    own_action_hold_waiters: usize,
    /// Pending release outcomes drained by `run_solver_tick` outside `SwitchInner`.
    solver_release_outcomes: Vec<SolverReleaseOutcome>,
}

/// Release outcome queued under `SwitchInner` and drained by `run_solver_tick` outside the lock.
#[derive(Debug, Clone, PartialEq)]
pub enum SolverReleaseOutcome {
    DrainTimeout { group: String, now_s: f64 },
    ReleaseOk { group: String },
}

static NO_GROUPS: BTreeMap<String, u64> = BTreeMap::new();

impl SwitchInner {
    fn new(grouped: bool) -> Self {
        let layout = if grouped {
            Layout::Grouped {
                formed: BTreeMap::new(),
                last_n: 0,
            }
        } else {
            Layout::default()
        };
        Self {
            layout,
            ..Self::default()
        }
    }

    fn formed(&self) -> &BTreeMap<String, u64> {
        match &self.layout {
            Layout::Grouped { formed, .. } => formed,
            Layout::Tp1 { .. } | Layout::Tp4 { .. } => &NO_GROUPS,
        }
    }

    fn formed_mut(&mut self) -> Option<&mut BTreeMap<String, u64>> {
        match &mut self.layout {
            Layout::Grouped { formed, .. } => Some(formed),
            Layout::Tp1 { .. } | Layout::Tp4 { .. } => None,
        }
    }

    fn drain(&self) -> DrainState {
        match self.layout {
            Layout::Tp4 { drain, .. } => drain,
            Layout::Tp1 { .. } | Layout::Grouped { .. } => DrainState::Ready,
        }
    }

    fn set_drain(&mut self, next: DrainState) {
        if let Layout::Tp4 { drain, .. } = &mut self.layout {
            *drain = next;
        }
    }

    fn report(&self, name: &str) -> Option<&ModeReport> {
        self.polls.get(name)?.report.as_ref()
    }

    fn misses_of(&self, name: &str) -> u64 {
        self.polls.get(name).map_or(0, |p| p.misses)
    }

    fn polled(&self, name: &str) -> bool {
        self.polls.get(name).is_some_and(|p| p.poll_ok)
    }

    fn support(&self, name: &str) -> Support {
        self.polls.get(name).map_or(Support::Unknown, |p| p.support)
    }

    /// True when the box has no mode endpoint at all.
    fn answers_404(&self, name: &str) -> bool {
        self.polls.get(name).is_some_and(|p| p.status == Some(404))
    }

    fn offset_ms(&self, name: &str) -> Option<f64> {
        self.polls.get(name)?.offset_ms
    }

    /// The last report of a box that is still answering, healthy and taking work.
    fn admitting_report(&self, name: &str, miss_limit: u64) -> Option<&ModeReport> {
        self.report(name)
            .filter(|rep| self.misses_of(name) < miss_limit && !rep.quarantined && rep.admitting)
    }

    /// True when the operator changed the pin since `expected` was read.
    fn superseded(&self, expected: Option<u64>) -> bool {
        expected.is_some_and(|epoch| self.epoch.current != epoch)
    }

    /// True when the operator holds every box at TP1.
    fn pinned_to_tp1(&self) -> bool {
        self.control.pinned() == Some(1)
    }

    fn new_tenure(&mut self, members: &[String]) {
        self.layout_rev = self.layout_rev.saturating_add(1);
        for member in members {
            *self.tenure.entry(member.clone()).or_insert(0) += 1;
        }
    }

    fn record_tenure(
        &mut self,
        g: &SwitchGroup,
        formed_topology: Option<FormedTopology>,
        now: f64,
        end_ts: Option<f64>,
        reason: impl Into<String>,
    ) {
        self.new_tenure(&g.members);
        let tenure = self.tenure.get(g.leader()).copied().unwrap_or(0);
        if let Some(rec) = self
            .tenure_history
            .iter_mut()
            .rev()
            .find(|r| r.group == g.name && r.end_ts.is_none())
        {
            rec.end_ts = Some(now);
        }
        while self.tenure_history.len() >= TENURE_HISTORY_CAP {
            self.tenure_history.pop_front();
        }
        self.tenure_history.push_back(TenureRecord {
            tenure,
            group: g.name.clone(),
            leader: g.leader().to_string(),
            members: g.members.clone(),
            formed_topology,
            start_ts: now,
            end_ts,
            reason: reason.into(),
        });
    }

    fn floor(&self) -> u64 {
        self.counter.value().unwrap_or(0)
    }

    fn next_n(&self) -> u64 {
        self.floor().max(self.last_attempt).max(self.max_seen) + 1
    }

    /// The next attempt the model server can parse, or `None` once the counter is spent:
    /// it reads `n` as a positive signed 64-bit integer.
    fn next_wire_n(&self) -> Option<u64> {
        self.floor()
            .max(self.last_attempt)
            .max(self.max_seen)
            .checked_add(1)
            .filter(|n| *n <= MAX_WIRE_N)
    }
}

/// Owns the admission hold of a 2-state transition. Dropping it, also when the future
/// running the transition is cancelled, reopens admission.
struct TransitionGuard<'a> {
    ctl: &'a SwitchController,
}

impl<'a> TransitionGuard<'a> {
    fn new(ctl: &'a SwitchController, phase: Option<Phase>) -> Self {
        ctl.lock().phase = phase;
        Self { ctl }
    }
}

impl Drop for TransitionGuard<'_> {
    fn drop(&mut self) {
        self.ctl.lock().phase = None;
        self.ctl.admission.release_all();
    }
}

/// Largest attempt number the model server accepts.
const MAX_WIRE_N: u64 = i64::MAX as u64;
/// How far past its own clock the model server lets a formation deadline lie.
const WIRE_DEADLINE_HORIZON_MS: f64 = 10_000.0;

/// Live TP1 <-> TP4 SwitchController.
pub struct SwitchController {
    backends: Vec<BackendSpec>,
    layout_dir: PathBuf,
    config: SwitcherConfig,
    tuning: SwitchTuning,
    members: BTreeMap<String, Vec<String>>,
    leader_name: String,
    groups: Vec<SwitchGroup>,
    rdma_topology: Arc<RdmaTopologyStore>,
    internal: Arc<dyn InternalApi>,
    cache_transfer_key: Option<String>,
    admission: Arc<AdmissionQueue>,
    host: Arc<dyn SwitchHost>,
    clock: Clock,
    inner: Mutex<SwitchInner>,
    tick_lock: AsyncMutex<()>,
    member_wake: Notify,
    policy_wake: Notify,
}

impl SwitchController {
    /// Construct a new `SwitchController`.
    pub fn new(
        backends: Vec<BackendSpec>,
        layout_dir: impl Into<PathBuf>,
        config: SwitcherConfig,
        members: BTreeMap<String, Vec<String>>,
        internal: Arc<dyn InternalApi>,
        admission: Arc<AdmissionQueue>,
        host: Arc<dyn SwitchHost>,
    ) -> Self {
        let leader_name = config
            .leader
            .clone()
            .filter(|l| backends.iter().any(|b| b.name == *l))
            .unwrap_or_else(|| {
                backends
                    .first()
                    .map(|b| b.name.clone())
                    .unwrap_or_else(|| "S1".to_string())
            });
        let groups = resolve_switch_groups(&config);
        let inner = SwitchInner::new(!groups.is_empty());
        Self {
            backends,
            layout_dir: layout_dir.into(),
            config,
            tuning: SwitchTuning::default(),
            members,
            leader_name,
            groups,
            rdma_topology: Arc::new(RdmaTopologyStore::new(Vec::new())),
            internal,
            cache_transfer_key: None,
            admission,
            host,
            clock: default_clock(),
            inner: Mutex::new(inner),
            tick_lock: AsyncMutex::new(()),
            member_wake: Notify::new(),
            policy_wake: Notify::new(),
        }
    }

    /// Override clock (primarily for deterministic testing).
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Override low-level switch timeouts/tuning (primarily for testing).
    pub fn with_tuning(mut self, tuning: SwitchTuning) -> Self {
        self.tuning = tuning;
        self
    }

    /// Attach a dedicated Bearer secret for `/v1/cache/rdma/quiesce`.
    pub fn with_cache_transfer_key(mut self, key: Option<String>) -> Self {
        self.cache_transfer_key = key;
        self
    }

    /// RDMA cables between boxes, used to build each group's device matrix.
    pub fn with_rdma_links(mut self, links: Vec<RdmaLinkConfig>) -> Self {
        self.rdma_topology = Arc::new(RdmaTopologyStore::new(links));
        self
    }

    /// Shared live RDMA topology store (hardware-discovered with static fallback).
    pub fn with_rdma_topology(mut self, store: Arc<RdmaTopologyStore>) -> Self {
        self.rdma_topology = store;
        self
    }

    /// Configured TP4 leader backend name.
    pub fn leader_name(&self) -> &str {
        &self.leader_name
    }

    /// Current `(mode, N)` tuple.
    pub fn layout_mode_n(&self) -> (String, u64) {
        self.mode_n(&self.lock())
    }

    fn mode_n(&self, inner: &SwitchInner) -> (String, u64) {
        (self.mode_label(inner), inner.layout.n())
    }

    /// `"tp<width>"` of the widest committed layout.
    fn mode_label(&self, inner: &SwitchInner) -> String {
        match &inner.layout {
            Layout::Tp1 { .. } => "tp1".to_string(),
            Layout::Tp4 { .. } => "tp4".to_string(),
            Layout::Grouped { formed, .. } => self
                .groups
                .iter()
                .filter(|g| formed.contains_key(&g.name))
                .map(|g| g.size())
                .max()
                .map_or_else(|| "tp1".to_string(), |size| format!("tp{size}")),
        }
    }

    /// Backend names actively participating when a request is routed to `backend_name`
    /// (e.g., all 4 members in formed TP4, both pair members in formed TP2, or `[backend_name]` in TP1).
    pub fn serving_members(&self, backend_name: &str) -> Vec<String> {
        let inner = self.lock();
        if self.grouped() {
            if let Some((g, _)) = self.formed_group_of(&inner, backend_name) {
                return g.members.clone();
            }
            return vec![backend_name.to_string()];
        }
        if matches!(inner.layout, Layout::Tp4 { .. }) && backend_name == self.leader_name {
            return self.backends.iter().map(|b| b.name.clone()).collect();
        }
        vec![backend_name.to_string()]
    }

    pub fn manual_pinned_width(&self) -> Option<u32> { self.lock().control.pinned() }
    pub fn is_transitioning(&self) -> bool { self.lock().phase.is_some() }
    pub fn wake_loop(&self) { self.policy_wake.notify_one(); }

    /// Supported operator widths for this cluster configuration (`[1, 2, 4]`, `[1, 4]`, etc.).
    fn supported_widths(&self) -> Vec<u32> {
        let mut sizes = vec![1];
        if self.grouped() {
            let mut group_sizes: Vec<u32> = self
                .groups
                .iter()
                .map(|g| g.size())
                .filter(|&sz| sz > 1)
                .collect();
            group_sizes.sort_unstable();
            group_sizes.dedup();
            sizes.extend(group_sizes);
        } else {
            sizes.push(4);
        }
        sizes
    }

    fn manual_mode_label(width: Option<u32>) -> String {
        width.map_or_else(|| "auto".to_string(), |w| format!("tp{w}"))
    }

    /// Supported operator mode targets for this cluster configuration (e.g. `["auto", "tp1", "tp2", "tp4"]`).
    pub fn supported_modes(&self) -> Vec<String> {
        let mut modes = vec!["auto".to_string()];
        for sz in self.supported_widths() {
            modes.push(format!("tp{sz}"));
        }
        modes
    }

    /// Set or clear an operator manual TP mode pin (`"auto"`, `"tp1"`, `"tp2"`, `"tp4"`, ...).
    /// Wakes the switcher loop immediately when the pin changes; safety gates (`switch.on`, `borrow`, `prompt_cap`, fault breakers) still apply.
    pub fn set_manual_mode(&self, raw_mode: &str) -> Result<Value, String> {
        let mode = raw_mode.trim().to_ascii_lowercase();
        let supported = self.supported_modes();
        let next_width = if mode == "auto" {
            None
        } else if supported.contains(&mode) {
            mode.strip_prefix("tp").and_then(|s| s.parse::<u32>().ok())
        } else {
            let avail = supported.join(", ");
            let safe_echo = raw_mode.len() <= 32 && !raw_mode.chars().any(char::is_control);
            return Err(if safe_echo {
                format!("unsupported mode {raw_mode:?} (available: {avail})")
            } else {
                format!("unsupported mode (available: {avail})")
            });
        };

        let (changed, prev_label, current_mode) = {
            let mut inner = self.lock();
            let prev_width = inner.control.pinned();
            let changed = prev_width != next_width;
            if changed {
                inner.control = next_width.map_or_else(ControlMode::default, |width| ControlMode::Manual { width });
                inner.epoch.current = inner.epoch.current.saturating_add(1);
                inner.form_drain_retry_at.clear();
                inner.release_retry_at.clear();
                if next_width.is_some_and(|w| w > 1) {
                    // Explicit user step-up clears demand calm cooldown (fault backoffs stay intact).
                    inner.calm_until = 0.0;
                }
            }
            (changed, Self::manual_mode_label(prev_width), self.mode_label(&inner))
        };

        if changed {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "manual_mode_set",
                "from": prev_label,
                "to": mode,
            }));
            self.policy_wake.notify_one();
        }

        Ok(json!({
            "ok": true,
            "manual_mode": mode,
            "mode": current_mode,
            "available_modes": supported,
        }))
    }

    /// Box name for a backend (first configured `members[name]`, else `b.box_name`).
    pub fn box_of(&self, b: &BackendSpec) -> String {
        box_of(&self.members, b)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.layout_dir.join(name)
    }

    fn lock(&self) -> MutexGuard<'_, SwitchInner> {
        lock_unpoisoned(&self.inner)
    }

    /// Log `event` with a timestamp ahead of its own `fields`.
    fn emit(&self, event: &str, fields: Value) {
        let mut record = json!({"ts": unix_now_s(), "event": event});
        if let (Some(record), Value::Object(fields)) = (record.as_object_mut(), fields) {
            record.extend(fields);
        }
        self.host.log_event(record);
    }

    /// True if `switch.on` exists and switching is not pinned.
    pub fn switch_on(&self) -> bool {
        let inner = self.lock();
        self.switch_on_with_inner(&inner)
    }

    fn switch_on_with_inner(&self, inner: &SwitchInner) -> bool {
        inner.pin != PinState::Unwritten && self.path("switch.on").exists() && !pin_on_disk(&self.layout_dir)
    }

    /// Borrowed, drained by the router, or marked `drain.<name>`.
    fn parked(&self, backend_name: &str, borrows: &HashSet<String>) -> bool {
        self.host.is_borrowed_or_drained(backend_name)
            || self.path(&format!("drain.{backend_name}")).exists()
            || borrows.contains(backend_name)
    }

    fn any_borrowed_or_drained(&self) -> bool {
        let borrows = read_all_borrows(&self.layout_dir);
        self.backends.iter().any(|b| self.parked(&b.name, &borrows))
    }

    fn box_blocked(&self, b: &BackendSpec, borrows: &HashSet<String>) -> bool {
        self.parked(&b.name, borrows)
            || self.path(&format!("restart.{}", self.box_of(b))).exists()
            || self.host.is_backend_down(&b.name)
    }

    /// Load `layout_dir/switch.n` once if not yet loaded.
    pub fn load_switch_n(&self) {
        if self.lock().counter != SwitchCounter::Unloaded {
            return;
        }
        let loaded = read_switch_n(&self.layout_dir);
        {
            let mut inner = self.lock();
            if inner.counter != SwitchCounter::Unloaded {
                return;
            }
            inner.counter = loaded
                .as_ref()
                .map_or(SwitchCounter::Unavailable, |n| SwitchCounter::Loaded(*n));
            inner.generation = inner.generation.saturating_add(1);
        }
        self.admission.notify_all();
        if let Err(error) = loaded {
            self.emit("switch_n_unreadable", json!({"level": "error", "error": error}));
        }
    }

    fn write_private(&self, name: &str, text: &str) -> Result<(), String> {
        atomic_write_bytes_in_existing_dir(&self.path(name), text.as_bytes(), Some(0o600))
            .map_err(|e| e.to_string())
    }

    /// Persist `n` atomically with `0600` permissions to `layout_dir/switch.n` BEFORE sending any `N`.
    pub fn write_switch_n(&self, n: u64) -> bool {
        if let Err(e) = self.write_private("switch.n", &format!("{n}\n")) {
            self.emit("switch_n_write_failed", json!({"level": "error", "error": e}));
            return false;
        }
        {
            let mut inner = self.lock();
            if inner.counter != SwitchCounter::Loaded(n) {
                inner.counter = SwitchCounter::Loaded(n);
                inner.generation = inner.generation.saturating_add(1);
            }
        }
        self.admission.notify_all();
        true
    }

    /// TP1 -> TP4 view of a box: the formed leader in TP4, else an open TP1 past the fence.
    fn box_open_inner(&self, inner: &SwitchInner, b: &BackendSpec) -> bool {
        inner.admitting_report(&b.name, self.tuning.miss_limit).is_some_and(|rep| {
            if matches!(inner.layout, Layout::Tp4 { .. }) {
                b.name == self.leader_name
                    && rep.mode == "tp4"
                    && rep.state == "formed"
                    && rep.role == "leader"
            } else {
                rep.mode == "tp1"
                    && OK_STATES.contains(&rep.state.as_str())
                    && rep.high_water >= inner.floor()
            }
        })
    }

    fn mode_open_locked(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        if self.host.is_sleeping(backend_name) {
            return false;
        }
        let Some(b) = self.backends.iter().find(|b| b.name == backend_name) else {
            return false;
        };
        match inner.support(backend_name) {
            Support::Supported => self.box_open(inner, b),
            Support::Unsupported => {
                self.serves_tp1(inner, backend_name)
                    && (!self.switch_on_with_inner(inner) || inner.answers_404(backend_name))
            }
            Support::Unknown => false,
        }
    }

    fn box_open(&self, inner: &SwitchInner, b: &BackendSpec) -> bool {
        if self.grouped() {
            self.member_open(inner, b)
        } else {
            self.box_open_inner(inner, b)
        }
    }

    fn serves_tp1(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        if self.grouped() {
            self.formed_group_of(inner, backend_name).is_none()
        } else {
            matches!(inner.layout, Layout::Tp1 { .. })
        }
    }

    /// True if router admission allows forwarding to `backend_name`.
    pub fn admits(&self, backend_name: &str) -> bool {
        if self.admission.hold_active() {
            return false;
        }
        let inner = self.lock();
        !inner.reserved.contains_key(backend_name) && self.mode_open_locked(&inner, backend_name)
    }

    /// True if `backend_name` is currently reserved for an active layout transition, formation drain,
    /// or planned (`demand`/`manual`) release drain so sticky traffic waits instead of spilling cold.
    pub fn is_reserved(&self, backend_name: &str) -> bool {
        let inner = self.lock();
        inner
            .reserved
            .get(backend_name)
            .is_some_and(Reservation::holds_home)
    }

    /// Formed TP width served by `backend_name` (`2` for a formed TP2 leader, `4` for TP4, `1` otherwise).
    pub fn serving_width(&self, backend_name: &str) -> u32 {
        let inner = self.lock();
        if self.grouped() {
            match self.formed_group_of(&inner, backend_name) {
                Some((g, _)) if g.leader() == backend_name => g.size().max(1),
                _ => 1,
            }
        } else if matches!(inner.layout, Layout::Tp4 { .. }) && backend_name == self.leader_name {
            self.backends.len().max(1) as u32
        } else {
            1
        }
    }

    /// True if `backend_name` is open for recovery traffic.
    pub fn recovery_open(&self, backend_name: &str, check_cooldown: bool) -> bool {
        let (mode_open, polled) = {
            let inner = self.lock();
            let mode_open = self.mode_open_locked(&inner, backend_name);
            let polled = inner.polled(backend_name)
                || (inner.support(backend_name) == Support::Unsupported && inner.answers_404(backend_name));
            (mode_open, polled)
        };
        polled && mode_open && (!check_cooldown || !self.host.is_backend_down(backend_name))
    }

    /// True if backend is a TP4 follower (so cannot serve peer-fetch exports).
    pub fn is_follower(&self, backend_name: &str) -> bool {
        let inner = self.lock();
        if self.grouped() {
            return self
                .formed_group_of(&inner, backend_name)
                .is_some_and(|(g, _)| g.leader() != backend_name);
        }
        if !matches!(inner.layout, Layout::Tp4 { .. }) || backend_name == self.leader_name {
            return false;
        }
        match inner.report(backend_name) {
            None => true,
            Some(rep) => rep.mode == "tp4",
        }
    }

    /// True while a backend is mid-attempt and no box can take a turn.
    pub fn stalled_for_switch(&self) -> bool {
        let any_admitted = self.backends.iter().any(|b| self.admits(&b.name));
        if any_admitted {
            return false;
        }
        let inner = self.lock();
        inner.polls.iter().any(|(name, poll)| {
            poll.report
                .as_ref()
                .is_some_and(|rep| TRANSIENT_STATES.contains(&rep.state.as_str()))
                && inner.misses_of(name) < self.tuning.miss_limit
        })
    }

    /// True if at least one backend is admitted by switcher and not marked down in router.
    pub fn any_admitted_healthy(&self) -> bool {
        !self.admission.hold_active()
            && self
                .backends
                .iter()
                .any(|b| self.admits(&b.name) && !self.host.is_backend_down(&b.name))
    }

    /// True if the cluster is currently switching or recovering and may admit a backend soon.
    pub fn recovery_possible(&self) -> bool {
        if self.stalled_for_switch() || self.admission.hold_active() {
            return true;
        }
        let inner = self.lock();
        self.mode_label(&inner) != "tp1" || !inner.reserved.is_empty() || !inner.recovery.is_empty()
    }

    /// Check whether any condition currently blocks TP1 -> TP4 step-up.
    fn up_blocker(
        &self,
        inner: &SwitchInner,
        total_inflight: u64,
        switch_on: bool,
        any_borrowed_or_drained: bool,
    ) -> Option<Blocker> {
        if inner.prompt_waiters > 0 || self.admission.active_prompt_reason().is_some() {
            return Some(Blocker::Prompt);
        }
        if inner.counter.value().is_none() || !switch_on {
            return Some(Blocker::Off);
        }
        if inner.pinned_to_tp1() {
            return Some(Blocker::Manual);
        }
        let now = (self.clock)();
        if now < inner.backoff_until {
            return Some(Blocker::Backoff);
        }
        if inner.control.pinned().is_none() && now < inner.calm_until {
            return Some(Blocker::Calm);
        }
        if any_borrowed_or_drained {
            return Some(Blocker::Box);
        }
        let borrows = read_all_borrows(&self.layout_dir);
        for b in &self.backends {
            if inner.support(&b.name) != Support::Supported
                || !inner.polled(&b.name)
                || !self.box_open_inner(inner, b)
            {
                return Some(Blocker::State);
            }
            if self.box_blocked(b, &borrows) {
                return Some(Blocker::Box);
            }
        }
        if total_inflight > 0 {
            return Some(Blocker::Busy);
        }
        None
    }

    /// Convenience helper computing `up_blocker` from current state.
    pub fn current_up_blocker(&self) -> Option<&'static str> {
        let total_inflight = self.host.total_inflight();
        let any_borrowed_or_drained = self.any_borrowed_or_drained();
        let inner = self.lock();
        let switch_on = self.switch_on_with_inner(&inner);
        self.up_blocker(&inner, total_inflight, switch_on, any_borrowed_or_drained)
            .map(Blocker::as_str)
    }

    /// Check TP4 -> TP1 step-down triggers.
    pub fn down_reason(
        &self,
        prompt_reason: Option<&str>,
        switch_on: bool,
        any_borrowed_or_drained: bool,
        concurrent: bool,
    ) -> Option<String> {
        if let Some(r) = prompt_reason {
            return Some(r.to_string());
        }
        if !switch_on {
            return Some("switch.on removed".to_string());
        }
        if any_borrowed_or_drained {
            return Some("borrow".to_string());
        }
        if concurrent {
            return Some("concurrency".to_string());
        }
        None
    }

    /// Read `layout_dir/tp4.max_prompt_tokens` (`None` if absent, `Some(0)` fail-closed if unreadable).
    pub fn prompt_limit(&self) -> Option<usize> {
        read_width_max_prompt_tokens(&self.layout_dir, 4).unwrap_or_else(|error| {
            self.emit("prompt_limit_unreadable", json!({"level": "error", "error": error}));
            Some(0)
        })
    }

    /// Return TP1-only reason if `uncached_tokens` exceeds `limit`.
    pub fn tp1_only_reason(&self, uncached_tokens: usize, limit: Option<usize>) -> Option<String> {
        limit
            .filter(|lim| uncached_tokens > *lim)
            .map(|lim| format!("prompt_limit:{uncached_tokens}>{lim}"))
    }

    /// Hold TP1 step-up for `prompt_calm_s` (capped by `calm_s`) after a prompt/ablation TP1 step-down.
    pub fn stay_tp1(&self) {
        let dur = self.config.prompt_calm_s.min(self.config.calm_s);
        let target = (self.clock)() + dur;
        let mut inner = self.lock();
        if inner.control.pinned().is_none() && target > inner.calm_until {
            inner.calm_until = target;
        }
    }

    /// Mark recovery finished for `backend_name`.
    pub fn finish_recovery(&self, backend_name: &str) {
        if !self.recovery_open(backend_name, false) {
            return;
        }
        if self.admission.hold_active() || self.host.is_backend_down(backend_name) {
            return;
        }
        let removed = {
            let mut inner = self.lock();
            inner.recovery.remove(backend_name).is_some()
        };
        if removed {
            self.release_waiters();
        }
    }

    /// Release recovery waiters once a backend is usable, then wake the rest to re-check.
    fn release_waiters(&self) {
        if self.any_admitted_healthy() {
            self.admission.release_recovery();
        }
        self.admission.notify_all();
    }

    /// Poll a single backend's `/v1/internal/mode` without holding any lock across `.await`.
    pub async fn poll_one(&self, b: &BackendSpec) {
        if self.host.is_sleeping(&b.name) {
            let invalidate_credit = {
                let mut inner = self.lock();
                let poll = inner.polls.entry(b.name.clone()).or_default();
                let prev = poll.poll_ok;
                poll.poll_ok = false;
                poll.seq = poll.seq.saturating_add(1);
                prev
            };
            if invalidate_credit {
                self.host.invalidate_prompt_credits(std::slice::from_ref(&b.name));
            }
            return;
        }
        let sent = unix_now_s();
        let (status, rep_val, _err) = self
            .internal
            .call(b, "GET", "/v1/internal/mode", None, POLL_TIMEOUT)
            .await;
        let recv = unix_now_s();

        let parsed = if status == 200 {
            rep_val.as_ref().and_then(valid_mode_report)
        } else {
            None
        };

        let invalidate_credit;
        let auth_error;

        {
            let mut inner = self.lock();
            let held = self.admission.hold_active() || inner.reserved.contains_key(&b.name);
            let mut recovery_change = None;
            let mut seen_n = 0;
            let poll = inner.polls.entry(b.name.clone()).or_default();
            let prev_hw_n = poll.report.as_ref().map(|r| (r.n, r.high_water));
            let prev_poll_ok = poll.poll_ok;

            auth_error = matches!(status, 401 | 403) && poll.status != Some(status);
            poll.status = Some(status);
            poll.poll_ok = parsed.is_some();
            poll.seq = poll.seq.saturating_add(1);

            if let Some(norm) = parsed {
                invalidate_credit =
                    prev_hw_n.is_some_and(|(pn, phw)| norm.n < pn || norm.high_water < phw);
                poll.support = Support::Supported;
                poll.misses = 0;
                seen_n = norm.n.max(norm.high_water);

                if TRANSIENT_STATES.contains(&norm.state.as_str()) && !held {
                    recovery_change = Some(true);
                } else if norm.mode == "tp1"
                    && OK_STATES.contains(&norm.state.as_str())
                    && !norm.quarantined
                {
                    recovery_change = Some(false);
                }

                poll.offset_ms = norm
                    .clock_ms
                    .map(|c| round_dp(c as f64 - ((sent + recv) / 2.0) * 1000.0, 1));
                poll.report = Some(norm);
            } else {
                invalidate_credit = prev_poll_ok;
                if status != 200 && poll.support != Support::Supported {
                    poll.support = Support::Unsupported;
                }
                poll.misses = poll.misses.saturating_add(1);
            }

            inner.max_seen = inner.max_seen.max(seen_n);
            match recovery_change {
                // A box found mid-transition needs recovery.
                Some(true) => {
                    inner.recovery.entry(b.name.clone()).or_insert(RecoveryState::Needed);
                }
                // A verified TP1 report stops the abort clock; recovery still has to finish.
                Some(false) => {
                    if let Some(state) = inner.recovery.get_mut(&b.name) {
                        *state = RecoveryState::Needed;
                    }
                }
                None => {}
            }
        }

        if invalidate_credit {
            self.host.invalidate_prompt_credits(std::slice::from_ref(&b.name));
        }
        self.release_waiters();
        if auth_error {
            self.emit(
                "switch_mode_auth_error",
                json!({"level": "error", "box": self.box_of(b), "status": status}),
            );
        }
    }

    /// Poll all backends concurrently.
    pub async fn poll_all(&self) {
        self.load_switch_n();
        let futs = self.backends.iter().map(|b| self.poll_one(b));
        join_all(futs).await;
    }

    async fn command(
        &self,
        b: &BackendSpec,
        cmd: &str,
        payload: Option<Value>,
        timeout: Duration,
    ) -> (u16, Option<Value>) {
        if cmd == "abort" {
            let now = (self.clock)();
            let new_target = {
                let mut inner = self.lock();
                let previous = inner.recovery.get(&b.name).copied();
                if !matches!(previous, Some(RecoveryState::Aborting { .. })) {
                    inner.recovery.insert(b.name.clone(), RecoveryState::Aborting { since: now });
                }
                let inserted = previous.is_none();
                inner.aborts = inner.aborts.saturating_add(1);
                inserted
            };
            if new_target {
                self.admission.notify_all();
            }
        }
        if self.grouped() {
            self.note_sent(&b.name, payload.as_ref());
        }
        let path = format!("/v1/internal/{cmd}");
        let (status, obj, _) = self
            .internal
            .call(b, "POST", &path, payload.as_ref(), timeout)
            .await;
        if status == 400 {
            self.emit(
                "switch_command_error",
                json!({"level": "error", "box": self.box_of(b), "command": cmd, "status": status, "reason": obj}),
            );
        }
        (status, obj)
    }

    /// Quiesce persistent RDMA QPs on all backends before `drain`/`form` (`tp4`/`join`) (Carbon finding #4).
    ///
    /// Best-effort: `404` / `501` / errors on unmodified `mlx-serve` are ignored.
    async fn quiesce_rdma_all(&self) {
        self.quiesce_rdma(&self.backends, self.quiesce_timeout()).await;
    }

    fn quiesce_timeout(&self) -> Duration {
        Duration::from_secs_f64(self.tuning.drain_s.clamp(0.1, 2.0))
    }

    fn abort_timeout(&self) -> Duration {
        Duration::from_secs_f64(self.tuning.drain_s.max(0.1))
    }

    /// Time a formation needs from `form` to its last formed poll.
    fn formation_need(&self) -> Duration {
        Duration::from_millis(self.tuning.formation_deadline_ms) + Duration::from_secs_f64(FORMATION_POLL_GRACE_S)
    }

    /// Poll the targets before `limit`. Returns `true` only when every target completed polling
    /// before the deadline; on timeout, clears `last_poll_ok` for every target whose poll was
    /// cancelled so stale reports can never certify formation or release.
    async fn poll_targets_before(&self, group: Option<&SwitchGroup>, limit: Option<Instant>) -> bool {
        let Some(limit) = limit else {
            self.poll_targets(group).await;
            return true;
        };
        let targets = self.targets(group);
        let before_seq: Vec<(String, u64)> = {
            let inner = self.lock();
            targets
                .iter()
                .map(|b| (b.name.clone(), inner.polls.get(&b.name).map_or(0, |p| p.seq)))
                .collect()
        };
        let left = limit.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        if tokio::time::timeout(left, self.poll_targets(group)).await.is_ok() {
            return true;
        }
        let mut inner = self.lock();
        for (name, seq) in before_seq {
            let poll = inner.polls.entry(name).or_default();
            if poll.seq == seq {
                poll.poll_ok = false;
            }
        }
        false
    }

    async fn quiesce_rdma(&self, targets: &[BackendSpec], timeout: Duration) {
        let futs = targets.iter().map(|b| async move {
            if b.scheme != "http" {
                return (b.name.clone(), 0);
            }
            let (status, _val, _err) = crate::cluster::internal::http_json_request(
                &b.addr(),
                &b.addr(),
                "POST",
                "/v1/cache/rdma/quiesce",
                self.cache_transfer_key.as_deref(),
                Some(&json!({})),
                timeout,
            )
            .await;
            (b.name.clone(), status)
        });
        let _ = join_all(futs).await;
    }

    fn names(&self) -> Vec<String> {
        self.backends.iter().map(|b| b.name.clone()).collect()
    }

    /// Every backend but the TP4 leader.
    fn followers(&self) -> Vec<String> {
        self.backends
            .iter()
            .filter(|b| b.name != self.leader_name)
            .map(|b| b.name.clone())
            .collect()
    }

    /// Commit the 2-state layout back to TP1.
    fn drop_to_tp1(&self, preserve_leader: bool) {
        let to_invalidate = if preserve_leader { self.followers() } else { self.names() };
        self.host.invalidate_prompt_credits(&to_invalidate);
        let left_tp4 = {
            let mut inner = self.lock();
            let was_tp4 = matches!(inner.layout, Layout::Tp4 { .. });
            inner.layout = Layout::Tp1 {
                last_n: inner.layout.n(),
            };
            inner.generation = inner.generation.saturating_add(1);
            was_tp4
        };
        if left_tp4 {
            self.admission.release_prompt_waiters();
        }
        self.release_waiters();
    }

    pub fn is_adopted(&self) -> bool {
        matches!(self.lock().adoption, StartupAdoption::Adopted)
    }

    /// Perform one bounded startup poll + layout adoption before accepting HTTP traffic so
    /// restarting the router while backends are already formed in TP2/TP4 avoids a 503 window.
    pub async fn prime_adopt(&self, timeout: Duration) {
        let _guard = self.tick_lock.lock().await;
        let _ = tokio::time::timeout(timeout, self.poll_all()).await;
        if self.grouped() {
            self.adopt_groups();
        } else {
            self.adopt();
        }
    }

    fn adopt(&self) {
        let adopted_tp4 = {
            let mut inner = self.lock();
            if matches!(inner.adoption, StartupAdoption::Adopted) {
                return;
            }
            let has_tp4 = self
                .backends
                .iter()
                .any(|b| inner.report(&b.name).is_some_and(|r| r.mode == "tp4"));
            let ready = self.backends.iter().all(|b| {
                self.host.is_sleeping(&b.name)
                    || inner.report(&b.name).is_some()
                    || inner.misses_of(&b.name) >= self.tuning.miss_limit
                    || (!has_tp4 && inner.support(&b.name) == Support::Unsupported)
            });
            if !ready {
                return;
            }
            inner.adoption = StartupAdoption::Adopted;
            // A formed TP4 is one where every box agrees with the first one's attempt.
            let tp4_n = self
                .backends
                .first()
                .and_then(|b| inner.report(&b.name))
                .map(|r| r.n)
                .filter(|&n| self.tp4_fault_inner(&inner, n).is_none());
            if let Some(n) = tp4_n {
                inner.layout = Layout::Tp4 {
                    n,
                    drain: DrainState::Ready,
                };
                inner.generation = inner.generation.saturating_add(1);
            }
            tp4_n
        };
        self.release_waiters();
        if let Some(n) = adopted_tp4 {
            self.emit("layout_adopted", json!({"mode": "tp4", "N": n}));
        }
    }

    /// Why the backends are not a formed TP4 at attempt `n`.
    fn tp4_fault_inner(&self, inner: &SwitchInner, n: u64) -> Option<String> {
        self.backends.iter().find_map(|b| {
            let box_name = self.box_of(b);
            let live = inner.misses_of(&b.name) < self.tuning.miss_limit;
            let Some(rep) = inner.report(&b.name).filter(|_| live) else {
                return Some(format!("mixed: {box_name} missing"));
            };
            if rep.quarantined {
                return Some(format!("mixed: {box_name} quarantined"));
            }
            let role = if b.name == self.leader_name { "leader" } else { "follower" };
            let formed = (rep.mode.as_str(), rep.n, rep.state.as_str(), rep.role.as_str())
                == ("tp4", n, "formed", role);
            (!formed).then(|| {
                format!("mixed: {box_name} reports {}/{} N={}", rep.mode, rep.state, rep.n)
            })
        })
    }

    fn tp4_fault(&self) -> Option<String> {
        let inner = self.lock();
        self.tp4_fault_inner(&inner, inner.layout.n())
    }

    /// Record whether `switch.pinned` reached disk; waiters re-check when that flips.
    fn set_pin(&self, pin: PinState) {
        let changed = {
            let mut inner = self.lock();
            let changed = (inner.pin == PinState::Unwritten) != (pin == PinState::Unwritten);
            inner.pin = pin;
            changed
        };
        if changed {
            self.admission.notify_all();
        }
    }

    /// Count one failure toward the breaker and back off; enough of them pin switching off.
    fn record_failure(&self, reason: &str) {
        let now = (self.clock)();
        let pin_to_write = {
            let mut inner = self.lock();
            inner
                .failures
                .retain(|&t| now - t <= self.tuning.pin_window_s);
            inner.failures.push(now);
            inner.backoff_until = now + self.config.backoff_s;
            inner.failed_count = inner.failed_count.saturating_add(1);
            (inner.failures.len() >= self.tuning.pin_fails).then(|| {
                json!({
                    "since": unix_now_s(),
                    "reason": format!(
                        "{} failures in {} s: {reason}",
                        inner.failures.len(),
                        self.tuning.pin_window_s as u64
                    ),
                })
            })
        };
        let Some(pin) = pin_to_write else {
            return;
        };
        match self.write_private("switch.pinned", &pin.to_string()) {
            Ok(()) => self.set_pin(PinState::Persisted),
            Err(e) => {
                self.set_pin(PinState::Unwritten);
                self.emit("switch_pin_write_failed", json!({"level": "error", "error": e}));
            }
        }
        if let Err(e) = remove_switch_on(&self.layout_dir) {
            self.emit("switch_off_failed", json!({"level": "error", "error": e.to_string()}));
        }
        self.emit(
            "switch_pinned",
            json!({"level": "error", "since": pin["since"], "reason": pin["reason"]}),
        );
    }

    /// Send `abort` at each target's attempt, all at once.
    async fn abort_each(&self, targets: Vec<(BackendSpec, u64)>) {
        let timeout = self.abort_timeout();
        let futs = targets
            .into_iter()
            .map(|(b, n)| async move { self.command(&b, "abort", Some(json!({"n": n})), timeout).await });
        let _ = join_all(futs).await;
    }

    /// Abort `boxes` at `n`, or at each box's own reported attempt when `own` is set.
    async fn abort_boxes(&self, boxes: &[BackendSpec], n: u64, own: bool) {
        let targets = {
            let inner = self.lock();
            boxes
                .iter()
                .map(|b| {
                    let reported = inner.report(&b.name).map(|r| r.n).filter(|&r| own && r > 0);
                    (b.clone(), reported.unwrap_or(n))
                })
                .collect()
        };
        self.abort_each(targets).await;
    }

    pub fn order_restart(&self, b: &BackendSpec, reason: &str, n: u64) -> bool {
        self.host.invalidate_prompt_credits(std::slice::from_ref(&b.name));
        let written = write_restart_marker(&self.layout_dir, &self.box_of(b), reason, n, |event| {
            self.host.log_event(event)
        });
        if written {
            let mut inner = self.lock();
            inner.restarts_ordered = inner.restarts_ordered.saturating_add(1);
        }
        written
    }

    /// Commit the fall back to TP1: every box needs recovery. Returns the attempt that fell.
    fn fall_to_tp1(&self) -> u64 {
        let n = {
            let mut inner = self.lock();
            for name in self.names() {
                inner.recovery.entry(name).or_insert(RecoveryState::Needed);
            }
            inner.mixed_falls = inner.mixed_falls.saturating_add(1);
            inner.layout.n()
        };
        self.drop_to_tp1(false);
        n
    }

    async fn fall_mixed(&self, reason: &str) {
        let n = self.fall_to_tp1();
        let _reopen = TransitionGuard::new(self, None);
        self.record_failure(reason);
        self.emit("switch_failed", json!({"level": "warn", "N": n, "reason": reason}));
        self.abort_boxes(&self.backends, n, true).await;
    }

    /// Notify controller that the TP4 leader stalled (called by `ProgressWatchdog`).
    /// Returns true when this call ordered the leader's restart.
    pub async fn leader_stalled_async(&self, reason: &str) -> bool {
        if self.grouped() {
            let Some(StallScope::Group { name, n }) = self.stall_scope(&self.leader_name) else {
                return false;
            };
            let handled = self.group_stalled(&self.leader_name, &name, n, reason, || {}).await;
            return handled == StallHandled::Handled { restarted: true };
        }
        let _guard = self.tick_lock.lock().await;
        let (mode, n) = self.layout_mode_n();
        if mode != "tp4" {
            return false;
        }
        let restarted = self
            .backends
            .iter()
            .find(|b| b.name == self.leader_name)
            .is_some_and(|leader| self.order_restart(leader, &format!("leader_stall: {reason}"), n));
        self.fall_mixed(&format!("mixed: leader stall: {reason}")).await;
        restarted
    }

    /// Synchronous entry point compatible with `ClusterApi::leader_stalled`.
    pub fn leader_stalled(self: &Arc<Self>, reason: &str) {
        let (mode, n) = self.layout_mode_n();
        if !self.grouped() && mode != "tp4" {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let me = Arc::clone(self);
            let reason_owned = reason.to_string();
            handle.spawn(async move {
                me.leader_stalled_async(&reason_owned).await;
            });
        } else if !self.grouped() {
            if let Some(leader) = self.backends.iter().find(|b| b.name == self.leader_name) {
                self.order_restart(leader, &format!("leader_stall: {reason}"), n);
            }
            self.fall_to_tp1();
            self.record_failure(&format!("mixed: leader stall: {reason}"));
            self.admission.release_all();
        }
    }

    async fn fence(&self) {
        let late = {
            let inner = self.lock();
            self.backends
                .iter()
                .filter_map(|b| {
                    let floor = self.fence_floor(&inner, &b.name)?;
                    let rep = inner.report(&b.name)?;
                    (rep.high_water < floor && rep.state != "formed" && rep.state != "releasing")
                        .then(|| (b.clone(), floor.max(rep.n)))
                })
                .collect()
        };
        self.abort_each(late).await;
    }

    async fn chase(&self) {
        let (mode, layout_n) = self.layout_mode_n();
        let grouped = self.grouped();
        if mode != "tp1" && !grouped {
            return;
        }
        let now = (self.clock)();
        let mut to_finish = Vec::new();
        let mut to_restart = Vec::new();
        let mut to_resend = Vec::new();

        {
            let mut inner = self.lock();
            for b in &self.backends {
                if self.host.is_sleeping(&b.name) {
                    if let Some(state @ RecoveryState::Aborting { .. }) = inner.recovery.get_mut(&b.name) {
                        *state = RecoveryState::Aborting { since: now };
                    }
                    continue;
                }
                if grouped && self.in_transition_or_group(&inner, &b.name) {
                    continue;
                }
                let rep = inner.report(&b.name).cloned();
                let missing = inner.misses_of(&b.name) >= self.tuning.miss_limit;
                let recovery = inner.recovery.get(&b.name).copied();
                if recovery.is_none() && (rep.is_none() || missing) {
                    continue;
                }
                let plain_ok = |r: &ModeReport| r.mode == "tp1" && OK_STATES.contains(&r.state.as_str());
                if rep.as_ref().is_some_and(|r| !missing && !r.quarantined && plain_ok(r)) {
                    to_finish.push(b.name.clone());
                    continue;
                }
                let since = match recovery {
                    Some(RecoveryState::Aborting { since }) => since,
                    Some(RecoveryState::Needed) | None => now,
                };
                if recovery.is_some() {
                    inner.recovery.insert(b.name.clone(), RecoveryState::Aborting { since });
                    if rep.as_ref().is_some_and(|r| r.quarantined) {
                        to_restart.push((b.clone(), "quarantined"));
                    } else if now - since >= self.tuning.abort_silent_s {
                        to_restart.push((b.clone(), "no tp1 report after abort"));
                    }
                }
                if let Some(r) = rep.as_ref().filter(|r| r.n > 0 && !missing) {
                    // A member already back in TP1 has nothing left to abort: only a restart clears it.
                    if grouped && plain_ok(r) {
                        inner.recovery.insert(b.name.clone(), RecoveryState::Aborting { since });
                    } else {
                        to_resend.push((b.clone(), r.n));
                    }
                }
            }
        }

        for name in to_finish {
            self.finish_recovery(&name);
        }
        for (b, reason) in to_restart {
            self.order_restart(&b, reason, layout_n);
        }
        self.abort_each(to_resend).await;
    }

    /// Check the boxes one formation would touch: every backend, or only `group`'s members.
    async fn preflight(&self, group: Option<&SwitchGroup>) -> Result<(), (String, Value)> {
        self.poll_targets(group).await;
        let inner = self.lock();
        self.fit_to_form(&inner, group, true)
    }

    /// Whether the targets could form `group` on their latest reports: floor, support,
    /// `build_id` consistency, memory and clock skew. `verified_tp1` adds the check that each one
    /// is open TP1 now; without it the same test runs while the targets still serve another layout.
    fn fit_to_form(
        &self,
        inner: &SwitchInner,
        group: Option<&SwitchGroup>,
        verified_tp1: bool,
    ) -> Result<(), (String, Value)> {
        let targets = self.targets(group);
        let refuse = |reason: &str| Err((reason.to_string(), json!({})));
        let floor_mib = match self.width_floor_mib(group.map_or(4, |g| g.size())) {
            Ok(v) if v > 0 => v,
            _ => return refuse("memory"),
        };
        if targets.iter().any(|b| inner.support(&b.name) != Support::Supported) {
            return refuse("unsupported");
        }
        if verified_tp1
            && targets.iter().any(|b| !inner.polled(&b.name) || !self.box_open(inner, b))
        {
            return refuse("state");
        }
        if targets.iter().any(|b| {
            inner
                .report(&b.name)
                .and_then(|r| r.room_mib)
                .is_none_or(|room| room < floor_mib)
        }) {
            return refuse("memory");
        }
        let mut first_build: Option<Option<&str>> = None;
        let mut builds_map = serde_json::Map::new();
        let mut build_mismatch = false;
        for b in &targets {
            let bid = inner
                .report(&b.name)
                .and_then(|r| r.build_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            builds_map.insert(self.box_of(b), json!(bid));
            if *first_build.get_or_insert(bid) != bid {
                build_mismatch = true;
            }
        }
        if build_mismatch {
            return Err(("mixed_build".to_string(), json!({"builds": builds_map})));
        }
        let mut offsets_map = serde_json::Map::new();
        let mut vals = Vec::with_capacity(targets.len());
        for b in &targets {
            let off = inner.offset_ms(&b.name);
            offsets_map.insert(self.box_of(b), json!(off));
            let Some(v) = off else {
                return Err(("skew".to_string(), json!({"offsets_ms": offsets_map})));
            };
            vals.push(v);
        }
        let min_o = vals.iter().copied().fold(f64::INFINITY, f64::min);
        let max_o = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let unreachable = group.is_some() && !vals.iter().all(|offset| self.deadline_reaches(*offset));
        if max_o - min_o > self.tuning.skew_ms || unreachable {
            return Err(("skew".to_string(), json!({"offsets_ms": offsets_map})));
        }
        if group.is_some() {
            let boxes: Vec<String> = targets.iter().map(|b| self.box_of(b)).collect();
            if let Some(missing) = self.rdma_topology.missing_mesh_pairs(&boxes) {
                return Err(("rdma_mesh".to_string(), json!({"missing_pairs": missing})));
            }
        }
        Ok(())
    }

    /// The formation deadline is stamped on this router's clock and judged on each member's
    /// own. A member too far ahead sees it as nearly or already past; one too far behind
    /// sees it beyond the horizon it accepts. Members that agree with each other can still
    /// all be off against the router.
    fn deadline_reaches(&self, offset_ms: f64) -> bool {
        let deadline_ms = self.tuning.formation_deadline_ms as f64;
        offset_ms <= deadline_ms / 2.0 && offset_ms >= deadline_ms - WIRE_DEADLINE_HORIZON_MS
    }

    /// Atomically validate generation + operator pin and commit TP4 layout under one `inner` lock.
    fn commit_tp4_if_allowed(&self, n: u64, start_gen: u64) -> Result<(), &'static str> {
        {
            let mut inner = self.lock();
            if inner.pinned_to_tp1() {
                return Err("superseded:manual");
            }
            if inner.generation > start_gen.saturating_add(1) || !matches!(inner.layout, Layout::Tp1 { .. }) {
                return Err("generation_changed");
            }
            inner.layout = Layout::Tp4 {
                n,
                drain: DrainState::Ready,
            };
            inner.generation = inner.generation.saturating_add(1);
            inner.switches_up = inner.switches_up.saturating_add(1);
        }
        self.host.invalidate_prompt_credits(&self.followers());
        self.release_waiters();
        Ok(())
    }

    /// Execute one TP1 -> TP4 step-up attempt (retries once on `"stale"`).
    pub async fn run_up(&self, retry: bool) -> String {
        if self.layout_mode_n().0 != "tp1" {
            return "skipped:mode".to_string();
        }
        let mut out = self.up_once().await;
        if out == "stale" && retry {
            out = self.up_once().await;
        }
        if out == "stale" {
            "failed:stale".to_string()
        } else {
            out
        }
    }

    async fn up_once(&self) -> String {
        if self.backends.is_empty() {
            return "skipped:empty".to_string();
        }
        if let Err((reason, extra)) = self.preflight(None).await {
            {
                let mut inner = self.lock();
                inner.skipped_count = inner.skipped_count.saturating_add(1);
            }
            self.emit("switch_skipped", json!({"reason": reason, "extra": extra}));
            return format!("skipped:{reason}");
        }

        let Some(leader) = self.leader_or_first() else {
            return "skipped:empty".to_string();
        };
        let pre = self.host.preimport(&leader, self.tuning.preimport_s).await;

        if self.lock().pinned_to_tp1() {
            return "superseded:manual".to_string();
        }

        if !self.admission.begin_hold_if_idle(self.host.total_inflight()) {
            return "busy".to_string();
        }

        let transition = TransitionGuard::new(self, Some(Phase::Up));
        let t0 = unix_now_s();
        let (n, start_gen) = {
            let inner = self.lock();
            (inner.next_n(), inner.generation)
        };

        if !self.write_switch_n(n) {
            drop(transition);
            self.finish_record(n, "tp1", "tp4", "policy", "switch_n", t0, None, json!({}), Some(pre), None);
            self.record_failure("switch_n");
            return "failed:switch_n".to_string();
        }
        self.lock().last_attempt = n;

        // Carbon finding #4: quiesce persistent RDMA QPs AFTER begin_hold_if_idle and BEFORE drain/form.
        self.quiesce_rdma_all().await;

        let mut t1 = None;
        let mut per_box = serde_json::Map::new();
        let cancelled_before_form = self.lock().pinned_to_tp1();
        let formed = if cancelled_before_form {
            Err("superseded:manual".to_string())
        } else {
            self.form_group(n, None, None, &mut t1, &mut per_box).await
        };
        let formed = formed.and_then(|_| {
            self.commit_tp4_if_allowed(n, start_gen).map_err(String::from)
        });
        let why = formed.err().unwrap_or_else(|| "ok".to_string());

        if why != "ok" {
            self.host.invalidate_prompt_credits(&self.names());
            self.abort_boxes(&self.backends, n, false).await;
            self.poll_all().await;
        }

        drop(transition);
        self.finish_record(n, "tp1", "tp4", "policy", &why, t0, t1, per_box.into(), Some(pre), None);

        if why == "ok" || why == "stale" || why == "superseded:manual" {
            why
        } else {
            self.record_failure(&why);
            format!("failed:{why}")
        }
    }

    fn leader_or_first(&self) -> Option<BackendSpec> {
        self.backends
            .iter()
            .find(|b| b.name == self.leader_name)
            .or_else(|| self.backends.first())
            .cloned()
    }

    /// Drain, form and verify attempt `n`: all backends as TP4, or `group`'s members when given.
    /// With a `budget`, the drain takes only the time the hold has to spare ahead of the
    /// formation, and a formation that no longer fits is not sent. `t1` is set once the
    /// formation starts and `per_box` collects each box's leg timings.
    async fn form_group(
        &self,
        n: u64,
        group: Option<&SwitchGroup>,
        budget: Option<&HoldBudget>,
        t1: &mut Option<f64>,
        per_box: &mut serde_json::Map<String, Value>,
    ) -> Result<Option<FormedTopology>, String> {
        let targets = self.targets(group);
        let verb = if group.is_some() { "form" } else { "tp4" };
        let need = self.formation_need();
        let spare = |want: Duration| budget.map_or(want, |b| want.min(b.spare(need)));
        let drain_timeout = spare(Duration::from_secs_f64((self.tuning.drain_s + 0.5).max(0.2)));
        if budget.is_some() && drain_timeout < DRAIN_RESPONSE_MARGIN {
            return Err(DEFERRED_BUDGET.to_string());
        }
        let drain_window = spare(Duration::from_secs_f64(self.tuning.drain_s.max(0.0)))
            .min(drain_timeout.saturating_sub(DRAIN_RESPONSE_MARGIN));
        let window_ms = drain_window.as_millis() as u64;
        let wait_ms = window_ms.min(1000);
        // A grouped drain is bounded by `wait_ms` on the box's own monotonic clock. The model
        // server checks any wall deadline it is sent against its clock before it drains, and
        // a deadline as short as the wait window fails that check under ordinary clock skew.
        let drain_payload = match group {
            Some(_) => json!({"n": n, "wait_ms": wait_ms}),
            None => {
                let deadline_ms = (unix_now_s() * 1000.0) as u64 + window_ms.max(1);
                json!({"n": n, "deadline_ms": deadline_ms, "wait_ms": wait_ms})
            }
        };

        let drain_futs = targets.iter().map(|b| {
            let payload = drain_payload.clone();
            async move {
                let t = Instant::now();
                let (st, obj) = self.command(b, "drain", Some(payload), drain_timeout).await;
                (b.name.clone(), st, obj, elapsed_ms(t))
            }
        });
        let mut bad = Vec::new();
        for (name, st, obj, ms) in join_all(drain_futs).await {
            per_box.insert(name.clone(), json!({"drain_ms": ms}));
            let newer = obj
                .as_ref()
                .filter(|v| st == 409 && v.get("reason").and_then(|r| r.as_str()) == Some("stale"))
                .and_then(|v| v.get("high_water").and_then(|h| h.as_u64()))
                .filter(|&hw| hw >= n);
            if let Some(hw) = newer {
                let mut inner = self.lock();
                inner.max_seen = inner.max_seen.max(hw);
                return Err("stale".to_string());
            }
            if !(st == 200 && obj.as_ref().is_some_and(drained_clean)) {
                bad.push(name);
            }
        }
        if !bad.is_empty() {
            bad.sort();
            return Err(format!("drain:{}", bad.join(",")));
        }

        if budget.is_some_and(|b| b.left() < need) {
            return Err(DEFERRED_BUDGET.to_string());
        }

        let started = unix_now_s();
        *t1 = Some(started);
        let form_dur = Duration::from_millis(self.tuning.formation_deadline_ms);
        let mono_deadline = Instant::now() + form_dur;
        let epoch_ms = (started * 1000.0).round() as u64 + self.tuning.formation_deadline_ms;
        let poll_deadline = mono_deadline + Duration::from_secs_f64(FORMATION_POLL_GRACE_S);

        let left = || {
            mono_deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1))
        };

        let leader_name = group.map_or(self.leader_name.as_str(), |g| g.leader());
        let Some(leader) = targets
            .iter()
            .find(|b| b.name == leader_name)
            .or_else(|| targets.first())
        else {
            return Err("empty".to_string());
        };
        let formed_topology = group.map(|g| {
            let boxes: Vec<String> = g.members.iter().map(|m| self.box_name(m)).collect();
            let snap = self.rdma_topology.snapshot();
            FormedTopology::from_snapshot(snap, boxes)
        });
        let payload_for = |rank: usize| match (group, formed_topology.as_ref()) {
            (Some(g), Some(ft)) => self.form_payload(g, n, rank, epoch_ms, &ft.snapshot),
            _ => json!({"n": n, "deadline_ms": epoch_ms}),
        };
        let mut timed = |name: &str, key: String, ms: f64| {
            if let Some(entry) = per_box.get_mut(name).and_then(|v| v.as_object_mut()) {
                entry.insert(key, json!(ms));
            }
        };

        let leader_t = Instant::now();
        let (leader_st, _) = self.command(leader, verb, Some(payload_for(0)), left()).await;
        timed(&leader.name, format!("{verb}_ms"), elapsed_ms(leader_t));
        if leader_st != 200 {
            return Err(format!("{verb}:{}:{leader_st}", leader.name));
        }

        let join_timeout = left();
        let join_futs = targets
            .iter()
            .enumerate()
            .filter(|(_, b)| b.name != leader.name)
            .map(|(rank, b)| {
                let payload = payload_for(rank);
                async move {
                    let t = Instant::now();
                    let (st, _) = self.command(b, "join", Some(payload), join_timeout).await;
                    (b.name.clone(), st, elapsed_ms(t))
                }
            });
        let mut failed_joins = Vec::new();
        for (name, st, ms) in join_all(join_futs).await {
            timed(&name, "join_ms".to_string(), ms);
            if st != 200 {
                failed_joins.push(name);
            }
        }
        if !failed_joins.is_empty() {
            failed_joins.sort();
            return Err(format!("join:{}", failed_joins.join(",")));
        }

        // Await formed across all backends (verifying roles, non-quarantined, and fresh polls).
        loop {
            if self.poll_targets_before(group, budget.map(|_| poll_deadline)).await {
                let inner = self.lock();
                let fault = match group {
                    Some(g) => self.fresh_group_fault(&inner, g, n),
                    None => self.tp4_fault_inner(&inner, n),
                };
                if fault.is_none() {
                    return Ok(formed_topology);
                }
            }
            if Instant::now() >= poll_deadline {
                return Err("formation_deadline".to_string());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Step down from TP4 to TP1, extending admission waiters during active down drain.
    pub async fn run_down(&self, reason: &str) -> String {
        if self.layout_mode_n().0 != "tp4" {
            return "skipped:mode".to_string();
        }
        let held = self.hold_for_down(reason);
        if held != "ok" {
            return held.to_string();
        }

        let transition = TransitionGuard::new(self, Some(Phase::Down));
        let t0 = unix_now_s();
        let n = self.layout_mode_n().1;
        let Some(leader) = self.leader_or_first() else {
            return "skipped:empty".to_string();
        };
        let record = |why: &str| {
            self.finish_record(n, "tp4", "tp1", reason, why, t0, Some(t0), json!({}), None, None);
        };

        let down = Duration::from_secs_f64(self.tuning.down_s.max(0.1));
        let (status, _) = self.command(&leader, "tp1", Some(json!({"n": n})), down).await;
        if status != 200 {
            self.drop_to_tp1(false);
            self.abort_boxes(&self.backends, n, true).await;
            drop(transition);
            record(&format!("tp1_refused:{status}"));
            self.record_failure("tp1 refused");
            return format!("failed:tp1:{status}");
        }

        let missing = self.await_released_of(None, n, None).await;
        for name in &missing {
            if let Some(b) = self.backends.iter().find(|b| &b.name == name) {
                self.host.mark_backend_down(&b.name);
                let _ = self
                    .command(b, "abort", Some(json!({"n": n})), STRAGGLER_ABORT_TIMEOUT)
                    .await;
                self.order_restart(b, &format!("no released {n} report"), n);
            }
        }
        let preserve_leader = !missing.iter().any(|m| m == &leader.name);
        self.drop_to_tp1(preserve_leader);
        drop(transition);

        if missing.is_empty() {
            {
                let mut inner = self.lock();
                inner.switches_down = inner.switches_down.saturating_add(1);
            }
            record("ok");
            "ok".to_string()
        } else {
            self.record_failure("release");
            record(&format!("release:{}", missing.join(",")));
            format!("partial:{}", missing.join(","))
        }
    }

    /// `"ok"` once the cluster is idle and held; otherwise why the step-down waits.
    fn hold_for_down(&self, reason: &str) -> &'static str {
        let now = (self.clock)();
        let drain = self.lock().drain();
        let DrainState::Draining { since } = drain else {
            if self.admission.begin_hold_if_idle(self.host.total_inflight()) {
                return "ok";
            }
            if matches!(drain, DrainState::Cooldown { until } if now < until) {
                return "busy";
            }
            self.admission.begin_down_drain();
            self.lock().set_drain(DrainState::Draining { since: now });
            self.emit("down_drain", json!({"phase": "start", "reason": reason}));
            return "draining";
        };
        if self.host.total_inflight() == 0 {
            self.lock().set_drain(DrainState::Ready);
            self.log_down_drain_end("idle", Some(reason), now - since);
            return "ok";
        }
        if now - since < self.config.down_drain_s {
            return "draining";
        }
        self.release_drain("timeout", Some(reason), self.config.calm_s);
        "drain_timeout"
    }

    fn log_down_drain_end(&self, outcome: &str, reason: Option<&str>, seconds: f64) {
        self.emit(
            "down_drain",
            json!({"phase": "end", "outcome": outcome, "reason": reason, "ms": round_ms(seconds)}),
        );
    }

    fn release_drain(&self, outcome: &str, reason: Option<&str>, retry_after: f64) {
        let now = (self.clock)();
        let since = {
            let mut inner = self.lock();
            let DrainState::Draining { since } = inner.drain() else {
                return;
            };
            inner.set_drain(DrainState::Cooldown {
                until: now + retry_after,
            });
            since
        };
        self.log_down_drain_end(outcome, reason, now - since);
        self.admission.release_all();
    }

    /// Names that have not reported a verified TP1 release of attempt `n` within `down_s`.
    async fn await_released_of(
        &self,
        group: Option<&SwitchGroup>,
        n: u64,
        budget: Option<&HoldBudget>,
    ) -> Vec<String> {
        let targets = self.targets(group);
        let own_deadline = Instant::now() + Duration::from_secs_f64(self.tuning.down_s.max(0.1));
        let deadline = budget.map_or(own_deadline, |b| own_deadline.min(b.work_until()));
        let mut any_poll_finished = false;
        loop {
            let polled_all = self.poll_targets_before(group, budget.map(|_| deadline)).await;
            any_poll_finished |= polled_all;
            let missing: Vec<String> = {
                let inner = self.lock();
                targets
                    .iter()
                    .filter(|b| {
                        !inner.report(&b.name).is_some_and(|r| {
                            let plain_tp1 = group.is_none() || (r.group.is_none() && r.role == "none");
                            inner.polled(&b.name)
                                && plain_tp1
                                && !r.quarantined
                                && r.mode == "tp1"
                                && (r.state == "released" || r.state == "aborted")
                                && r.n >= n
                        })
                    })
                    .map(|b| b.name.clone())
                    .collect()
            };
            if (polled_all && missing.is_empty()) || Instant::now() >= deadline {
                if (!any_poll_finished) || (!polled_all && missing.is_empty()) {
                    return targets.iter().map(|b| b.name.clone()).collect();
                }
                return missing;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Log one finished transition; `why` is `"ok"` on success.
    #[allow(clippy::too_many_arguments)]
    fn finish_record(
        &self,
        n: u64,
        src: &str,
        dst: &str,
        reason: &str,
        why: &str,
        t0: f64,
        t1: Option<f64>,
        per_box: Value,
        pre: Option<Value>,
        group: Option<&str>,
    ) {
        let t3 = unix_now_s();
        let t1_t3_ms = t1.map(|s| round_dp((t3 - s) * 1000.0, 1));
        let mut rec = json!({
            "ts": unix_now_s(),
            "event": "switch",
            "N": n,
            "from": src,
            "to": dst,
            "reason": reason,
            "outcome": why,
            "t0": round_dp(t0, 3),
            "t1": t1.map(|v| round_dp(v, 3)),
            "t3": round_dp(t3, 3),
            "t1_t3_ms": t1_t3_ms,
            "per_box_ms": per_box,
        });
        if let Some(p) = pre {
            rec["preimport"] = p;
        }
        if let Some(g) = group {
            rec["group"] = json!(g);
        }
        if why != "ok" {
            rec["level"] = json!("warn");
        }
        let hist_entry = json!({
            "N": n,
            "from": src,
            "to": dst,
            "reason": reason,
            "outcome": why,
            "t0": rec["t0"],
            "t3": rec["t3"],
            "t1_t3_ms": t1_t3_ms,
        });
        {
            let mut inner = self.lock();
            if inner.history.len() >= 10 {
                inner.history.pop_front();
            }
            inner.history.push_back(hist_entry);
        }
        self.host.log_event(rec);
        if why != "ok" {
            self.emit("switch_failed", json!({"level": "warn", "N": n, "reason": why}));
        }
    }

    fn sync_pin_state(&self) {
        if pin_on_disk(&self.layout_dir) {
            self.set_pin(PinState::Persisted);
        } else {
            let mut inner = self.lock();
            if inner.pin == PinState::Persisted {
                inner.pin = PinState::Unpinned;
                inner.failures.clear();
                inner.backoff_until = 0.0;
            }
        }
    }

    async fn policy(&self) {
        self.sync_pin_state();

        let prompt_reason = self.admission.active_prompt_reason();
        let mode = self.layout_mode_n().0;
        let switch_on = self.switch_on();
        let any_bd = self.any_borrowed_or_drained();

        if mode == "tp4" {
            let peak = self.host.take_generation_peak();
            let (concurrent, pinned_tp1) = {
                let mut inner = self.lock();
                inner.epoch.applied = inner.epoch.current;
                let concurrent = match &mut inner.control {
                    ControlMode::Auto { concurrent, .. } => {
                        *concurrent |= peak >= 2;
                        *concurrent
                    }
                    ControlMode::Manual { .. } => false,
                };
                (concurrent, inner.pinned_to_tp1())
            };
            let reason = self
                .down_reason(prompt_reason.as_deref(), switch_on, any_bd, concurrent)
                .or_else(|| pinned_tp1.then(|| "manual".to_string()));
            let Some(reason) = reason else {
                self.release_drain("cleared", None, 0.0);
                return;
            };
            let res = self.run_down(&reason).await;
            if res == "ok" && concurrent {
                let calm_until = (self.clock)() + self.config.calm_s;
                let mut inner = self.lock();
                inner.calm_until = calm_until;
            }
            return;
        }

        let total_inflight = self.host.total_inflight();
        let now = (self.clock)();
        let ready = {
            let mut inner = self.lock();
            let epoch_changed = inner.epoch.applied != inner.epoch.current;
            inner.epoch.applied = inner.epoch.current;
            let blocked = self
                .up_blocker(&inner, total_inflight, switch_on, any_bd)
                .is_some();
            match &mut inner.control {
                ControlMode::Manual { .. } => !blocked,
                ControlMode::Auto { concurrent, idle_since, .. } => {
                    *concurrent = false;
                    if blocked || epoch_changed {
                        *idle_since = None;
                        !blocked
                    } else if now - *idle_since.get_or_insert(now) < self.config.up_stable_s {
                        false
                    } else {
                        *idle_since = None;
                        true
                    }
                }
            }
        };
        if ready {
            let _ = self.run_up(true).await;
        }
    }

    /// Execute one controller tick (`poll_all -> adopt -> tp4_fault -> chase -> fence -> policy`).
    pub async fn tick(&self) {
        let _guard = self.tick_lock.lock().await;
        self.poll_all().await;
        if self.grouped() {
            return self.tick_groups().await;
        }
        self.adopt();
        if !self.is_adopted() {
            return;
        }
        if self.layout_mode_n().0 == "tp4" {
            if let Some(reason) = self.tp4_fault() {
                self.fall_mixed(&reason).await;
            }
        }
        self.chase().await;
        self.fence().await;
        self.policy().await;
    }

    /// Wait for admission through the controller's `AdmissionQueue`, accounting prompt waiters.
    pub async fn wait_admission(
        &self,
        prompt_reason: Option<String>,
        mut cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        struct PromptWaiterGuard<'a>(&'a SwitchController);
        impl Drop for PromptWaiterGuard<'_> {
            fn drop(&mut self) {
                let mut inner = self.0.lock();
                inner.prompt_waiters = inner.prompt_waiters.saturating_sub(1);
            }
        }

        let mut total_held_ms: u64 = 0;
        let mut saw_tp1_wait = false;

        loop {
            let mut effective_reason = None;
            let mut _guard = None;
            if prompt_reason.is_some() {
                {
                    let mut inner = self.lock();
                    if self.mode_label(&inner) == "tp4" {
                        inner.prompt_waiters = inner.prompt_waiters.saturating_add(1);
                        _guard = Some(PromptWaiterGuard(self));
                    }
                }
                if _guard.is_some() {
                    effective_reason = prompt_reason.clone();
                } else {
                    self.stay_tp1();
                }
            }

            let waiting_for_tp1_prompt = effective_reason.is_some();
            let ms = self
                .admission
                .wait_with_prompt_while(
                    ReqKind::Switch,
                    effective_reason,
                    &mut cancel_rx,
                    || {
                        self.admission.hold_active()
                            || (!self.is_adopted() && !self.any_admitted_healthy())
                            || (waiting_for_tp1_prompt && self.layout_mode_n().0 == "tp4")
                    },
                )
                .await?;
            total_held_ms = total_held_ms.saturating_add(ms);

            // If a TP1-only request waited on a TP1->TP4 step-up hold and woke up in TP4,
            // re-enter once as a TP4 prompt waiter so it triggers step-down instead of landing on TP4.
            if !waiting_for_tp1_prompt
                && prompt_reason.is_some()
                && !saw_tp1_wait
                && self.layout_mode_n().0 == "tp4"
            {
                saw_tp1_wait = true;
                continue;
            }
            return Ok(total_held_ms);
        }
    }

    /// Wait in Tier-3 recovery hold (`ReqKind::Recovery`) until a backend opens, client disconnects, or `recover_hold_s` expires.
    pub async fn wait_recovery(
        &self,
        mut cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        if !self.recovery_possible() {
            return Err("no_recovery".to_string());
        }
        if self.any_admitted_healthy() {
            return Ok(0);
        }
        self.admission
            .wait_with_prompt_while(ReqKind::Recovery, None, &mut cancel_rx, || {
                !self.any_admitted_healthy()
            })
            .await
    }

    /// Structured status snapshot `{mode, N, state, leader, up_blocker, boxes, switches_up, switches_down, aborts, backoff_until, calm_until}`.
    pub fn stats(&self) -> Value {
        let mut stats = self.base_stats();
        if self.grouped() {
            self.add_group_stats(&mut stats);
        }
        stats
    }

    /// The transition in progress, read from what holds it.
    fn state_label(inner: &SwitchInner) -> &'static str {
        match inner.phase {
            Some(Phase::Up) => "up",
            Some(Phase::Down) => "down",
            None => groups::reservation_state(inner),
        }
    }

    fn base_stats(&self) -> Value {
        let total_inflight = self.host.total_inflight();
        let any_bd = self.any_borrowed_or_drained();
        let now = (self.clock)();
        let inner = self.lock();
        let switch_on = self.switch_on_with_inner(&inner);
        let blocker = self.up_blocker(&inner, total_inflight, switch_on, any_bd);

        let mut boxes = serde_json::Map::new();
        for b in &self.backends {
            let box_name = self.box_of(b);
            let rep = inner.report(&b.name);
            let entry = json!({
                "mode": rep.map(|r| r.mode.as_str()),
                "N": rep.map(|r| r.n),
                "hw": rep.map(|r| r.high_water),
                "role": rep.map(|r| r.role.as_str()),
                "state": rep.map(|r| r.state.as_str()),
                "supported": inner.support(&b.name).flag(),
                "poll_ok": inner.polled(&b.name),
                "misses": inner.misses_of(&b.name),
                "offset_ms": inner.offset_ms(&b.name),
                "room_mib": rep.and_then(|r| r.room_mib),
                "quarantined": rep.map(|r| r.quarantined),
                "admitting": rep.map(|r| r.admitting),
                "in_flight": rep.map(|r| r.in_flight),
            });
            boxes.insert(box_name, entry);
        }

        let pending = |until: f64| (now < until).then_some(until);
        let backoff = pending(inner.backoff_until);
        let calm = pending(inner.calm_until);
        let (mode, n) = self.mode_n(&inner);
        json!({
            "mode": mode,
            "manual_mode": Self::manual_mode_label(inner.control.pinned()),
            "available_modes": self.supported_modes(),
            "N": n,
            "state": Self::state_label(&inner),
            "leader": self.leader_name,
            "up_blocker": blocker.map(Blocker::as_str),
            "boxes": boxes,
            "switches_up": inner.switches_up,
            "switches_down": inner.switches_down,
            "aborts": inner.aborts,
            "backoff_until": backoff,
            "calm_until": calm,
            "on": switch_on,
            "failed": inner.failed_count,
            "skipped": inner.skipped_count,
            "mixed_falls": inner.mixed_falls,
            "restarts_ordered": inner.restarts_ordered,
            "history": inner.history.iter().cloned().collect::<Vec<_>>(),
        })
    }

    /// Background poll loop until `shutdown` resolves.
    pub async fn run_until(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let interval = Duration::from_secs_f64(self.tuning.poll_s.max(0.05));
        if !self.is_adopted() && !*shutdown.borrow() {
            self.tick().await;
        }
        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {
                    self.tick().await;
                }
                _ = self.policy_wake.notified() => {
                    self.tick().await;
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

fn read_all_borrows(layout_dir: &Path) -> HashSet<String> {
    let mut out = HashSet::new();
    let Ok(entries) = std::fs::read_dir(layout_dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let fname = entry.file_name();
        let name = fname.to_string_lossy();
        if !name.starts_with("borrow.") || name.ends_with(".lock") || name.contains(".tmp") {
            continue;
        }
        let Ok(content) = std::fs::read_to_string(entry.path()) else {
            continue;
        };
        let groups: Vec<String> = content
            .lines()
            .filter_map(|line| line.trim().strip_prefix("groups="))
            .flat_map(|rest| rest.split([' ', ',']))
            .map(str::trim)
            .filter(|g| !g.is_empty())
            .map(String::from)
            .collect();
        if groups.is_empty() {
            let suffix = name.strip_prefix("borrow.").filter(|s| !s.is_empty());
            out.extend(suffix.map(String::from));
        } else {
            out.extend(groups);
        }
    }
    out
}

/// First configured `members[name]` box, else `b.box_name`, else the backend name.
pub(crate) fn box_of(members: &BTreeMap<String, Vec<String>>, b: &BackendSpec) -> String {
    members
        .get(&b.name)
        .and_then(|boxes| boxes.first())
        .filter(|first| !first.is_empty())
        .cloned()
        .unwrap_or_else(|| {
            let own = if b.box_name.is_empty() { &b.name } else { &b.box_name };
            own.clone()
        })
}

/// Order a restart of `box_name` unless one is already pending; `true` when newly written.
pub(crate) fn write_restart_marker(
    layout_dir: &Path,
    box_name: &str,
    reason: &str,
    n: u64,
    log: impl FnOnce(Value),
) -> bool {
    let path = layout_dir.join(format!("restart.{box_name}"));
    let content = format!("ts={}\nn={n}\nreason={reason}\n", unix_now_s() as u64);
    match atomic_write_if_absent(&path, content.as_bytes()) {
        Ok(true) => {
            log(json!({"ts": unix_now_s(), "event": "restart_ordered", "box": box_name, "reason": reason, "N": n}));
            true
        }
        Ok(false) => false,
        Err(e) => {
            log(json!({"ts": unix_now_s(), "event": "restart_order_failed", "box": box_name, "error": e.to_string()}));
            false
        }
    }
}

fn round_ms(seconds: f64) -> u64 {
    (seconds.max(0.0) * 1000.0) as u64
}

/// Milliseconds since `start`, to 0.1 ms.
fn elapsed_ms(start: Instant) -> f64 {
    round_dp(start.elapsed().as_secs_f64() * 1000.0, 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::AtomicU64;
    use tempfile::TempDir;

    struct BoxState {
        mode: String,
        n: u64,
        hw: u64,
        state: String,
        role: String,
        quarantined: bool,
        admitting: bool,
        room_mib: u64,
        fail_cmd: Option<String>,
        quiesce_supported: bool,
    }

    impl BoxState {
        fn new() -> Self {
            Self {
                mode: "tp1".to_string(),
                n: 0,
                hw: 0,
                state: "idle".to_string(),
                role: "none".to_string(),
                quarantined: false,
                admitting: true,
                room_mib: 32768,
                fail_cmd: None,
                quiesce_supported: true,
            }
        }

        fn report(&self, peers: u64) -> Value {
            json!({
                "mode": self.mode,
                "n": self.n,
                "high_water": self.hw,
                "state": self.state,
                "role": self.role,
                "peers": peers,
                "progress": null,
                "quarantined": self.quarantined,
                "admitting": self.admitting,
                "in_flight": 0,
                "stalled_ms": 0,
                "failure": "none",
                "failure_rank": null,
                "clock_ms": (unix_now_s() * 1000.0) as i64,
                "room_mib": self.room_mib,
                "build_id": "test-build",
                "cache_rdma": true,
            })
        }
    }

    type RecordedCall = (String, String, String, Option<String>);

    struct MockInternal {
        layout_dir: PathBuf,
        boxes: Mutex<HashMap<String, BoxState>>,
        calls: Mutex<Vec<RecordedCall>>,
    }

    impl MockInternal {
        fn new(layout_dir: &Path, names: &[&str]) -> Self {
            let mut m = HashMap::new();
            for n in names {
                m.insert((*n).to_string(), BoxState::new());
            }
            Self {
                layout_dir: layout_dir.to_path_buf(),
                boxes: Mutex::new(m),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<RecordedCall> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl InternalApi for MockInternal {
        fn current_key(&self) -> Option<String> {
            Some("k".to_string())
        }

        async fn call(
            &self,
            backend: &BackendSpec,
            method: &str,
            path: &str,
            payload: Option<&Value>,
            _timeout: Duration,
        ) -> (u16, Option<Value>, Option<String>) {
            let switch_n_on_disk = std::fs::read_to_string(self.layout_dir.join("switch.n"))
                .ok()
                .map(|s| s.trim().to_string());
            self.calls.lock().unwrap().push((
                backend.name.clone(),
                method.to_string(),
                path.to_string(),
                switch_n_on_disk,
            ));

            let mut boxes = self.boxes.lock().unwrap();
            let b = boxes.get_mut(&backend.name).unwrap();

            if path == "/v1/internal/mode" {
                let peers = if b.mode == "tp4" { 3 } else { 0 };
                return (200, Some(b.report(peers)), None);
            }
            if path == "/v1/cache/rdma/quiesce" {
                if b.quiesce_supported {
                    return (200, Some(json!({"ok": true})), None);
                } else {
                    return (404, Some(json!({"error": "not found"})), None);
                }
            }

            let cmd = path.rsplit('/').next().unwrap_or("");
            if b.fail_cmd.as_deref() == Some(cmd) {
                return (500, Some(json!({"ok": false})), None);
            }
            let arg_n = payload.and_then(|p| p.get("n")).and_then(|v| v.as_u64()).unwrap_or(0);
            match cmd {
                "drain" => {
                    b.n = arg_n;
                    b.hw = b.hw.max(arg_n);
                    b.state = "draining".to_string();
                    let mut rep = b.report(0);
                    rep.as_object_mut().unwrap().insert("drained".to_string(), json!(true));
                    (200, Some(rep), None)
                }
                "tp4" | "join" => {
                    b.mode = "tp4".to_string();
                    b.state = "formed".to_string();
                    b.role = if cmd == "tp4" { "leader" } else { "follower" }.to_string();
                    (200, Some(b.report(3)), None)
                }
                "tp1" => {
                    drop(boxes);
                    let mut boxes = self.boxes.lock().unwrap();
                    for bx in boxes.values_mut() {
                        bx.mode = "tp1".to_string();
                        bx.state = "released".to_string();
                        bx.role = "none".to_string();
                    }
                    let b = boxes.get("S1").unwrap();
                    (200, Some(b.report(0)), None)
                }
                "abort" => {
                    b.mode = "tp1".to_string();
                    b.state = "aborted".to_string();
                    b.role = "none".to_string();
                    b.hw = b.hw.max(arg_n);
                    (200, Some(b.report(0)), None)
                }
                _ => (404, None, None),
            }
        }
    }

    struct TestHost {
        inflight: AtomicU64,
        gen_peak: AtomicU64,
        down: Mutex<HashSet<String>>,
        sleeping: Mutex<HashSet<String>>,
        events: Mutex<Vec<Value>>,
    }

    impl TestHost {
        fn new() -> Self {
            Self {
                inflight: AtomicU64::new(0),
                gen_peak: AtomicU64::new(0),
                down: Mutex::new(HashSet::new()),
                sleeping: Mutex::new(HashSet::new()),
                events: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl SwitchHost for TestHost {
        fn total_inflight(&self) -> u64 {
            self.inflight.load(Ordering::Relaxed)
        }
        fn take_generation_peak(&self) -> u64 {
            self.gen_peak.swap(0, Ordering::Relaxed)
        }
        fn is_sleeping(&self, backend_name: &str) -> bool {
            self.sleeping.lock().unwrap().contains(backend_name)
        }
        fn is_backend_down(&self, backend_name: &str) -> bool {
            self.down.lock().unwrap().contains(backend_name)
        }
        fn mark_backend_down(&self, backend_name: &str) {
            self.down.lock().unwrap().insert(backend_name.to_string());
        }
        fn log_event(&self, event: Value) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn make_backends() -> Vec<BackendSpec> {
        ["S1", "S2", "S3", "S4"]
            .iter()
            .enumerate()
            .map(|(i, n)| BackendSpec {
                name: (*n).to_string(),
                url: format!("http://127.0.0.1:{}", 11300 + i),
                scheme: "http".to_string(),
                host: "127.0.0.1".to_string(),
                port: 11300 + i as u16,
                box_name: format!("studio{}", i + 1),
                mem_total_gb: Some(512.0),
                chip: None,
                cpu_cores: None,
                gpu_cores: None,
            })
            .collect()
    }

    fn make_cfg() -> SwitcherConfig {
        SwitcherConfig {
            enabled: true,
            leader: Some("S1".to_string()),
            up_stable_s: 0.0,
            calm_s: 120.0,
            prompt_calm_s: 15.0,
            backoff_s: 120.0,
            hold_max_s: 4.5,
            down_drain_s: 60.0,
            recover_hold_s: 120.0,
            recover_hold_max: 32,
            tp4_floor_mib: 16384,
            hold_s: 30.0,
            tp2_floor_mib: 16384,
            min_group_size: 1,
            mixed_min_group_size: 1,
            groups: None,
            solver: crate::solver::SolverConfig::default(),
        }
    }

    #[tokio::test]
    async fn tp1_to_tp4_calls_quiesce_before_drain_and_persists_switch_n_0600_before_n() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();

        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let internal_srv = Arc::clone(&internal);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    return;
                };
                let int_ref = Arc::clone(&internal_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("POST /v1/cache/rdma/quiesce ") {
                        int_ref.calls.lock().unwrap().push((
                            "http".to_string(),
                            "POST".to_string(),
                            "/v1/cache/rdma/quiesce".to_string(),
                            None,
                        ));
                    }
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}")
                        .await;
                    let _ = s.shutdown().await;
                });
            }
        });

        let mut backends = make_backends();
        for b in &mut backends {
            b.port = port;
            b.url = format!("http://127.0.0.1:{port}");
        }

        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let clock_now = Arc::new(Mutex::new(1000.0f64));
        let clk_ref = clock_now.clone();
        let clock: Clock = Arc::new(move || *clk_ref.lock().unwrap());

        let ctl = SwitchController::new(
            backends,
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal.clone(),
            admission.clone(),
            host.clone(),
        )
        .with_clock(clock);

        ctl.tick().await;
        srv.abort();

        assert_eq!(ctl.layout_mode_n(), ("tp4".to_string(), 1));
        assert!(ctl.admits("S1"));
        assert!(!ctl.admits("S2"));
        assert!(!admission.hold_active());

        // Verify switch.n exists, has content "1\n", and 0600 mode.
        let switch_n_path = dir.path().join("switch.n");
        assert_eq!(std::fs::read_to_string(&switch_n_path).unwrap(), "1\n");
        let mode = std::fs::metadata(&switch_n_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Verify ordering: quiesce BEFORE drain/tp4/join, and switch.n persisted BEFORE any N command.
        let calls = internal.calls();
        let first_quiesce = calls
            .iter()
            .position(|(_, _, p, _)| p == "/v1/cache/rdma/quiesce")
            .expect("quiesce called");
        let first_drain = calls
            .iter()
            .position(|(_, _, p, _)| p == "/v1/internal/drain")
            .expect("drain called");
        let first_tp4 = calls
            .iter()
            .position(|(_, _, p, _)| p == "/v1/internal/tp4")
            .expect("tp4 called");
        assert!(first_quiesce < first_drain);
        assert!(first_drain < first_tp4);
        for (_, _, p, n_seen) in &calls {
            if matches!(
                p.as_str(),
                "/v1/internal/drain" | "/v1/internal/tp4" | "/v1/internal/join"
            ) {
                assert_eq!(n_seen.as_deref(), Some("1"));
            }
        }

        let stats = ctl.stats();
        assert_eq!(stats["mode"], json!("tp4"));
        assert_eq!(stats["N"], json!(1));
        assert_eq!(stats["switches_up"], json!(1));
        assert_eq!(stats["leader"], json!("S1"));
    }

    #[tokio::test]
    async fn tp4_step_down_on_concurrency_borrow_prompt_and_leader_stalled() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let clock_now = Arc::new(Mutex::new(1000.0f64));
        let clk_ref = clock_now.clone();
        let clock: Clock = Arc::new(move || *clk_ref.lock().unwrap());

        let ctl = Arc::new(
            SwitchController::new(
                make_backends(),
                dir.path(),
                make_cfg(),
                BTreeMap::new(),
                internal.clone(),
                admission.clone(),
                host.clone(),
            )
            .with_clock(clock),
        );

        // Step up to TP4
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // 1) Concurrency >= 2 steps down and sets calm_until
        host.gen_peak.store(2, Ordering::Relaxed);
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.current_up_blocker(), Some("calm"));
        assert_eq!(ctl.stats()["switches_down"], json!(1));

        // Advance past calm_s -> steps back up to TP4
        *clock_now.lock().unwrap() += 125.0;
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // 2) Borrow/drain steps down
        std::fs::write(dir.path().join("drain.S2"), "").unwrap();
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.current_up_blocker(), Some("box"));
        std::fs::remove_file(dir.path().join("drain.S2")).unwrap();

        // Back up to TP4
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // 3) Prompt limit + prompt waiter steps down
        std::fs::write(dir.path().join("tp4.max_prompt_tokens"), "100\n").unwrap();
        let limit = ctl.prompt_limit();
        assert_eq!(limit, Some(100));
        let reason = ctl.tp1_only_reason(500, limit).unwrap();
        assert_eq!(reason, "prompt_limit:500>100");
        let ctl_wait = ctl.clone();
        let waiter = tokio::spawn(async move { ctl_wait.wait_admission(Some(reason), None).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(ctl.current_up_blocker(), Some("prompt"));
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert!(waiter.await.unwrap().is_ok());
        std::fs::remove_file(dir.path().join("tp4.max_prompt_tokens")).unwrap();

        // Back up to TP4, then 4) leader_stalled steps down + writes restart.studio1
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");
        ctl.leader_stalled_async("progress stalled").await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert!(dir.path().join("restart.studio1").exists());
        assert_eq!(ctl.current_up_blocker(), Some("backoff"));
    }

    #[tokio::test]
    async fn abort_and_backoff_on_formation_failure_and_up_blocker_reasons() {
        let dir = TempDir::new().unwrap();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let clock_now = Arc::new(Mutex::new(1000.0f64));
        let clk_ref = clock_now.clone();
        let clock: Clock = Arc::new(move || *clk_ref.lock().unwrap());

        let ctl = SwitchController::new(
            make_backends(),
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal.clone(),
            admission.clone(),
            host.clone(),
        )
        .with_clock(clock);

        ctl.poll_all().await;
        assert_eq!(ctl.current_up_blocker(), Some("off"));

        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        host.inflight.store(1, Ordering::Relaxed);
        assert_eq!(ctl.current_up_blocker(), Some("busy"));
        host.inflight.store(0, Ordering::Relaxed);
        assert_eq!(ctl.current_up_blocker(), None);

        // Inject join failure on S3 -> aborts and sets backoff_until
        internal.boxes.lock().unwrap().get_mut("S3").unwrap().fail_cmd = Some("join".to_string());
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.current_up_blocker(), Some("backoff"));
        let stats = ctl.stats();
        assert!(stats["aborts"].as_u64().unwrap() >= 4);
        assert!(stats["backoff_until"].is_f64());
        assert!(!admission.hold_active());
    }

    #[tokio::test]
    async fn down_drain_extends_admission_until_idle_and_three_failures_pin_switch() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let clock_now = Arc::new(Mutex::new(1000.0f64));
        let clk_ref = clock_now.clone();
        let clock: Clock = Arc::new(move || *clk_ref.lock().unwrap());

        let ctl = Arc::new(
            SwitchController::new(
                make_backends(),
                dir.path(),
                make_cfg(),
                BTreeMap::new(),
                internal.clone(),
                admission.clone(),
                host.clone(),
            )
            .with_clock(clock),
        );

        // Floor memory check skips when room_mib < tp4.floor_mib
        std::fs::write(dir.path().join("tp4.floor_mib"), "65536\n").unwrap();
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.stats()["skipped"], json!(1));
        std::fs::remove_file(dir.path().join("tp4.floor_mib")).unwrap();

        // Step up to TP4
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // Active inflight triggers down_drain (extending admission waiters), then completes when idle
        host.inflight.store(1, Ordering::Relaxed);
        std::fs::remove_file(dir.path().join("switch.on")).unwrap();
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");
        assert!(admission.down_draining());
        assert!(admission.hold_active());

        // Clear inflight -> completes step-down and releases admission
        host.inflight.store(0, Ordering::Relaxed);
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert!(!admission.hold_active());
        assert!(!admission.down_draining());

        // 3 failures within pin_window_s create switch.pinned (0600) and remove switch.on
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        internal.boxes.lock().unwrap().get_mut("S2").unwrap().fail_cmd = Some("join".to_string());
        for _ in 0..3 {
            *clock_now.lock().unwrap() += 130.0;
            ctl.tick().await;
        }
        let pin_path = dir.path().join("switch.pinned");
        assert!(pin_path.exists());
        assert!(!dir.path().join("switch.on").exists());
        let mode = std::fs::metadata(&pin_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert_eq!(ctl.current_up_blocker(), Some("off"));
    }

    #[tokio::test]
    async fn fall_mixed_with_no_drain_wakes_prompt_waiters_and_recovery_wakes_on_poll_one() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "").unwrap();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::new(0.5, 1.0, 2.0, 8).unwrap());
        let host = Arc::new(TestHost::new());
        let clock_now = Arc::new(Mutex::new(1000.0f64));
        let clk_ref = clock_now.clone();
        let clock: Clock = Arc::new(move || *clk_ref.lock().unwrap());

        let ctl = Arc::new(
            SwitchController::new(
                make_backends(),
                dir.path(),
                make_cfg(),
                BTreeMap::new(),
                internal.clone(),
                admission.clone(),
                host.clone(),
            )
            .with_clock(clock),
        );

        // Step up to TP4
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");
        assert!(!admission.hold_active());
        assert!(!admission.down_draining());

        // Park an ablation prompt waiter while drain_since == None
        let ctl_wait = ctl.clone();
        let prompt_waiter = tokio::spawn(async move {
            ctl_wait
                .wait_admission(Some("ablation".to_string()), None)
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(admission.waiter_count(), 1);

        // Fault S2 (quarantined) -> tick() triggers fall_mixed() with drain_since == None
        internal.boxes.lock().unwrap().get_mut("S2").unwrap().quarantined = true;
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        let res = tokio::time::timeout(Duration::from_millis(200), prompt_waiter)
            .await
            .expect("prompt waiter must wake immediately on fall_mixed")
            .unwrap();
        assert!(res.is_ok(), "prompt waiter should succeed, got {res:?}");
        assert_eq!(ctl.stats()["mixed_falls"], json!(1));

        // Now test ReqKind::Recovery hold + wake on poll_one
        {
            let mut boxes = internal.boxes.lock().unwrap();
            for b in boxes.values_mut() {
                b.mode = "tp1".to_string();
                b.state = "aborting".to_string();
                b.quarantined = false;
            }
        }
        ctl.poll_all().await;
        assert!(ctl.stalled_for_switch());
        assert!(ctl.recovery_possible());

        let ctl_rec = ctl.clone();
        let rec_waiter = tokio::spawn(async move { ctl_rec.wait_recovery(None).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(admission.recovery_waiter_count(), 1);

        // Recover S1 and poll_one(&S1) -> must wake rec_waiter immediately!
        internal.boxes.lock().unwrap().get_mut("S1").unwrap().state = "idle".to_string();
        let s1_spec = make_backends().into_iter().next().unwrap();
        ctl.poll_one(&s1_spec).await;

        let rec_res = tokio::time::timeout(Duration::from_millis(200), rec_waiter)
            .await
            .expect("recovery waiter must wake on poll_one")
            .unwrap();
        assert!(rec_res.is_ok(), "recovery waiter should succeed, got {rec_res:?}");
    }

    #[tokio::test]
    async fn quiesce_rdma_all_runs_loopback_without_keys_and_uses_cache_transfer_key() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let seen_auth = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let seen_c = Arc::clone(&seen_auth);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen_c);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let auth = req
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("authorization")
                                .then(|| v.trim().to_string())
                        });
                    seen.lock().unwrap().push(auth);
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}")
                        .await;
                    let _ = s.shutdown().await;
                });
            }
        });

        let dir = TempDir::new().unwrap();
        let b = BackendSpec {
            name: "S1".to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: "studio1".to_string(),
            mem_total_gb: None,
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        };
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());

        // 1. cache_transfer_key = None -> sends POST /v1/cache/rdma/quiesce with NO Authorization (even with MockInternal).
        let ctl_loopback = SwitchController::new(
            vec![b.clone()],
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal.clone(),
            admission.clone(),
            host.clone(),
        );
        ctl_loopback.quiesce_rdma_all().await;
        assert_eq!(*seen_auth.lock().unwrap(), vec![None]);

        // 2. cache_transfer_key = Some("ct-quiesce") -> sends Bearer ct-quiesce.
        seen_auth.lock().unwrap().clear();
        let ctl_keyed = SwitchController::new(
            vec![b],
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal,
            admission,
            host,
        )
        .with_cache_transfer_key(Some("ct-quiesce".to_string()));
        ctl_keyed.quiesce_rdma_all().await;
        assert_eq!(
            *seen_auth.lock().unwrap(),
            vec![Some("Bearer ct-quiesce".to_string())]
        );

        srv.abort();
    }

    #[tokio::test]
    async fn startup_prime_adopt_and_wait_admission_hold_until_tp4_adopted() {
        let dir = TempDir::new().unwrap();
        let backends = make_backends();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        // Backends are already formed in TP4 N=115 before router starts.
        {
            let mut st = internal.boxes.lock().unwrap();
            for (name, role) in [("S1", "leader"), ("S2", "follower"), ("S3", "follower"), ("S4", "follower")] {
                let b = st.get_mut(name).unwrap();
                b.mode = "tp4".to_string();
                b.state = "formed".to_string();
                b.role = role.to_string();
                b.n = 115;
                b.hw = 115;
                b.admitting = role == "leader";
            }
        }
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let ctl = Arc::new(SwitchController::new(
            backends.clone(),
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal.clone(),
            admission.clone(),
            host.clone(),
        ));

        // Before adoption, wait_admission holds instead of letting requests hit 503 immediately.
        assert!(!ctl.is_adopted());
        assert!(!ctl.admits("S1"));
        let ctl_wait = Arc::clone(&ctl);
        let waiter = tokio::spawn(async move { ctl_wait.wait_admission(None, None).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!waiter.is_finished(), "wait_admission must hold while layout is not yet adopted");

        // prime_adopt adopts TP4 immediately and wakes the waiting request.
        ctl.prime_adopt(Duration::from_secs(2)).await;
        assert!(ctl.is_adopted());
        assert_eq!(ctl.layout_mode_n(), ("tp4".to_string(), 115));
        assert!(ctl.admits("S1"));
        let held_ms = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter must wake after adoption")
            .unwrap()
            .expect("wait_admission must succeed");
        assert!(held_ms >= 10);

        // Also verify adoption wakes waiters when backends resolve as plain TP1.
        let internal_tp1 = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let ctl_tp1 = Arc::new(SwitchController::new(
            backends,
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            internal_tp1,
            Arc::new(AdmissionQueue::default()),
            Arc::new(TestHost::new()),
        ));
        let ctl_tp1_wait = Arc::clone(&ctl_tp1);
        let tp1_waiter = tokio::spawn(async move { ctl_tp1_wait.wait_admission(None, None).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!tp1_waiter.is_finished(), "wait_admission must hold before TP1 adoption too");
        ctl_tp1.prime_adopt(Duration::from_secs(2)).await;
        assert!(ctl_tp1.is_adopted());
        assert!(ctl_tp1.admits("S1"));
        tokio::time::timeout(Duration::from_secs(1), tp1_waiter)
            .await
            .expect("TP1 waiter must wake after adoption")
            .unwrap()
            .expect("TP1 wait_admission must succeed");
    }

    #[tokio::test]
    async fn two_state_manual_mode_controls_tp1_tp4_and_keeps_safety_gates() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "1\n").unwrap();
        std::fs::write(dir.path().join("switch.n"), "10\n").unwrap();

        let backends = make_backends();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let now = Arc::new(Mutex::new(1000.0_f64));
        let clock_now = Arc::clone(&now);
        let clock: Clock = Arc::new(move || *clock_now.lock().unwrap());

        let mut cfg = make_cfg();
        cfg.up_stable_s = 30.0;
        cfg.calm_s = 60.0;
        let ctl = SwitchController::new(
            backends,
            dir.path(),
            cfg,
            BTreeMap::new(),
            internal,
            admission,
            Arc::clone(&host) as Arc<dyn SwitchHost>,
        )
        .with_clock(clock);

        assert_eq!(ctl.supported_modes(), vec!["auto", "tp1", "tp4"]);
        assert!(ctl.set_manual_mode("tp2").is_err(), "2-state cluster rejects tp2");

        // First tick adopts TP1; up_stable_s=30 keeps it in TP1 under auto.
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.stats()["manual_mode"], json!("auto"));
        assert_eq!(ctl.stats()["available_modes"], json!(["auto", "tp1", "tp4"]));

        // Pinning TP4 bypasses up_stable_s immediately on the next tick.
        let res = ctl.set_manual_mode("tp4").expect("pin tp4");
        assert_eq!(res["manual_mode"], json!("tp4"));
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // Concurrency peak >= 2 does NOT drop a manual TP4 pin.
        host.gen_peak.store(3, Ordering::SeqCst);
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4", "manual tp4 suppresses concurrency step-down");

        // Pinning TP1 steps down immediately without imposing calm_until.
        ctl.set_manual_mode("tp1").expect("pin tp1");
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        assert_eq!(ctl.current_up_blocker(), Some("manual"));
        assert_eq!(ctl.stats()["calm_until"], Value::Null);

        // Re-pinning TP4 goes right back up; removing switch.on still forces TP1.
        ctl.set_manual_mode("tp4").expect("re-pin tp4");
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        std::fs::remove_file(dir.path().join("switch.on")).unwrap();
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1", "switch.on removal overrides manual tp4 pin");
        assert_eq!(ctl.current_up_blocker(), Some("off"));
    }

    #[tokio::test]
    async fn two_state_manual_mode_edge_cases_noop_auto_calm_and_wake() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "1\n").unwrap();
        std::fs::write(dir.path().join("switch.n"), "10\n").unwrap();

        let backends = make_backends();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let now = Arc::new(Mutex::new(1000.0_f64));
        let clock_now = Arc::clone(&now);
        let clock: Clock = Arc::new(move || *clock_now.lock().unwrap());

        let mut cfg = make_cfg();
        cfg.up_stable_s = 30.0;
        cfg.calm_s = 60.0;
        let tuning = SwitchTuning {
            poll_s: 60.0,
            ..SwitchTuning::default()
        };
        let ctl = Arc::new(
            SwitchController::new(
                backends,
                dir.path(),
                cfg,
                BTreeMap::new(),
                internal,
                admission,
                Arc::clone(&host) as Arc<dyn SwitchHost>,
            )
            .with_clock(clock)
            .with_tuning(tuning),
        );

        // No-op set_manual_mode("auto") while already auto must NOT bypass up_stable_s.
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        ctl.set_manual_mode("auto").expect("noop auto");
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1", "noop auto must obey up_stable_s");

        // Advance past up_stable_s -> auto forms TP4.
        *now.lock().unwrap() = 1035.0;
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        // Pin tp4 then return to auto while in TP4 (real epoch bumps): must be consumed in TP4,
        // and concurrent + borrow (drain.S2) in the same tick must still arm calm_until and NOT skip up_stable_s later.
        ctl.set_manual_mode("tp4").expect("pin tp4 in tp4");
        ctl.tick().await;
        ctl.set_manual_mode("auto").expect("return to auto in tp4");
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp4");

        host.gen_peak.store(3, Ordering::SeqCst);
        std::fs::write(dir.path().join("drain.S2"), "1\n").unwrap();
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        std::fs::remove_file(dir.path().join("drain.S2")).unwrap();
        assert_eq!(ctl.current_up_blocker(), Some("calm"), "concurrent+borrow down keeps calm cooldown");

        // After calm expires (+3600s), first idle tick in auto must obey up_stable_s (epoch was consumed in TP4).
        *now.lock().unwrap() = 4635.0;
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1", "consumed TP4 epoch must not bypass up_stable_s later");

        // Pin tp1, then return to auto while a request is in flight: busy tick consumes the epoch,
        // so once idle an hour later auto still obeys up_stable_s.
        ctl.set_manual_mode("tp1").expect("pin tp1");
        ctl.tick().await;
        host.inflight.store(1, Ordering::SeqCst);
        ctl.set_manual_mode("auto").expect("auto while busy");
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1");
        host.inflight.store(0, Ordering::SeqCst);
        *now.lock().unwrap() = 8235.0;
        ctl.tick().await;
        assert_eq!(ctl.layout_mode_n().0, "tp1", "busy-consumed auto return must obey up_stable_s later");

        // Pinning TP4 clears demand calm_until immediately.
        ctl.stay_tp1();
        assert_eq!(ctl.current_up_blocker(), Some("calm"));
        ctl.set_manual_mode("tp4").expect("pin tp4 clears calm");
        assert_eq!(ctl.current_up_blocker(), None);

        // Waking run_until immediately via policy_wake despite 60s poll_s.
        let (shut_tx, shut_rx) = tokio::sync::watch::channel(false);
        let ctl_loop = Arc::clone(&ctl);
        let loop_handle = tokio::spawn(async move { ctl_loop.run_until(shut_rx).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        ctl.set_manual_mode("tp1").expect("wake loop to tp1");
        ctl.set_manual_mode("tp4").expect("wake loop to tp4");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while ctl.layout_mode_n().0 != "tp4" && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(ctl.layout_mode_n().0, "tp4", "policy_wake must wake run_until before poll_s");
        let _ = shut_tx.send(true);
        let _ = loop_handle.await;

        // Oversized error input does not echo raw payload.
        let huge = "x".repeat(200);
        let err = ctl.set_manual_mode(&huge).unwrap_err();
        assert!(err.len() < 100, "error must not reflect unbounded mode input: {err}");
    }

    /// Answers like `MockInternal`, except that no `drain` ever returns.
    struct HangingDrain(MockInternal);

    #[async_trait]
    impl InternalApi for HangingDrain {
        fn current_key(&self) -> Option<String> {
            self.0.current_key()
        }

        async fn call(
            &self,
            backend: &BackendSpec,
            method: &str,
            path: &str,
            payload: Option<&Value>,
            timeout: Duration,
        ) -> (u16, Option<Value>, Option<String>) {
            if path.ends_with("/drain") {
                std::future::pending::<()>().await;
            }
            self.0.call(backend, method, path, payload, timeout).await
        }
    }

    #[tokio::test]
    async fn cancelled_step_up_reopens_admission() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("switch.on"), "1\n").unwrap();
        std::fs::write(dir.path().join("switch.n"), "0\n").unwrap();
        let internal = MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]);
        let admission = Arc::new(AdmissionQueue::default());
        let ctl = SwitchController::new(
            make_backends(),
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            Arc::new(HangingDrain(internal)),
            admission.clone(),
            Arc::new(TestHost::new()),
        );
        ctl.load_switch_n();
        ctl.poll_all().await;

        let mut up = Box::pin(ctl.run_up(false));
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut up).await.is_err());
        assert!(admission.hold_active());
        assert_eq!(ctl.stats()["state"], json!("up"));

        drop(up);
        assert!(!admission.hold_active(), "a dropped transition must not wedge admission");
        assert_eq!(ctl.stats()["state"], json!("idle"));
    }

    #[test]
    fn control_file_writers_fail_closed_when_layout_dir_missing() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("unmounted");
        let backends = make_backends();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let ctl = SwitchController::new(
            backends,
            &missing,
            make_cfg(),
            BTreeMap::new(),
            internal,
            admission,
            host,
        );

        assert!(!ctl.write_switch_n(7), "write_switch_n must fail closed");
        for _ in 0..ctl.tuning.pin_fails {
            ctl.record_failure("test_pin");
        }
        assert!(
            ctl.lock().pin == PinState::Unwritten,
            "record_failure must retain unwritten_pin when layout_dir is missing"
        );
        ctl.pin_group("P12", "test_group_pin");
        assert!(
            ctl.lock().unwritten_group_pins.contains("P12"),
            "pin_group must retain unwritten_group_pins when layout_dir is missing"
        );
        assert!(
            !write_restart_marker(&missing, "studio1", "stall", 7, |_| {}),
            "write_restart_marker must fail closed"
        );
        assert!(
            !missing.exists(),
            "control-file writes must not create a missing layout_dir"
        );
    }

    #[tokio::test]
    async fn sleeping_backend_is_not_polled_or_ordered_restarted_by_chase() {
        let dir = TempDir::new().unwrap();
        let backends = make_backends();
        let internal = Arc::new(MockInternal::new(dir.path(), &["S1", "S2", "S3", "S4"]));
        let admission = Arc::new(AdmissionQueue::default());
        let host = Arc::new(TestHost::new());
        let now_s = Arc::new(AtomicU64::new(1000));
        let now_c = Arc::clone(&now_s);
        let mut ctl = SwitchController::new(
            backends,
            dir.path(),
            make_cfg(),
            BTreeMap::new(),
            Arc::clone(&internal) as Arc<dyn InternalApi>,
            admission,
            Arc::clone(&host) as Arc<dyn SwitchHost>,
        );
        ctl.clock = Arc::new(move || now_c.load(Ordering::Relaxed) as f64);

        host.sleeping.lock().unwrap().insert("S2".into());
        {
            let mut inner = ctl.lock();
            inner.recovery.insert("S2".into(), RecoveryState::Aborting { since: 100.0 });
        }
        ctl.poll_all().await;
        assert!(
            !internal
                .calls()
                .iter()
                .any(|(b, m, p, _)| b == "S2" && m == "GET" && p == "/v1/internal/mode"),
            "sleeping backend must not be polled over TB5"
        );
        now_s.store(5000, Ordering::Relaxed);
        ctl.chase().await;
        assert!(
            !dir.path().join("restart.studio2").exists(),
            "chase must not write restart.<box> for a sleeping backend"
        );
        // 2-state startup adoption must complete even when a node starts sleeping.
        ctl.adopt();
        assert!(ctl.is_adopted(), "sleeping backend must not wedge 2-state startup adoption");
        assert!(!ctl.admits("S2"), "sleeping backend must not admit traffic");

        // Previously polled awake backend entering sleep must immediately stop admitting.
        host.sleeping.lock().unwrap().insert("S3".into());
        assert!(!ctl.admits("S3"), "newly sleeping previously-polled backend must not admit");
        ctl.poll_one(&make_backends()[2]).await;
        assert!(!ctl.admits("S3"));
    }
}

#[path = "switcher_groups.rs"]
mod groups;
use groups::Reservation;
pub use groups::{StallHandled, StallScope};

#[cfg(test)]
#[path = "switcher_group_tests.rs"]
mod group_tests;
