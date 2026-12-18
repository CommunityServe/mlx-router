//! Live TP1 <-> TP4 SwitchController state machine (owned by V2-U7).
//!
//! With `switcher.groups` configured the same controller runs the 3-state layout
//! (`4xTP1 <-> 2xTP2 <-> TP4`); that policy lives in `switcher_groups.rs`.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use crate::util::join_all;
use serde_json::{json, Value};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::cluster::admission::{AdmissionQueue, ReqKind};
use crate::cluster::internal::{drained_clean, valid_mode_report};
use crate::cluster::layout::{resolve_switch_groups, SwitchGroup};
use crate::cluster::rdma_topology::RdmaTopologyStore;
use crate::types::{
    unix_now_s, BackendSpec, InternalApi, ModeReport, RdmaLinkConfig, SwitcherConfig,
};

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

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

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

    fn is_backend_down(&self, _backend_name: &str) -> bool {
        false
    }

    fn mark_backend_down(&self, _backend_name: &str) {}

    /// Active sticky sessions across the cluster, each counted once.
    fn active_sessions(&self) -> u64 {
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

/// One member held out of routing while its group forms or releases.
#[derive(Debug, Clone)]
pub struct Reservation {
    pub group: String,
    pub n: u64,
    /// Set while the group still serves its in-flight work ahead of a release or manual formation.
    pub draining_since: Option<f64>,
    /// True while holding plain-TP1 members to drain into a manual formation (or its preimport).
    pub for_form: bool,
}

/// Non-reentrant state protected by `std::sync::Mutex` (never held across `.await`).
pub struct SwitchInner {
    pub mode: String,
    pub n: u64,
    pub since: f64,
    pub phase_state: String,
    pub phase_since: Option<f64>,
    pub switch_n: Option<u64>,
    pub n_loaded: bool,
    pub last_attempt: u64,
    pub max_seen: u64,
    pub adopted: bool,
    pub reports: HashMap<String, ModeReport>,
    pub misses: HashMap<String, u64>,
    pub supported: HashMap<String, Option<bool>>,
    pub last_poll_ok: HashMap<String, bool>,
    pub poll_seq: HashMap<String, u64>,
    pub poll_status: HashMap<String, u16>,
    pub offsets_ms: HashMap<String, Option<f64>>,
    pub recovery_needed: HashSet<String>,
    pub abort_since: HashMap<String, f64>,
    pub backoff_until: f64,
    pub calm_until: f64,
    pub idle_since: Option<f64>,
    pub drain_since: Option<f64>,
    pub drain_retry_at: f64,
    pub concurrent: bool,
    pub failures: Vec<f64>,
    pub pin_persisted: bool,
    pub unwritten_pin: Option<Value>,
    pub switches_up: u64,
    pub switches_down: u64,
    pub aborts: u64,
    pub failed_count: u64,
    pub skipped_count: u64,
    pub mixed_falls: u64,
    pub restarts_ordered: u64,
    pub history: VecDeque<Value>,
    pub generation: u64,
    pub prompt_waiters: usize,
    /// Committed groups and the attempt each one formed at.
    pub formed: BTreeMap<String, u64>,
    pub reserved: HashMap<String, Reservation>,
    /// Highest attempt sent to each member: its own fence floor.
    pub sent_n: HashMap<String, u64>,
    pub desired: Vec<String>,
    pub desired_due_at: Option<f64>,
    pub group_backoff: HashMap<String, f64>,
    pub release_retry_at: HashMap<String, f64>,
    pub form_drain_retry_at: HashMap<String, f64>,
    pub member_waiters: usize,
    /// Sticky home of each request waiting to run as TP1 (`None`: no home yet).
    pub prompt_homes: Vec<Option<String>>,
    /// Boxes placed since the router started: adopted into a group, or left as plain TP1.
    pub resolved: HashSet<String>,
    /// Recent failure times per group, for the breaker that pins only that group.
    pub group_failures: HashMap<String, Vec<f64>>,
    /// Groups pinned off whose pin file could not be written.
    pub unwritten_group_pins: HashSet<String>,
    /// Counts the role changes of each box: reserved, formed, adopted, released or fallen.
    /// Something observed on a box holds only while this number stays the same.
    pub tenure: HashMap<String, u64>,
    /// Operator-selected TP width override (`None` = automatic demand-driven switching, else `1`, `2`, `4`, ...).
    pub manual_width: Option<u32>,
    /// Monotonic counter incremented whenever `manual_width` actually changes.
    pub manual_epoch: u64,
    /// Latest `manual_epoch` already observed by the policy loop.
    pub applied_manual_epoch: u64,
    /// Latched width cap + deadline `(width, until)` held across a demand-driven step-down drain
    /// and its immediate target formation so draining requests or waiter->guard handoffs cannot self-cancel.
    pub demand_step_down: Option<(u32, f64)>,
    /// Last logged grouped policy-state signature so `policy_state` logs on every meaningful change without spam.
    pub last_policy_sig: Option<String>,
}

impl SwitchInner {
    fn new(backends: &[BackendSpec]) -> Self {
        let mut misses = HashMap::new();
        let mut supported = HashMap::new();
        let mut last_poll_ok = HashMap::new();
        let mut poll_seq = HashMap::new();
        for b in backends {
            misses.insert(b.name.clone(), 0);
            supported.insert(b.name.clone(), None);
            last_poll_ok.insert(b.name.clone(), false);
            poll_seq.insert(b.name.clone(), 0);
        }
        Self {
            mode: "tp1".to_string(),
            n: 0,
            since: unix_now_s(),
            phase_state: "idle".to_string(),
            phase_since: None,
            switch_n: None,
            n_loaded: false,
            last_attempt: 0,
            max_seen: 0,
            adopted: false,
            reports: HashMap::new(),
            misses,
            supported,
            last_poll_ok,
            poll_seq,
            poll_status: HashMap::new(),
            offsets_ms: HashMap::new(),
            recovery_needed: HashSet::new(),
            abort_since: HashMap::new(),
            backoff_until: 0.0,
            calm_until: 0.0,
            idle_since: None,
            drain_since: None,
            drain_retry_at: 0.0,
            concurrent: false,
            failures: Vec::new(),
            pin_persisted: false,
            unwritten_pin: None,
            switches_up: 0,
            switches_down: 0,
            aborts: 0,
            failed_count: 0,
            skipped_count: 0,
            mixed_falls: 0,
            restarts_ordered: 0,
            history: VecDeque::with_capacity(10),
            generation: 0,
            prompt_waiters: 0,
            formed: BTreeMap::new(),
            reserved: HashMap::new(),
            sent_n: HashMap::new(),
            desired: Vec::new(),
            desired_due_at: None,
            group_backoff: HashMap::new(),
            release_retry_at: HashMap::new(),
            form_drain_retry_at: HashMap::new(),
            member_waiters: 0,
            prompt_homes: Vec::new(),
            resolved: HashSet::new(),
            group_failures: HashMap::new(),
            unwritten_group_pins: HashSet::new(),
            tenure: HashMap::new(),
            manual_width: None,
            manual_epoch: 0,
            applied_manual_epoch: 0,
            demand_step_down: None,
            last_policy_sig: None,
        }
    }

    pub fn new_tenure(&mut self, members: &[String]) {
        for member in members {
            *self.tenure.entry(member.clone()).or_insert(0) += 1;
        }
    }

    fn floor(&self) -> u64 {
        self.switch_n.unwrap_or(0)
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
        let inner = SwitchInner::new(&backends);
        let groups = resolve_switch_groups(&config);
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
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (inner.mode.clone(), inner.n)
    }

    /// Backend names actively participating when a request is routed to `backend_name`
    /// (e.g., all 4 members in formed TP4, both pair members in formed TP2, or `[backend_name]` in TP1).
    pub fn serving_members(&self, backend_name: &str) -> Vec<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.grouped() {
            if let Some((g, _)) = self.formed_group_of(&inner, backend_name) {
                return g.members.clone();
            }
            return vec![backend_name.to_string()];
        }
        if inner.mode == "tp4" && backend_name == self.leader_name {
            return self.backends.iter().map(|b| b.name.clone()).collect();
        }
        vec![backend_name.to_string()]
    }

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
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let prev_width = inner.manual_width;
            let changed = prev_width != next_width;
            if changed {
                inner.manual_width = next_width;
                inner.manual_epoch = inner.manual_epoch.saturating_add(1);
                inner.demand_step_down = None;
                inner.form_drain_retry_at.clear();
                inner.release_retry_at.clear();
                if next_width.is_some_and(|w| w > 1) {
                    // Explicit user step-up clears demand calm cooldown (fault backoffs stay intact).
                    inner.calm_until = 0.0;
                    inner.concurrent = false;
                } else if next_width == Some(1) {
                    inner.idle_since = None;
                }
            }
            (changed, Self::manual_mode_label(prev_width), inner.mode.clone())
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

    fn path(&self, name: &str) -> PathBuf {
        self.layout_dir.join(name)
    }

    fn pin_on_disk(&self) -> bool {
        match std::fs::metadata(self.path("switch.pinned")) {
            Ok(_) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => true, // Unreadable marker still blocks switching.
        }
    }

    /// True if `switch.on` exists and switching is not pinned.
    pub fn switch_on(&self) -> bool {
        let unwritten = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwritten_pin
            .is_some();
        !unwritten && self.path("switch.on").exists() && !self.pin_on_disk()
    }

    fn switch_on_with_inner(&self, inner: &SwitchInner) -> bool {
        inner.unwritten_pin.is_none() && self.path("switch.on").exists() && !self.pin_on_disk()
    }

    fn any_borrowed_or_drained(&self) -> bool {
        let borrows = read_all_borrows(&self.layout_dir);
        self.backends.iter().any(|b| {
            self.host.is_borrowed_or_drained(&b.name)
                || self.path(&format!("drain.{}", b.name)).exists()
                || borrows.contains(&b.name)
        })
    }

    fn box_blocked(&self, b: &BackendSpec, borrows: &HashSet<String>) -> bool {
        let box_name = self.box_of(b);
        self.host.is_borrowed_or_drained(&b.name)
            || self.path(&format!("drain.{}", b.name)).exists()
            || borrows.contains(&b.name)
            || self.path(&format!("restart.{box_name}")).exists()
            || self.host.is_backend_down(&b.name)
    }

    /// Load `layout_dir/switch.n` once if not yet loaded.
    pub fn load_switch_n(&self) {
        {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.n_loaded {
                return;
            }
        }
        let mut error = None;
        let loaded = match std::fs::read_to_string(self.path("switch.n")) {
            Ok(text) => match text.trim().parse::<u64>() {
                Ok(val) => Some(val),
                Err(e) => {
                    error = Some(format!("parse error: {e}"));
                    None
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
            Err(e) => {
                error = Some(format!("read error: {e}"));
                None
            }
        };
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.n_loaded {
                return;
            }
            inner.switch_n = loaded;
            inner.n_loaded = true;
            inner.generation = inner.generation.saturating_add(1);
        }
        self.admission.notify_all();
        if let Some(err) = error {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_n_unreadable",
                "level": "error",
                "error": err,
            }));
        }
    }

    /// Persist `n` atomically with `0600` permissions to `layout_dir/switch.n` BEFORE sending any `N`.
    pub fn write_switch_n(&self, n: u64) -> bool {
        let p = self.path("switch.n");
        if let Err(e) = write_atomic_with_mode(&p, &format!("{n}\n"), 0o600) {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_n_write_failed",
                "level": "error",
                "error": e,
            }));
            return false;
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.switch_n != Some(n) {
                inner.switch_n = Some(n);
                inner.generation = inner.generation.saturating_add(1);
            }
        }
        self.admission.notify_all();
        true
    }

    fn box_open_inner(inner: &SwitchInner, leader_name: &str, miss_limit: u64, b: &BackendSpec) -> bool {
        let Some(rep) = inner.reports.get(&b.name) else {
            return false;
        };
        let misses = inner.misses.get(&b.name).copied().unwrap_or(0);
        if misses >= miss_limit || rep.quarantined || !rep.admitting {
            return false;
        }
        if inner.mode == "tp4" {
            b.name == leader_name
                && rep.mode == "tp4"
                && rep.state == "formed"
                && rep.role == "leader"
        } else {
            rep.mode == "tp1"
                && OK_STATES.contains(&rep.state.as_str())
                && rep.high_water >= inner.floor()
        }
    }

    fn mode_open_locked(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        let Some(b) = self.backends.iter().find(|b| b.name == backend_name) else {
            return false;
        };
        match inner.supported.get(backend_name).copied().flatten() {
            Some(true) => self.box_open(inner, b),
            Some(false) => {
                self.serves_tp1(inner, backend_name)
                    && (!self.switch_on_with_inner(inner)
                        || inner.poll_status.get(backend_name).copied() == Some(404))
            }
            None => false,
        }
    }

    /// True if backend is currently open according to its mode report (or legacy fallback).
    pub fn mode_open(&self, backend_name: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.mode_open_locked(&inner, backend_name)
    }

    fn box_open(&self, inner: &SwitchInner, b: &BackendSpec) -> bool {
        if self.grouped() {
            self.member_open(inner, b)
        } else {
            Self::box_open_inner(inner, &self.leader_name, self.tuning.miss_limit, b)
        }
    }

    fn serves_tp1(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        if self.grouped() {
            self.formed_group_of(inner, backend_name).is_none()
        } else {
            inner.mode == "tp1"
        }
    }

    /// True if router admission allows forwarding to `backend_name`.
    pub fn admits(&self, backend_name: &str) -> bool {
        if self.admission.hold_active() {
            return false;
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        !inner.reserved.contains_key(backend_name) && self.mode_open_locked(&inner, backend_name)
    }

    /// True if `backend_name` is currently reserved for an active layout transition or formation drain.
    pub fn is_reserved(&self, backend_name: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .reserved
            .get(backend_name)
            .is_some_and(|r| r.draining_since.is_none() || r.for_form)
    }

    /// Formed TP width served by `backend_name` (`2` for a formed TP2 leader, `4` for TP4, `1` otherwise).
    pub fn serving_width(&self, backend_name: &str) -> u32 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.grouped() {
            match self.formed_group_of(&inner, backend_name) {
                Some((g, _)) if g.leader() == backend_name => g.size().max(1),
                _ => 1,
            }
        } else if inner.mode == "tp4" && backend_name == self.leader_name {
            self.backends.len().max(1) as u32
        } else {
            1
        }
    }

    /// True if `backend_name` is open for recovery traffic.
    pub fn recovery_open(&self, backend_name: &str, check_cooldown: bool) -> bool {
        let (mode_open, polled) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mode_open = self.mode_open_locked(&inner, backend_name);
            let polled = inner.last_poll_ok.get(backend_name).copied().unwrap_or(false)
                || (inner.supported.get(backend_name).copied().flatten() == Some(false)
                    && inner.poll_status.get(backend_name).copied() == Some(404));
            (mode_open, polled)
        };
        polled && mode_open && (!check_cooldown || !self.host.is_backend_down(backend_name))
    }

    /// True if backend is a TP4 follower (so cannot serve peer-fetch exports).
    pub fn is_follower(&self, backend_name: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.grouped() {
            return self
                .formed_group_of(&inner, backend_name)
                .is_some_and(|(g, _)| g.leader() != backend_name);
        }
        if inner.mode != "tp4" || backend_name == self.leader_name {
            return false;
        }
        match inner.reports.get(backend_name) {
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
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.reports.iter().any(|(name, rep)| {
            TRANSIENT_STATES.contains(&rep.state.as_str())
                && inner.misses.get(name).copied().unwrap_or(0) < self.tuning.miss_limit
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
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.mode != "tp1" || !inner.reserved.is_empty() || !inner.recovery_needed.is_empty()
    }

    /// Check whether any condition currently blocks TP1 -> TP4 step-up.
    pub fn up_blocker(
        &self,
        inner: &SwitchInner,
        total_inflight: u64,
        switch_on: bool,
        any_borrowed_or_drained: bool,
    ) -> Option<&'static str> {
        if inner.prompt_waiters > 0 || self.admission.active_prompt_reason().is_some() {
            return Some("prompt");
        }
        if inner.switch_n.is_none() || !switch_on {
            return Some("off");
        }
        if inner.manual_width == Some(1) {
            return Some("manual");
        }
        let now = (self.clock)();
        if now < inner.backoff_until {
            return Some("backoff");
        }
        if inner.manual_width.is_none() && now < inner.calm_until {
            return Some("calm");
        }
        if any_borrowed_or_drained {
            return Some("box");
        }
        let borrows = read_all_borrows(&self.layout_dir);
        for b in &self.backends {
            if inner.supported.get(&b.name).copied().flatten() != Some(true)
                || !inner.last_poll_ok.get(&b.name).copied().unwrap_or(false)
                || !Self::box_open_inner(inner, &self.leader_name, self.tuning.miss_limit, b)
            {
                return Some("state");
            }
            if self.box_blocked(b, &borrows) {
                return Some("box");
            }
        }
        if total_inflight > 0 {
            return Some("busy");
        }
        None
    }

    /// Convenience helper computing `up_blocker` from current state.
    pub fn current_up_blocker(&self) -> Option<&'static str> {
        let total_inflight = self.host.total_inflight();
        let any_borrowed_or_drained = self.any_borrowed_or_drained();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let switch_on = self.switch_on_with_inner(&inner);
        self.up_blocker(&inner, total_inflight, switch_on, any_borrowed_or_drained)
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
        match self.read_prompt_limit() {
            Ok(v) => v,
            Err(err) => {
                self.host.log_event(json!({
                    "ts": unix_now_s(),
                    "event": "prompt_limit_unreadable",
                    "level": "error",
                    "error": err,
                }));
                Some(0)
            }
        }
    }

    /// Read `layout_dir/tp4.max_prompt_tokens` with explicit parse/IO error reporting.
    pub fn read_prompt_limit(&self) -> Result<Option<usize>, String> {
        match std::fs::read_to_string(self.path("tp4.max_prompt_tokens")) {
            Ok(text) => text
                .trim()
                .parse::<usize>()
                .map(Some)
                .map_err(|e| format!("invalid tp4.max_prompt_tokens: {e}")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("unreadable tp4.max_prompt_tokens: {e}")),
        }
    }

    /// Read `layout_dir/tp4.floor_mib`, defaulting to `config.tp4_floor_mib` (16384 MiB).
    pub fn read_floor_mib(&self) -> Result<u64, String> {
        match std::fs::read_to_string(self.path("tp4.floor_mib")) {
            Ok(text) => text
                .trim()
                .parse::<u64>()
                .map_err(|e| format!("invalid tp4.floor_mib: {e}")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let default = if self.config.tp4_floor_mib > 0 {
                    self.config.tp4_floor_mib
                } else {
                    TP4_DEFAULT_FLOOR_MIB
                };
                Ok(default)
            }
            Err(e) => Err(format!("unreadable tp4.floor_mib: {e}")),
        }
    }

    /// Return TP1-only reason if `uncached_tokens` exceeds `limit`.
    pub fn tp1_only_reason(&self, uncached_tokens: usize, limit: Option<usize>) -> Option<String> {
        let lim = limit?;
        if uncached_tokens > lim {
            Some(format!("prompt_limit:{uncached_tokens}>{lim}"))
        } else {
            None
        }
    }

    /// Hold TP1 step-up for `calm_s` (e.g. after an ablated TP1 request).
    pub fn stay_tp1(&self) {
        let target = (self.clock)() + self.config.calm_s;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.manual_width.is_some() {
            return;
        }
        if target > inner.calm_until {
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
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.abort_since.remove(backend_name);
            inner.recovery_needed.remove(backend_name)
        };
        if removed {
            if self.any_admitted_healthy() {
                self.admission.release_recovery();
            }
            self.admission.notify_all();
        }
    }

    /// Poll a single backend's `/v1/internal/mode` without holding any lock across `.await`.
    pub async fn poll_one(&self, b: &BackendSpec) {
        let sent = unix_now_s();
        let (status, rep_val, _err) = self
            .internal
            .call(
                b,
                "GET",
                "/v1/internal/mode",
                None,
                POLL_TIMEOUT,
            )
            .await;
        let recv = unix_now_s();

        let parsed = if status == 200 {
            rep_val.as_ref().and_then(valid_mode_report)
        } else {
            None
        };

        let mut invalidate_credit = false;
        let auth_error;
        let notify;

        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let prev_hw_n = inner.reports.get(&b.name).map(|r| (r.n, r.high_water));
            let prev_poll_status = inner.poll_status.get(&b.name).copied();
            let prev_poll_ok = inner.last_poll_ok.get(&b.name).copied().unwrap_or(false);

            auth_error = matches!(status, 401 | 403) && prev_poll_status != Some(status);
            inner.poll_status.insert(b.name.clone(), status);
            inner.last_poll_ok.insert(b.name.clone(), parsed.is_some());
            let seq = inner.poll_seq.entry(b.name.clone()).or_insert(0);
            *seq = seq.saturating_add(1);

            if let Some(norm) = parsed {
                if let Some((pn, phw)) = prev_hw_n {
                    if norm.n < pn || norm.high_water < phw {
                        invalidate_credit = true;
                    }
                }
                inner.supported.insert(b.name.clone(), Some(true));
                inner.misses.insert(b.name.clone(), 0);
                inner.max_seen = inner.max_seen.max(norm.n).max(norm.high_water);

                if TRANSIENT_STATES.contains(&norm.state.as_str())
                    && !self.admission.hold_active()
                    && !inner.reserved.contains_key(&b.name)
                {
                    inner.recovery_needed.insert(b.name.clone());
                } else if norm.mode == "tp1"
                    && OK_STATES.contains(&norm.state.as_str())
                    && !norm.quarantined
                {
                    inner.abort_since.remove(&b.name);
                }

                let offset = norm
                    .clock_ms
                    .map(|c| ((c as f64 - ((sent + recv) / 2.0) * 1000.0) * 10.0).round() / 10.0);
                inner.offsets_ms.insert(b.name.clone(), offset);
                inner.reports.insert(b.name.clone(), norm);
                notify = true;
            } else {
                if prev_poll_ok {
                    invalidate_credit = true;
                }
                if status != 200 && inner.supported.get(&b.name).copied().flatten() != Some(true) {
                    inner.supported.insert(b.name.clone(), Some(false));
                }
                let miss = inner.misses.entry(b.name.clone()).or_insert(0);
                *miss = miss.saturating_add(1);
                notify = true;
            }
        }

        if invalidate_credit {
            self.host.invalidate_prompt_credits(std::slice::from_ref(&b.name));
        }
        if self.any_admitted_healthy() {
            self.admission.release_recovery();
        }
        if notify || invalidate_credit {
            self.admission.notify_all();
        }
        if auth_error {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_mode_auth_error",
                "level": "error",
                "box": self.box_of(b),
                "status": status,
            }));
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
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                let inserted = inner.recovery_needed.insert(b.name.clone());
                inner.abort_since.entry(b.name.clone()).or_insert(now);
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
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_command_error",
                "level": "error",
                "box": self.box_of(b),
                "command": cmd,
                "status": status,
                "reason": obj,
            }));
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
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            targets
                .iter()
                .map(|b| (b.name.clone(), inner.poll_seq.get(&b.name).copied().unwrap_or(0)))
                .collect()
        };
        let left = limit.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        if tokio::time::timeout(left, self.poll_targets(group)).await.is_ok() {
            return true;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for (name, seq) in before_seq {
            if inner.poll_seq.get(&name).copied().unwrap_or(0) == seq {
                inner.last_poll_ok.insert(name, false);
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

    fn set_layout(&self, mode: &str, n: Option<u64>, preserve_leader: bool) {
        let to_invalidate: Vec<String> = if preserve_leader {
            self.backends
                .iter()
                .filter(|b| b.name != self.leader_name)
                .map(|b| b.name.clone())
                .collect()
        } else {
            self.backends.iter().map(|b| b.name.clone()).collect()
        };
        self.host.invalidate_prompt_credits(&to_invalidate);
        let left_tp4 = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let was_tp4 = inner.mode == "tp4";
            inner.mode = mode.to_string();
            if let Some(new_n) = n {
                inner.n = new_n;
            }
            inner.since = unix_now_s();
            inner.generation = inner.generation.saturating_add(1);
            was_tp4 && mode != "tp4"
        };
        if left_tp4 {
            self.admission.release_prompt_waiters();
        }
        if self.any_admitted_healthy() {
            self.admission.release_recovery();
        }
        self.admission.notify_all();
    }

    fn set_phase(&self, state: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.phase_state = state.to_string();
        inner.phase_since = if state == "idle" {
            None
        } else {
            Some(unix_now_s())
        };
    }

    pub fn is_adopted(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .adopted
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
        let (adopted_now, adopted_tp4) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.adopted {
                return;
            }
            let has_tp4 = inner.reports.values().any(|r| r.mode == "tp4");
            let ready = self.backends.iter().all(|b| {
                inner.reports.contains_key(&b.name)
                    || inner.misses.get(&b.name).copied().unwrap_or(0) >= self.tuning.miss_limit
                    || (!has_tp4 && inner.supported.get(&b.name).copied().flatten() == Some(false))
            });
            if !ready {
                return;
            }
            inner.adopted = true;
            let mut tp4_n = None;
            if let Some(reps) = self
                .backends
                .iter()
                .map(|b| inner.reports.get(&b.name))
                .collect::<Option<Vec<_>>>()
            {
                let ns: HashSet<u64> = reps.iter().map(|r| r.n).collect();
                if ns.len() == 1 {
                    let n = reps[0].n;
                    let shaped = reps.iter().all(|r| r.mode == "tp4" && r.state == "formed");
                    let roles_ok = self.backends.iter().zip(reps.iter()).all(|(b, r)| {
                        let expected = if b.name == self.leader_name {
                            "leader"
                        } else {
                            "follower"
                        };
                        r.role == expected
                    });
                    if shaped
                        && roles_ok
                        && Self::tp4_fault_inner(
                            &inner,
                            &self.backends,
                            &self.leader_name,
                            self.tuning.miss_limit,
                            n,
                            |b| self.box_of(b),
                        )
                        .is_none()
                    {
                        inner.mode = "tp4".to_string();
                        inner.n = n;
                        inner.since = unix_now_s();
                        inner.generation = inner.generation.saturating_add(1);
                        tp4_n = Some(n);
                    }
                }
            }
            (true, tp4_n)
        };
        if adopted_now {
            if self.any_admitted_healthy() {
                self.admission.release_recovery();
            }
            self.admission.notify_all();
        }
        if let Some(n) = adopted_tp4 {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "layout_adopted",
                "mode": "tp4",
                "N": n,
            }));
        }
    }

    fn tp4_fault_inner<'a, F>(
        inner: &SwitchInner,
        backends: &[BackendSpec],
        leader_name: &str,
        miss_limit: u64,
        n: u64,
        box_of: F,
    ) -> Option<String>
    where
        F: Fn(&BackendSpec) -> String + 'a,
    {
        for b in backends {
            let misses = inner.misses.get(&b.name).copied().unwrap_or(0);
            let Some(rep) = inner.reports.get(&b.name) else {
                return Some(format!("mixed: {} missing", box_of(b)));
            };
            if misses >= miss_limit {
                return Some(format!("mixed: {} missing", box_of(b)));
            }
            if rep.quarantined {
                return Some(format!("mixed: {} quarantined", box_of(b)));
            }
            let expected_role = if b.name == leader_name {
                "leader"
            } else {
                "follower"
            };
            if (
                rep.mode.as_str(),
                rep.n,
                rep.state.as_str(),
                rep.role.as_str(),
            ) != ("tp4", n, "formed", expected_role)
            {
                return Some(format!(
                    "mixed: {} reports {}/{} N={}",
                    box_of(b),
                    rep.mode,
                    rep.state,
                    rep.n
                ));
            }
        }
        None
    }

    fn tp4_fault(&self, n: Option<u64>) -> Option<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let target_n = n.unwrap_or(inner.n);
        Self::tp4_fault_inner(
            &inner,
            &self.backends,
            &self.leader_name,
            self.tuning.miss_limit,
            target_n,
            |b| self.box_of(b),
        )
    }

    fn record_failure(&self, reason: &str) {
        self.count_failure(reason, |inner, until| inner.backoff_until = until);
    }

    /// Count one failure toward the breaker; `back_off` receives the next allowed retry time.
    fn count_failure(&self, reason: &str, back_off: impl FnOnce(&mut SwitchInner, f64)) {
        let now = (self.clock)();
        let pin_to_write = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner
                .failures
                .retain(|&t| now - t <= self.tuning.pin_window_s);
            inner.failures.push(now);
            back_off(&mut inner, now + self.config.backoff_s);
            inner.failed_count = inner.failed_count.saturating_add(1);
            if inner.failures.len() < self.tuning.pin_fails {
                None
            } else {
                Some(json!({
                    "since": unix_now_s(),
                    "reason": format!(
                        "{} failures in {} s: {reason}",
                        inner.failures.len(),
                        self.tuning.pin_window_s as u64
                    ),
                }))
            }
        };

        if let Some(pin) = pin_to_write {
            let pin_text = pin.to_string();
            match write_atomic_with_mode(&self.path("switch.pinned"), &pin_text, 0o600) {
                Ok(()) => {
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    let changed = inner.unwritten_pin.is_some();
                    inner.pin_persisted = true;
                    inner.unwritten_pin = None;
                    if changed {
                        drop(inner);
                        self.admission.notify_all();
                    }
                }
                Err(e) => {
                    {
                        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                        let changed = inner.unwritten_pin.is_none();
                        inner.pin_persisted = false;
                        inner.unwritten_pin = Some(pin.clone());
                        if changed {
                            drop(inner);
                            self.admission.notify_all();
                        }
                    }
                    self.host.log_event(json!({
                        "ts": unix_now_s(),
                        "event": "switch_pin_write_failed",
                        "level": "error",
                        "error": e,
                    }));
                }
            }
            if let Err(e) = std::fs::remove_file(self.path("switch.on")) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    self.host.log_event(json!({
                        "ts": unix_now_s(),
                        "event": "switch_off_failed",
                        "level": "error",
                        "error": e.to_string(),
                    }));
                }
            }
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_pinned",
                "level": "error",
                "since": pin["since"],
                "reason": pin["reason"],
            }));
        }
    }

    async fn abort_all(&self, n: u64, own: bool) {
        self.abort_boxes(&self.backends, n, own).await;
    }

    /// Abort `boxes` at `n`, or at each box's own reported attempt when `own` is set.
    async fn abort_boxes(&self, boxes: &[BackendSpec], n: u64, own: bool) {
        let targets: Vec<(BackendSpec, u64)> = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            boxes
                .iter()
                .map(|b| {
                    let use_n = if own {
                        inner
                            .reports
                            .get(&b.name)
                            .map(|r| if r.n > 0 { r.n } else { n })
                            .unwrap_or(n)
                    } else {
                        n
                    };
                    (b.clone(), use_n)
                })
                .collect()
        };
        let timeout = self.abort_timeout();
        let futs = targets
            .into_iter()
            .map(|(b, use_n)| async move { self.command(&b, "abort", Some(json!({"n": use_n})), timeout).await });
        let _ = join_all(futs).await;
    }

    pub fn order_restart(&self, b: &BackendSpec, reason: &str, n: u64) -> bool {
        let box_name = self.box_of(b);
        self.host.invalidate_prompt_credits(std::slice::from_ref(&b.name));
        let path = self.path(&format!("restart.{box_name}"));
        let content = format!("ts={}\nn={n}\nreason={reason}\n", unix_now_s() as u64);
        match write_atomic_if_absent(&path, &content) {
            Ok(true) => {
                {
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.restarts_ordered = inner.restarts_ordered.saturating_add(1);
                }
                self.host.log_event(json!({
                    "ts": unix_now_s(),
                    "event": "restart_ordered",
                    "box": box_name,
                    "reason": reason,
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

    async fn fall_mixed(&self, reason: &str) {
        let n = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let n = inner.n;
            inner.drain_since = None;
            for b in &self.backends {
                inner.recovery_needed.insert(b.name.clone());
            }
            inner.mixed_falls = inner.mixed_falls.saturating_add(1);
            n
        };
        self.set_layout("tp1", None, false);
        self.record_failure(reason);
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "switch_failed",
            "level": "warn",
            "N": n,
            "reason": reason,
        }));
        self.abort_all(n, true).await;
        self.admission.release_all();
    }

    /// Notify controller that the TP4 leader stalled (called by `ProgressWatchdog`).
    pub async fn leader_stalled_async(&self, reason: &str) {
        if self.grouped() {
            if let Some(StallScope::Group { name, n }) = self.stall_scope(&self.leader_name) {
                let _ = self.group_stalled(&self.leader_name, &name, n, reason, || {}).await;
            }
            return;
        }
        let _guard = self.tick_lock.lock().await;
        let (mode, n) = self.layout_mode_n();
        if mode != "tp4" {
            return;
        }
        if let Some(leader) = self.backends.iter().find(|b| b.name == self.leader_name) {
            self.order_restart(leader, &format!("leader_stall: {reason}"), n);
        }
        self.fall_mixed(&format!("mixed: leader stall: {reason}")).await;
    }

    /// Synchronous entry point compatible with `ClusterApi::leader_stalled`.
    pub fn leader_stalled(self: &Arc<Self>, reason: &str) {
        if self.grouped() {
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                return;
            };
            let me = Arc::clone(self);
            let reason_owned = reason.to_string();
            handle.spawn(async move {
                me.leader_stalled_async(&reason_owned).await;
            });
            return;
        }
        let (mode, n) = self.layout_mode_n();
        if mode != "tp4" {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let me = Arc::clone(self);
            let reason_owned = reason.to_string();
            handle.spawn(async move {
                me.leader_stalled_async(&reason_owned).await;
            });
        } else {
            if let Some(leader) = self.backends.iter().find(|b| b.name == self.leader_name) {
                self.order_restart(leader, &format!("leader_stall: {reason}"), n);
            }
            {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.drain_since = None;
                for b in &self.backends {
                    inner.recovery_needed.insert(b.name.clone());
                }
                inner.mixed_falls = inner.mixed_falls.saturating_add(1);
            }
            self.set_layout("tp1", None, false);
            self.record_failure(&format!("mixed: leader stall: {reason}"));
            self.admission.release_all();
        }
    }

    async fn fence(&self) {
        let late: Vec<(BackendSpec, u64)> = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            self.backends
                .iter()
                .filter_map(|b| {
                    let floor = self.fence_floor(&inner, &b.name)?;
                    let rep = inner.reports.get(&b.name)?;
                    if rep.high_water < floor && rep.state != "formed" && rep.state != "releasing" {
                        Some((b.clone(), floor.max(rep.n)))
                    } else {
                        None
                    }
                })
                .collect()
        };
        if !late.is_empty() {
            let timeout = Duration::from_secs_f64(self.tuning.drain_s.max(0.1));
            let futs = late
                .into_iter()
                .map(|(b, n)| async move { self.command(&b, "abort", Some(json!({"n": n})), timeout).await });
            let _ = join_all(futs).await;
        }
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
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for b in &self.backends {
                if grouped && self.in_transition_or_group(&inner, &b.name) {
                    continue;
                }
                let rep = inner.reports.get(&b.name).cloned();
                let misses = inner.misses.get(&b.name).copied().unwrap_or(0);
                let missing = misses >= self.tuning.miss_limit;
                let needs_rec = inner.recovery_needed.contains(&b.name);
                if rep.is_none() && !needs_rec {
                    continue;
                }
                if missing && !needs_rec {
                    continue;
                }
                if let Some(ref r) = rep {
                    if !missing && !r.quarantined && OK_STATES.contains(&r.state.as_str()) && r.mode == "tp1" {
                        to_finish.push(b.name.clone());
                        continue;
                    }
                }
                let since = *inner.abort_since.entry(b.name.clone()).or_insert(now);
                if needs_rec {
                    if let Some(ref r) = rep {
                        if r.quarantined {
                            to_restart.push((b.clone(), "quarantined"));
                        } else if now - since >= self.tuning.abort_silent_s {
                            to_restart.push((b.clone(), "no tp1 report after abort"));
                        }
                    } else if now - since >= self.tuning.abort_silent_s {
                        to_restart.push((b.clone(), "no tp1 report after abort"));
                    }
                }
                if let Some(ref r) = rep {
                    if r.n > 0 && !missing {
                        // A member already back in TP1 has nothing left to abort: only a restart clears it.
                        if grouped && r.mode == "tp1" && OK_STATES.contains(&r.state.as_str()) {
                            inner.recovery_needed.insert(b.name.clone());
                        } else {
                            to_resend.push((b.clone(), r.n));
                        }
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
        if !to_resend.is_empty() {
            let timeout = Duration::from_secs_f64(self.tuning.drain_s.max(0.1));
            let futs = to_resend
                .into_iter()
                .map(|(b, n)| async move { self.command(&b, "abort", Some(json!({"n": n})), timeout).await });
            let _ = join_all(futs).await;
        }
    }

    /// Check the boxes one formation would touch: every backend, or only `group`'s members.
    async fn preflight(&self, group: Option<&SwitchGroup>) -> Result<(), (String, Value)> {
        self.poll_targets(group).await;
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.fit_to_form(&inner, group, true)
    }

    /// Whether the targets could form `group` on their latest reports: floor, support,
    /// memory and clock skew. `verified_tp1` adds the check that each one is open TP1 now;
    /// without it the same test runs while the targets still serve another layout.
    fn fit_to_form(
        &self,
        inner: &SwitchInner,
        group: Option<&SwitchGroup>,
        verified_tp1: bool,
    ) -> Result<(), (String, Value)> {
        let targets = self.targets(group);
        let floor = match group {
            Some(g) => self.width_floor_mib(g.size()),
            None => self.read_floor_mib(),
        };
        let floor_mib = match floor {
            Ok(v) if v > 0 => v,
            _ => return Err(("memory".to_string(), json!({}))),
        };
        if targets
            .iter()
            .any(|b| inner.supported.get(&b.name).copied().flatten() != Some(true))
        {
            return Err(("unsupported".to_string(), json!({})));
        }
        if verified_tp1
            && targets.iter().any(|b| {
                !inner.last_poll_ok.get(&b.name).copied().unwrap_or(false) || !self.box_open(inner, b)
            })
        {
            return Err(("state".to_string(), json!({})));
        }
        if targets.iter().any(|b| {
            inner
                .reports
                .get(&b.name)
                .and_then(|r| r.room_mib)
                .is_none_or(|room| room < floor_mib)
        }) {
            return Err(("memory".to_string(), json!({})));
        }
        let mut offsets_map = serde_json::Map::new();
        let mut vals = Vec::with_capacity(targets.len());
        for b in &targets {
            let off = inner.offsets_ms.get(&b.name).copied().flatten();
            offsets_map.insert(
                self.box_of(b),
                off.map(Value::from).unwrap_or(Value::Null),
            );
            let Some(v) = off else {
                return Err(("skew".to_string(), json!({"offsets_ms": offsets_map})));
            };
            vals.push(v);
        }
        let min_o = vals.iter().copied().fold(f64::INFINITY, f64::min);
        let max_o = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        if max_o - min_o > self.tuning.skew_ms {
            return Err(("skew".to_string(), json!({"offsets_ms": offsets_map})));
        }
        if group.is_some() && !vals.iter().all(|offset| self.deadline_reaches(*offset)) {
            return Err(("skew".to_string(), json!({"offsets_ms": offsets_map})));
        }
        if group.is_some() {
            let boxes: Vec<String> = targets.iter().map(|b| self.box_of(b)).collect();
            if let Some(missing) = self.rdma_topology.missing_mesh_pairs(&boxes) {
                return Err((
                    "rdma_mesh".to_string(),
                    json!({"missing_pairs": missing}),
                ));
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
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.manual_width == Some(1) {
                return Err("superseded:manual");
            }
            if inner.generation > start_gen.saturating_add(1) || inner.mode != "tp1" {
                return Err("generation_changed");
            }
            inner.mode = "tp4".to_string();
            inner.n = n;
            inner.since = unix_now_s();
            inner.generation = inner.generation.saturating_add(1);
            inner.switches_up = inner.switches_up.saturating_add(1);
        }
        let followers: Vec<String> = self
            .backends
            .iter()
            .filter(|b| b.name != self.leader_name)
            .map(|b| b.name.clone())
            .collect();
        self.host.invalidate_prompt_credits(&followers);
        if self.any_admitted_healthy() {
            self.admission.release_recovery();
        }
        self.admission.notify_all();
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
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.skipped_count = inner.skipped_count.saturating_add(1);
            }
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_skipped",
                "reason": reason,
                "extra": extra,
            }));
            return format!("skipped:{reason}");
        }

        let Some(leader) = self
            .backends
            .iter()
            .find(|b| b.name == self.leader_name)
            .or_else(|| self.backends.first())
            .cloned()
        else {
            return "skipped:empty".to_string();
        };
        let pre = self.host.preimport(&leader, self.tuning.preimport_s).await;

        if self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .manual_width
            == Some(1)
        {
            return "superseded:manual".to_string();
        }

        let total_inflight = self.host.total_inflight();
        if !self.admission.begin_hold_if_idle(total_inflight) {
            return "busy".to_string();
        }

        self.set_phase("up");
        let t0 = unix_now_s();
        let (n, start_gen) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (inner.next_n(), inner.generation)
        };

        if !self.write_switch_n(n) {
            self.admission.release_all();
            self.set_phase("idle");
            return "failed:switch_n".to_string();
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.last_attempt = n;
        }

        // Carbon finding #4: quiesce persistent RDMA QPs AFTER begin_hold_if_idle and BEFORE drain/form.
        self.quiesce_rdma_all().await;

        let cancelled_before_form = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .manual_width
            == Some(1);
        let (mut ok, mut why, t1, per_box) = if cancelled_before_form {
            (false, "superseded:manual".to_string(), None, json!({}))
        } else {
            self.form_group(n, None, None).await
        };

        if ok {
            if let Err(reason) = self.commit_tp4_if_allowed(n, start_gen) {
                ok = false;
                why = reason.to_string();
            }
        }

        if !ok {
            let names: Vec<String> = self.backends.iter().map(|b| b.name.clone()).collect();
            self.host.invalidate_prompt_credits(&names);
            self.abort_all(n, false).await;
            self.poll_all().await;
        }

        let t3 = unix_now_s();
        self.admission.release_all();
        self.set_phase("idle");
        self.finish_record(n, "tp1", "tp4", "policy", ok, &why, t0, t1, t3, per_box, Some(pre), None);

        if ok {
            "ok".to_string()
        } else if why == "stale" || why == "superseded:manual" {
            why
        } else {
            self.record_failure(&why);
            format!("failed:{why}")
        }
    }

    /// Drain, form and verify attempt `n`: all backends as TP4, or `group`'s members when given.
    /// Drain the targets and form them. With a `budget`, the drain takes only the time the
    /// hold has to spare ahead of the formation, and a formation that no longer fits is not sent.
    async fn form_group(
        &self,
        n: u64,
        group: Option<&SwitchGroup>,
        budget: Option<&HoldBudget>,
    ) -> (bool, String, Option<f64>, Value) {
        let targets = self.targets(group);
        let verb = if group.is_some() { "form" } else { "tp4" };
        let mut per_box = serde_json::Map::new();
        let need = self.formation_need();
        let spare = |want: Duration| budget.map_or(want, |b| want.min(b.spare(need)));
        let drain_timeout = spare(Duration::from_secs_f64((self.tuning.drain_s + 0.5).max(0.2)));
        if budget.is_some() && drain_timeout < DRAIN_RESPONSE_MARGIN {
            return (false, DEFERRED_BUDGET.to_string(), None, Value::Object(per_box));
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
                let ms = (t.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
                (b.name.clone(), st, obj, ms)
            }
        });
        let drain_results = join_all(drain_futs).await;

        let mut bad = Vec::new();
        for (name, st, obj, ms) in drain_results {
            per_box.insert(name.clone(), json!({"drain_ms": ms}));
            if st == 409 {
                if let Some(ref v) = obj {
                    if v.get("reason").and_then(|r| r.as_str()) == Some("stale") {
                        if let Some(hw) = v.get("high_water").and_then(|h| h.as_u64()) {
                            if hw >= n {
                                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                                inner.max_seen = inner.max_seen.max(hw);
                                return (false, "stale".to_string(), None, Value::Object(per_box));
                            }
                        }
                    }
                }
            }
            let clean = st == 200 && obj.as_ref().is_some_and(drained_clean);
            if !clean {
                bad.push(name);
            }
        }
        if !bad.is_empty() {
            bad.sort();
            return (
                false,
                format!("drain:{}", bad.join(",")),
                None,
                Value::Object(per_box),
            );
        }

        if budget.is_some_and(|b| b.left() < need) {
            return (false, DEFERRED_BUDGET.to_string(), None, Value::Object(per_box));
        }

        let t1 = unix_now_s();
        let form_dur = Duration::from_millis(self.tuning.formation_deadline_ms);
        let mono_deadline = Instant::now() + form_dur;
        let epoch_ms = (t1 * 1000.0).round() as u64 + self.tuning.formation_deadline_ms;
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
            .cloned()
        else {
            return (false, "empty".to_string(), Some(t1), Value::Object(per_box));
        };
        let payload_for = |rank: usize| match group {
            Some(g) => self.form_payload(g, n, rank, epoch_ms),
            None => json!({"n": n, "deadline_ms": epoch_ms}),
        };

        let tp4_t = Instant::now();
        let (tp4_st, _) = self.command(&leader, verb, Some(payload_for(0)), left()).await;
        let tp4_ms = (tp4_t.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
        if let Some(entry) = per_box.get_mut(&leader.name).and_then(|v| v.as_object_mut()) {
            entry.insert(format!("{verb}_ms"), json!(tp4_ms));
        }
        if tp4_st != 200 {
            return (
                false,
                format!("{verb}:{}:{tp4_st}", leader.name),
                Some(t1),
                Value::Object(per_box),
            );
        }

        let followers: Vec<(usize, BackendSpec)> = targets
            .iter()
            .enumerate()
            .filter(|(_, b)| b.name != leader.name)
            .map(|(rank, b)| (rank, b.clone()))
            .collect();
        let join_timeout = left();
        let join_futs = followers.into_iter().map(|(rank, b)| {
            let payload = payload_for(rank);
            async move {
                let t = Instant::now();
                let (st, _) = self.command(&b, "join", Some(payload), join_timeout).await;
                let ms = (t.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
                (b.name, st, ms)
            }
        });
        let join_results = join_all(join_futs).await;
        let mut failed_joins = Vec::new();
        for (name, st, ms) in join_results {
            if let Some(entry) = per_box.get_mut(&name).and_then(|v| v.as_object_mut()) {
                entry.insert("join_ms".to_string(), json!(ms));
            }
            if st != 200 {
                failed_joins.push(name);
            }
        }
        if !failed_joins.is_empty() {
            failed_joins.sort();
            return (
                false,
                format!("join:{}", failed_joins.join(",")),
                Some(t1),
                Value::Object(per_box),
            );
        }

        // Await formed across all backends (verifying roles, non-quarantined, and fresh polls).
        loop {
            let polled_all = self.poll_targets_before(group, budget.map(|_| poll_deadline)).await;
            if polled_all {
                let formed = {
                    let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    let fault = match group {
                        Some(g) => self.fresh_group_fault(&inner, g, n),
                        None => Self::tp4_fault_inner(
                            &inner,
                            &self.backends,
                            &self.leader_name,
                            self.tuning.miss_limit,
                            n,
                            |b| self.box_of(b),
                        ),
                    };
                    fault.is_none()
                };
                if formed {
                    return (true, "ok".to_string(), Some(t1), Value::Object(per_box));
                }
            }
            if Instant::now() >= poll_deadline {
                return (
                    false,
                    "formation_deadline".to_string(),
                    Some(t1),
                    Value::Object(per_box),
                );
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
            return held;
        }

        self.set_phase("down");
        let t0 = unix_now_s();
        let n = self.layout_mode_n().1;
        let Some(leader) = self
            .backends
            .iter()
            .find(|b| b.name == self.leader_name)
            .or_else(|| self.backends.first())
            .cloned()
        else {
            self.admission.release_all();
            self.set_phase("idle");
            return "skipped:empty".to_string();
        };

        let (status, _) = self
            .command(
                &leader,
                "tp1",
                Some(json!({"n": n})),
                Duration::from_secs_f64(self.tuning.down_s.max(0.1)),
            )
            .await;
        if status != 200 {
            self.set_layout("tp1", None, false);
            self.abort_all(n, true).await;
            self.admission.release_all();
            self.set_phase("idle");
            let t3 = unix_now_s();
            self.finish_record(
                n,
                "tp4",
                "tp1",
                reason,
                false,
                &format!("tp1_refused:{status}"),
                t0,
                Some(t0),
                t3,
                json!({}),
                None,
                None,
            );
            self.record_failure("tp1 refused");
            return format!("failed:tp1:{status}");
        }

        let missing = self.await_released(n).await;
        for name in &missing {
            if let Some(b) = self.backends.iter().find(|b| &b.name == name) {
                self.host.mark_backend_down(&b.name);
                let _ = self
                    .command(b, "abort", Some(json!({"n": n})), Duration::from_millis(500))
                    .await;
                self.order_restart(b, &format!("no released {n} report"), n);
            }
        }
        let preserve_leader = !missing.iter().any(|m| m == &leader.name);
        self.set_layout("tp1", None, preserve_leader);
        let t3 = unix_now_s();
        self.admission.release_all();
        self.set_phase("idle");

        let ok = missing.is_empty();
        if ok {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.switches_down = inner.switches_down.saturating_add(1);
        } else {
            self.record_failure("release");
        }
        let why = if ok {
            "ok".to_string()
        } else {
            format!("release:{}", missing.join(","))
        };
        self.finish_record(n, "tp4", "tp1", reason, ok, &why, t0, Some(t0), t3, json!({}), None, None);
        if ok {
            "ok".to_string()
        } else {
            format!("partial:{}", missing.join(","))
        }
    }

    fn hold_for_down(&self, reason: &str) -> String {
        let now = (self.clock)();
        let drain_since = {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain_since
        };
        if drain_since.is_none() {
            if self.admission.begin_hold_if_idle(self.host.total_inflight()) {
                return "ok".to_string();
            }
            let retry_blocked = {
                let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                now < inner.drain_retry_at
            };
            if retry_blocked {
                return "busy".to_string();
            }
            self.admission.begin_down_drain();
            {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.drain_since = Some(now);
            }
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "down_drain",
                "phase": "start",
                "reason": reason,
            }));
            return "draining".to_string();
        }

        let since = drain_since.unwrap();
        if self.host.total_inflight() == 0 {
            {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.drain_since = None;
            }
            let ms = ((now - since).max(0.0) * 1000.0) as u64;
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "down_drain",
                "phase": "end",
                "outcome": "idle",
                "reason": reason,
                "ms": ms,
            }));
            return "ok".to_string();
        }
        if now - since < self.config.down_drain_s {
            return "draining".to_string();
        }
        self.release_drain("timeout", Some(reason), self.config.calm_s);
        "drain_timeout".to_string()
    }

    fn release_drain(&self, outcome: &str, reason: Option<&str>, retry_after: f64) {
        let now = (self.clock)();
        let since = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let prev = inner.drain_since.take();
            if prev.is_some() {
                inner.drain_retry_at = now + retry_after;
            }
            prev
        };
        if let Some(s) = since {
            let ms = ((now - s).max(0.0) * 1000.0) as u64;
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "down_drain",
                "phase": "end",
                "outcome": outcome,
                "reason": reason,
                "ms": ms,
            }));
            self.admission.release_all();
        }
    }

    async fn await_released(&self, n: u64) -> Vec<String> {
        self.await_released_of(None, n, None).await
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
            if polled_all {
                any_poll_finished = true;
            }
            let missing: Vec<String> = {
                let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                targets
                    .iter()
                    .filter(|b| {
                        let current = inner.last_poll_ok.get(&b.name).copied().unwrap_or(false);
                        !inner.reports.get(&b.name).is_some_and(|r| {
                            let plain_tp1 = group.is_none() || (r.group.is_none() && r.role == "none");
                            current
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

    #[allow(clippy::too_many_arguments)]
    fn finish_record(
        &self,
        n: u64,
        src: &str,
        dst: &str,
        reason: &str,
        ok: bool,
        why: &str,
        t0: f64,
        t1: Option<f64>,
        t3: f64,
        per_box: Value,
        pre: Option<Value>,
        group: Option<&str>,
    ) {
        let outcome = if ok { "ok" } else { why };
        let t1_t3_ms = t1.map(|s| ((t3 - s) * 1000.0 * 10.0).round() / 10.0);
        let mut rec = json!({
            "ts": unix_now_s(),
            "event": "switch",
            "N": n,
            "from": src,
            "to": dst,
            "reason": reason,
            "outcome": outcome,
            "t0": (t0 * 1000.0).round() / 1000.0,
            "t1": t1.map(|v| (v * 1000.0).round() / 1000.0),
            "t3": (t3 * 1000.0).round() / 1000.0,
            "t1_t3_ms": t1_t3_ms,
            "per_box_ms": per_box,
        });
        if let Some(p) = pre {
            rec.as_object_mut()
                .unwrap()
                .insert("preimport".to_string(), p);
        }
        if let Some(g) = group {
            rec.as_object_mut()
                .unwrap()
                .insert("group".to_string(), json!(g));
        }
        if !ok {
            rec.as_object_mut()
                .unwrap()
                .insert("level".to_string(), json!("warn"));
        }
        let hist_entry = json!({
            "N": n,
            "from": src,
            "to": dst,
            "reason": reason,
            "outcome": outcome,
            "t0": rec["t0"],
            "t3": rec["t3"],
            "t1_t3_ms": t1_t3_ms,
        });
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.history.len() >= 10 {
                inner.history.pop_front();
            }
            inner.history.push_back(hist_entry);
        }
        self.host.log_event(rec);
        if !ok {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "switch_failed",
                "level": "warn",
                "N": n,
                "reason": why,
            }));
        }
    }

    fn sync_pin_state(&self) {
        if self.pin_on_disk() {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let changed = inner.unwritten_pin.is_some();
            inner.pin_persisted = true;
            inner.unwritten_pin = None;
            if changed {
                drop(inner);
                self.admission.notify_all();
            }
        } else {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.pin_persisted {
                inner.pin_persisted = false;
                inner.failures.clear();
                inner.backoff_until = 0.0;
                inner.group_backoff.clear();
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
            let (concurrent, manual_width) = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.applied_manual_epoch = inner.manual_epoch;
                if inner.manual_width.is_none() {
                    inner.concurrent = inner.concurrent || peak >= 2;
                } else {
                    inner.concurrent = false;
                }
                (inner.concurrent, inner.manual_width)
            };
            let reason = self
                .down_reason(prompt_reason.as_deref(), switch_on, any_bd, concurrent)
                .or_else(|| (manual_width == Some(1)).then(|| "manual".to_string()));
            let Some(reason) = reason else {
                self.release_drain("cleared", None, 0.0);
                return;
            };
            let res = self.run_down(&reason).await;
            if res == "ok" && concurrent {
                let calm_until = (self.clock)() + self.config.calm_s;
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.calm_until = calm_until;
            }
            return;
        }

        self.release_drain("left_tp4", None, 0.0);

        let total_inflight = self.host.total_inflight();
        let now = (self.clock)();
        let ready = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.concurrent = false;
            let epoch_changed = inner.applied_manual_epoch != inner.manual_epoch;
            inner.applied_manual_epoch = inner.manual_epoch;
            if self
                .up_blocker(&inner, total_inflight, switch_on, any_bd)
                .is_some()
            {
                inner.idle_since = None;
                false
            } else if inner.manual_width == Some(4) || epoch_changed {
                inner.idle_since = None;
                true
            } else {
                let since = *inner.idle_since.get_or_insert(now);
                if now - since < self.config.up_stable_s {
                    false
                } else {
                    inner.idle_since = None;
                    true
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
        let adopted = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .adopted;
        if !adopted {
            return;
        }
        if self.layout_mode_n().0 == "tp4" {
            if let Some(reason) = self.tp4_fault(None) {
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
        struct PromptWaiterGuard<'a> {
            inner: &'a Mutex<SwitchInner>,
            active: bool,
        }
        impl Drop for PromptWaiterGuard<'_> {
            fn drop(&mut self) {
                if self.active {
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.prompt_waiters = inner.prompt_waiters.saturating_sub(1);
                }
            }
        }

        let mut total_held_ms: u64 = 0;
        let mut saw_tp1_wait = false;

        loop {
            let (effective_reason, _guard) = if prompt_reason.is_some() {
                let mut stay = false;
                let guard = {
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if inner.mode == "tp4" {
                        inner.prompt_waiters = inner.prompt_waiters.saturating_add(1);
                        Some(PromptWaiterGuard {
                            inner: &self.inner,
                            active: true,
                        })
                    } else {
                        stay = true;
                        None
                    }
                };
                if stay {
                    self.stay_tp1();
                    (None, None)
                } else {
                    (prompt_reason.clone(), guard)
                }
            } else {
                (None, None)
            };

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

    fn base_stats(&self) -> Value {
        let total_inflight = self.host.total_inflight();
        let any_bd = self.any_borrowed_or_drained();
        let now = (self.clock)();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let switch_on = self.switch_on_with_inner(&inner);
        let blocker = self.up_blocker(&inner, total_inflight, switch_on, any_bd);

        let mut boxes = serde_json::Map::new();
        for b in &self.backends {
            let box_name = self.box_of(b);
            let rep = inner.reports.get(&b.name);
            let entry = json!({
                "mode": rep.map(|r| r.mode.as_str()),
                "N": rep.map(|r| r.n),
                "hw": rep.map(|r| r.high_water),
                "role": rep.map(|r| r.role.as_str()),
                "state": rep.map(|r| r.state.as_str()),
                "supported": inner.supported.get(&b.name).copied().flatten(),
                "poll_ok": inner.last_poll_ok.get(&b.name).copied().unwrap_or(false),
                "misses": inner.misses.get(&b.name).copied().unwrap_or(0),
                "offset_ms": inner.offsets_ms.get(&b.name).copied().flatten(),
                "room_mib": rep.and_then(|r| r.room_mib),
                "quarantined": rep.map(|r| r.quarantined),
                "admitting": rep.map(|r| r.admitting),
                "in_flight": rep.map(|r| r.in_flight),
            });
            boxes.insert(box_name, entry);
        }

        let backoff = if now < inner.backoff_until {
            json!(inner.backoff_until)
        } else {
            Value::Null
        };
        let calm = if now < inner.calm_until {
            json!(inner.calm_until)
        } else {
            Value::Null
        };

        json!({
            "mode": inner.mode,
            "manual_mode": Self::manual_mode_label(inner.manual_width),
            "available_modes": self.supported_modes(),
            "N": inner.n,
            "state": inner.phase_state,
            "leader": self.leader_name,
            "up_blocker": blocker,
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
        let mut found_groups = Vec::new();
        for line in content.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("groups=") {
                for g in rest.replace(' ', ",").split(',') {
                    let g = g.trim();
                    if !g.is_empty() {
                        found_groups.push(g.to_string());
                    }
                }
            }
        }
        if found_groups.is_empty() {
            if let Some(suffix) = name.strip_prefix("borrow.") {
                if !suffix.is_empty() {
                    out.insert(suffix.to_string());
                }
            }
        } else {
            out.extend(found_groups);
        }
    }
    out
}

pub(crate) fn write_atomic_with_mode(path: &Path, text: &str, mode: u32) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create_dir_all: {e}"))?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_file_name(format!(
        "{}.tmp.{}.{}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id(),
        seq
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(mode)
        .open(&tmp)
        .map_err(|e| format!("open tmp: {e}"))?;
    file.set_permissions(std::fs::Permissions::from_mode(mode))
        .map_err(|e| format!("chmod tmp: {e}"))?;
    file.write_all(text.as_bytes())
        .map_err(|e| format!("write tmp: {e}"))?;
    file.sync_all().map_err(|e| format!("sync tmp: {e}"))?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("rename: {e}")
    })
}

/// Atomically create `path` only if it does not already exist (`Ok(false)` if already present).
pub(crate) fn write_atomic_if_absent(path: &Path, text: &str) -> Result<bool, String> {
    if path.exists() {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create_dir_all: {e}"))?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_file_name(format!(
        "{}.tmp.{}.{}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id(),
        seq
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(&tmp)
        .map_err(|e| format!("open tmp: {e}"))?;
        file.write_all(text.as_bytes())
        .map_err(|e| format!("write tmp: {e}"))?;
    file.sync_all().map_err(|e| format!("sync tmp: {e}"))?;
    drop(file);
    match std::fs::hard_link(&tmp, path) {
        Ok(()) => {
            let _ = std::fs::remove_file(&tmp);
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = std::fs::remove_file(&tmp);
            Ok(false)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(format!("hard_link: {e}"))
        }
    }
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
        events: Mutex<Vec<Value>>,
    }

    impl TestHost {
        fn new() -> Self {
            Self {
                inflight: AtomicU64::new(0),
                gen_peak: AtomicU64::new(0),
                down: Mutex::new(HashSet::new()),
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
            backoff_s: 120.0,
            hold_max_s: 4.5,
            down_drain_s: 60.0,
            recover_hold_s: 120.0,
            recover_hold_max: 32,
            tp4_floor_mib: 16384,
            hold_s: 30.0,
            tp2_floor_mib: 16384,
            groups: None,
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
}

#[path = "switcher_groups.rs"]
mod groups;
pub use groups::StallScope;

#[cfg(test)]
#[path = "switcher_group_tests.rs"]
mod group_tests;
