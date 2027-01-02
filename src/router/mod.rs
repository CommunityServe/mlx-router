//! Sticky conversation routing, backend health probing, refusal re-homing, and traffic windows.

pub mod sticky;
pub mod windows;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use crate::util::{any_true, emit_structured_log, error_chain, join_all, round_dp};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::body::Bytes;
use hyper::header;
use hyper::Request;
use hyper_util::rt::TokioIo;
use indexmap::{IndexMap, IndexSet};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;

use crate::types::{unix_now_s, BackendSpec, ClusterApi, NoopCluster, PromptCredit};
use sticky::StickyStore;
use windows::{TrafficRecord, HISTORY_MAX};

pub const CONNECT_S: f64 = 5.0;
pub const DOWN_S: f64 = 30.0;
pub const PROBE_TTL_S: f64 = 3.0;
pub const SESSION_S: f64 = 600.0;
pub const ACTIVE_S: f64 = 120.0;
pub const PROMPT_CREDIT_S: f64 = 300.0;
pub const CONV_PER_KEY: usize = 8;

use crate::util::MEMORY_REFUSAL_REASONS;

pub const GENERATION_PATHS: &[&str] = &[
    "/v1/chat/completions",
    "/v1/completions",
    "/v1/messages",
    "/v1/responses",
];

pub const CHAT_CACHE_FIELDS: &[&str] = &[
    "model",
    "tools",
    "tool_choice",
    "response_format",
    "enable_thinking",
    "reasoning_effort",
    "reasoning_budget_tokens",
    "chat_template_kwargs",
    "continue_final_message",
    "kv_quant",
    "ablation",
    "modalities",
];

pub type ClockFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Insert `key` as the most recently used entry of `map`, evicting oldest entries above `cap`.
fn lru_put<V>(map: &mut IndexMap<String, V>, key: &str, val: V, cap: usize) {
    map.shift_remove(key);
    map.insert(key.to_string(), val);
    while map.len() > cap {
        map.shift_remove_index(0);
    }
}

/// `lru_put` for a set: `sid` becomes the newest member and the oldest above `cap` drop.
fn lru_tag(set: &mut IndexSet<String>, sid: &str, cap: usize) {
    set.shift_remove(sid);
    set.insert(sid.to_string());
    while set.len() > cap {
        set.shift_remove_index(0);
    }
}

/// Deterministic `<key>.<tip prefix>` branch SID, or a unique one when `taken`.
fn alloc_branch_sid(key: &str, tip: &str, taken: impl Fn(&str) -> bool) -> String {
    let det = format!("{key}.{}", &tip[..8.min(tip.len())]);
    if taken(&det) {
        format!("{key}.{}", uuid_hex_8())
    } else {
        det
    }
}

/// Tokens of the unexpired prompt credit recorded for `box_name`, or 0.
fn live_credit_tokens(
    prompts: &HashMap<String, PromptCreditEntry>,
    box_name: &str,
    now: f64,
) -> usize {
    prompts
        .get(box_name)
        .filter(|e| (0.0..PROMPT_CREDIT_S).contains(&(now - e.ts)))
        .map_or(0, |e| e.credit.tokens)
}

/// Per-backend request counters, serialized in v1 key order.
#[derive(Default, Clone, Copy)]
struct Counters {
    inflight: u64,
    routed: u64,
    failed: u64,
    cut: u64,
    refused: u64,
    s2xx: u64,
    s4xx: u64,
    s5xx: u64,
}

impl Counters {
    fn of(b: &BackendState) -> Self {
        Self {
            inflight: b.inflight,
            routed: b.routed,
            failed: b.failed,
            cut: b.cut,
            refused: b.refused,
            s2xx: b.s2xx,
            s4xx: b.s4xx,
            s5xx: b.s5xx,
        }
    }

    fn insert_into(&self, m: &mut Map<String, Value>) {
        for (k, v) in [
            ("inflight", self.inflight),
            ("routed", self.routed),
            ("failed", self.failed),
            ("cut", self.cut),
            ("refused", self.refused),
            ("s2xx", self.s2xx),
            ("s4xx", self.s4xx),
            ("s5xx", self.s5xx),
        ] {
            m.insert(k.into(), Value::from(v));
        }
    }
}

impl std::ops::AddAssign for Counters {
    fn add_assign(&mut self, o: Self) {
        self.inflight += o.inflight;
        self.routed += o.routed;
        self.failed += o.failed;
        self.cut += o.cut;
        self.refused += o.refused;
        self.s2xx += o.s2xx;
        self.s4xx += o.s4xx;
        self.s5xx += o.s5xx;
    }
}

/// Abstract health prober so tests can inject deterministic health responses without sockets.
#[async_trait]
pub trait HealthProber: Send + Sync {
    async fn probe(&self, backend: &BackendSpec) -> Result<(), String>;
}

/// Default HTTP `/health` prober.
#[derive(Debug, Default)]
pub struct HttpHealthProber {
    pub timeout: Duration,
}

#[async_trait]
impl HealthProber for HttpHealthProber {
    async fn probe(&self, backend: &BackendSpec) -> Result<(), String> {
        let timeout = if self.timeout.is_zero() {
            Duration::from_secs(3)
        } else {
            self.timeout
        };
        probe_health(backend, timeout).await
    }
}

/// What the router currently knows about a backend's `/health`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Reachability {
    Unprobed,
    /// Last probe result, trusted until `until`.
    Cached { ok: bool, until: f64 },
    /// Failure cooldown; expired cooldowns are probed again.
    Down { until: f64 },
    /// Intentionally sleeping via `IdleSleepController`; stays down without probing until woken.
    Sleeping,
}

/// Uncached prompt-token threshold above which a request is treated as a long prefill for
/// phase-aware backend routing (`>= 5k` tokens avoid interleaving with active decoders).
pub const LONG_PREFILL_TOKENS: usize = 5_000;

/// Routing phase hint for separating long prefills from active decodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefillHint {
    ShortOrDecode,
    LongPrefill,
}

const PHASE_NONE: u8 = 0;
const PHASE_LONG_PREFILL: u8 = 1;
const PHASE_DECODING: u8 = 2;
const PHASE_DROPPED: u8 = 3;

/// Live state and counters for a single configured backend.
#[derive(Debug, Clone)]
pub struct BackendState {
    pub spec: BackendSpec,
    pub inflight: u64,
    pub transfer_inflight: u64,
    pub prefilling_long: u64,
    pub decoding: u64,
    pub routed: u64,
    pub failed: u64,
    pub cut: u64,
    pub refused: u64,
    pub s2xx: u64,
    pub s4xx: u64,
    pub s5xx: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub reach: Reachability,
    pub unready_count: u64,
    pub cooldown_count: u64,
    pub last_error: Option<String>,
}

impl BackendState {
    pub fn new(spec: BackendSpec) -> Self {
        Self {
            spec,
            inflight: 0,
            transfer_inflight: 0,
            prefilling_long: 0,
            decoding: 0,
            routed: 0,
            failed: 0,
            cut: 0,
            refused: 0,
            s2xx: 0,
            s4xx: 0,
            s5xx: 0,
            bytes_in: 0,
            bytes_out: 0,
            reach: Reachability::Unprobed,
            unready_count: 0,
            cooldown_count: 0,
            last_error: None,
        }
    }

    /// True while a failure cooldown is running or the backend is intentionally sleeping.
    pub fn is_down(&self, now: f64) -> bool {
        matches!(self.reach, Reachability::Sleeping)
            || matches!(self.reach, Reachability::Down { until } if until > now)
    }

    /// Store the latest failure, logging it only when the text changes.
    fn note_error(&mut self, error: String) {
        if self.last_error.as_ref() == Some(&error) {
            return;
        }
        emit_structured_log(&serde_json::json!({
            "ts": crate::types::unix_now_s(),
            "event": "backend_error",
            "backend": self.spec.name,
            "at": self.spec.addr(),
            "error": error,
        }));
        self.last_error = Some(error);
    }

    fn clear_error(&mut self) {
        let Some(error) = self.last_error.take() else {
            return;
        };
        emit_structured_log(&serde_json::json!({
            "ts": crate::types::unix_now_s(),
            "event": "backend_recovered",
            "backend": self.spec.name,
            "at": self.spec.addr(),
            "after": error,
        }));
    }
}

/// Per-session message-chain checkpoint tracked inside `ConvEntry`.
#[derive(Debug, Clone)]
pub struct SessionEntry {
    pub count: usize,
    pub tip: String,
    pub tips: Vec<String>,
    pub committed_at: f64,
    pub backend: String,
}

/// How a sticky key counts toward active-session demand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionDemand {
    /// Non-chat keys: the key itself is one session.
    Single,
    /// Chat keys: counted per branch via `convs` + `inflight_branches`.
    ChatBranches,
}

/// The last state of a session record that a successful response vouched for.
#[derive(Debug, Clone)]
pub struct ConfirmedSession {
    pub ts: f64,
    pub backend: String,
    pub demand: SessionDemand,
    pub gen: u64,
}

/// Cooldown after a failed voluntary spill before trying to spill the same key off the same home again.
const SPILL_FAIL_COOLDOWN_S: f64 = 60.0;

#[derive(Debug, Clone)]
pub enum SessionStatus {
    /// Routed but not yet answered; `fallback` or `prev_home` is what a rollback restores.
    Provisional {
        demand: SessionDemand,
        fallback: Option<ConfirmedSession>,
        /// Prior sticky-table home when no confirmed `SessionRecord` existed (e.g. loaded from
        /// `sticky.json` or pruned after idle), so rollback never erases a warm home.
        prev_home: Option<String>,
    },
    Confirmed(SessionDemand),
}

/// Sticky-session record tracked in `RouterCore.sessions`.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub ts: f64,
    pub backend: String,
    pub status: SessionStatus,
    pub gen: u64,
}

impl SessionRecord {
    pub fn demand(&self) -> SessionDemand {
        match self.status {
            SessionStatus::Provisional { demand, .. } | SessionStatus::Confirmed(demand) => demand,
        }
    }

    fn last_confirmed(&self) -> Option<ConfirmedSession> {
        match &self.status {
            SessionStatus::Provisional { fallback, .. } => fallback.clone(),
            SessionStatus::Confirmed(demand) => Some(ConfirmedSession {
                ts: self.ts,
                backend: self.backend.clone(),
                demand: *demand,
                gen: self.gen,
            }),
        }
    }

    fn prev_home(&self) -> Option<&str> {
        match &self.status {
            SessionStatus::Provisional { prev_home, .. } => prev_home.as_deref(),
            SessionStatus::Confirmed(_) => None,
        }
    }

    fn confirm(&mut self) {
        self.status = SessionStatus::Confirmed(self.demand());
    }

    /// The session's KV cache now lives on `backend`, so a rollback must not return elsewhere.
    fn move_to(&mut self, backend: &str, gen: u64) {
        self.backend = backend.to_string();
        self.gen = gen;
        if let SessionStatus::Provisional {
            fallback,
            prev_home,
            ..
        } = &mut self.status
        {
            if let Some(prior) = fallback {
                prior.backend = backend.to_string();
            }
            if prev_home.is_some() {
                *prev_home = Some(backend.to_string());
            }
        }
    }
}

impl From<ConfirmedSession> for SessionRecord {
    fn from(c: ConfirmedSession) -> Self {
        Self {
            ts: c.ts,
            backend: c.backend,
            status: SessionStatus::Confirmed(c.demand),
            gen: c.gen,
        }
    }
}

/// Generation-checked rollback token for a provisional route claim in `table`/`sessions`.
#[derive(Debug, Clone)]
pub struct RouteClaim {
    gen: u64,
}

#[derive(Debug, Clone, PartialEq)]
enum BranchKind {
    /// A chat request without a `messages` array.
    Messageless,
    Chain { tip: String },
}

#[derive(Debug, Clone)]
struct InflightBranchEntry {
    kind: BranchKind,
    backend: String,
    backends: std::collections::BTreeMap<String, usize>,
}

impl InflightBranchEntry {
    fn runs_tip(&self, tip: &str) -> bool {
        matches!(&self.kind, BranchKind::Chain { tip: running } if running == tip)
    }
}

/// RAII guard tracking an in-flight admitted branch under `(key, sid)`.
/// Automatically decrements/removes the entry on Drop across retries, refusals, errors, and EOF.
pub struct InflightBranchGuard {
    router: Arc<Router>,
    key: String,
    sid: String,
    backend: String,
}

impl Drop for InflightBranchGuard {
    fn drop(&mut self) {
        let mut core = self.router.core.lock().expect("router core poisoned");
        core.leave_branch(&self.key, &self.sid, &self.backend);
    }
}

#[derive(Debug, Clone)]
struct PromptCreditEntry {
    credit: PromptCredit,
    ts: f64,
}

#[derive(Debug, Default)]
struct ConvEntry {
    sids: IndexMap<String, SessionEntry>,
    sent: Option<String>,
    tagged: IndexSet<String>,
    prompts: HashMap<String, HashMap<String, PromptCreditEntry>>,
}

/// Metadata persisted in `<sticky.file>.meta`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KeyMeta {
    pub last: f64,
    pub tokens: Option<u64>,
    #[serde(default)]
    pub group: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
}

/// `key -> backend` LRU whose `generation` moves with every change to its content or order, so
/// `StickyStore` can tell whether the file on disk is current.
#[derive(Debug, Default)]
struct StickyTable {
    homes: IndexMap<String, String>,
    generation: u64,
}

impl StickyTable {
    fn get(&self, key: &str) -> Option<&String> {
        self.homes.get(key)
    }

    fn set(&mut self, key: &str, backend: &str, cap: usize) {
        if self.homes.last().is_some_and(|(k, v)| k == key && v == backend) {
            return;
        }
        lru_put(&mut self.homes, key, backend.to_string(), cap);
        self.generation += 1;
    }

    /// Change an existing key's backend without refreshing its LRU position.
    fn retarget(&mut self, key: &str, backend: &str) {
        if let Some(home) = self.homes.get_mut(key) {
            *home = backend.to_string();
            self.generation += 1;
        }
    }

    fn remove(&mut self, key: &str) {
        if self.homes.shift_remove(key).is_some() {
            self.generation += 1;
        }
    }

    fn replace(&mut self, homes: IndexMap<String, String>) -> u64 {
        self.homes = homes;
        self.generation += 1;
        self.generation
    }
}

/// Read-only snapshot of `RouterCore` state for solver tick construction.
#[derive(Debug, Clone, PartialEq)]
pub struct RouterSolverSnapshot {
    pub now_s: f64,
    pub active_generations: usize,
    pub backend_inflight: BTreeMap<String, u64>,
    pub backend_healthy: BTreeMap<String, bool>,
    /// Live in-flight sticky requests `(key, backend, approx_tokens, last_ts)`.
    pub sticky_sessions: Vec<(String, String, Option<u64>, f64)>,
}

/// All mutable routing state protected by a single non-reentrant `Mutex<RouterCore>`.
pub struct RouterCore {
    pub backends: Vec<BackendState>,
    table: StickyTable,
    pub sessions: IndexMap<String, SessionRecord>,
    session_gen: u64,
    pub key_meta: IndexMap<String, KeyMeta>,
    pub key_meta_generation: u64,
    pub key_refusals: IndexMap<String, HashSet<String>>,
    convs: IndexMap<String, ConvEntry>,
    inflight_branches: HashMap<String, HashMap<String, InflightBranchEntry>>,
    spill_cooldown: HashMap<String, (String, f64)>,
    pub records: VecDeque<TrafficRecord>,
    pub total_bytes_in: u64,
    pub total_bytes_out: u64,
    pub credit_gen: u64,
    pub generating: usize,
    pub generating_peak: usize,
    sticky_size: usize,
    history_size: usize,
}

impl RouterCore {
    fn new(specs: Vec<BackendSpec>, sticky_size: usize, history_size: usize) -> Self {
        Self {
            backends: specs.into_iter().map(BackendState::new).collect(),
            table: StickyTable::default(),
            sessions: IndexMap::new(),
            session_gen: 1,
            key_meta: IndexMap::new(),
            key_meta_generation: 0,
            key_refusals: IndexMap::new(),
            convs: IndexMap::new(),
            inflight_branches: HashMap::new(),
            spill_cooldown: HashMap::new(),
            records: VecDeque::with_capacity(history_size.min(1024)),
            total_bytes_in: 0,
            total_bytes_out: 0,
            credit_gen: 1,
            generating: 0,
            generating_peak: 0,
            sticky_size,
            history_size,
        }
    }

    fn next_credit_gen(&mut self) -> u64 {
        let g = self.credit_gen;
        self.credit_gen = self.credit_gen.wrapping_add(1).max(1);
        g
    }

    fn next_session_gen(&mut self) -> u64 {
        let g = self.session_gen;
        self.session_gen = self.session_gen.wrapping_add(1).max(1);
        g
    }

    pub fn backend_mut(&mut self, name: &str) -> Option<&mut BackendState> {
        self.backends.iter_mut().find(|b| b.spec.name == name)
    }

    pub fn backend(&self, name: &str) -> Option<&BackendState> {
        self.backends.iter().find(|b| b.spec.name == name)
    }

    pub fn prune_sessions_locked(&mut self, now: f64) {
        let stale: Vec<String> = self
            .sessions
            .iter()
            .filter(|(k, rec)| now - rec.ts > SESSION_S && !self.has_inflight_branch_locked(k))
            .map(|(k, _)| k.clone())
            .collect();
        for k in stale {
            self.sessions.shift_remove(&k);
        }
        while self.sessions.len() > self.sticky_size {
            let victim = self
                .sessions
                .iter()
                .find(|(k, _)| !self.has_inflight_branch_locked(k))
                .map(|(k, _)| k.clone());
            match victim {
                Some(k) => {
                    self.sessions.shift_remove(&k);
                }
                None => break,
            }
        }
    }

    pub fn prune_records_locked(&mut self, now: f64) {
        while let Some(front) = self.records.front() {
            if now - front.ts <= 3600.0 {
                break;
            }
            self.records.pop_front();
        }
    }

    fn has_inflight_branch_locked(&self, key: &str) -> bool {
        self.inflight_branches.contains_key(key)
    }

    fn join_branch(&mut self, key: &str, sid: &str, backend: &str, kind: BranchKind) {
        let branches = self.inflight_branches.entry(key.to_string()).or_default();
        let Some(entry) = branches.get_mut(sid) else {
            let mut backends = std::collections::BTreeMap::new();
            backends.insert(backend.to_string(), 1);
            let entry = InflightBranchEntry {
                kind,
                backend: backend.to_string(),
                backends,
            };
            branches.insert(sid.to_string(), entry);
            return;
        };
        *entry.backends.entry(backend.to_string()).or_insert(0) += 1;
        entry.backend = backend.to_string();
        if entry.kind == BranchKind::Messageless {
            entry.kind = kind;
        }
    }

    /// Release one hold on `(key, sid, backend)`, dropping entries and keys that reach zero.
    fn leave_branch(&mut self, key: &str, sid: &str, backend: &str) {
        let Some(branches) = self.inflight_branches.get_mut(key) else {
            return;
        };
        if let Some(entry) = branches.get_mut(sid) {
            if let Some(count) = entry.backends.get_mut(backend) {
                if *count <= 1 {
                    entry.backends.remove(backend);
                } else {
                    *count -= 1;
                }
            }
            if entry.backends.is_empty() {
                branches.remove(sid);
            } else if entry.backend == backend && !entry.backends.contains_key(backend) {
                if let Some(next_backend) = entry.backends.keys().next().cloned() {
                    entry.backend = next_backend;
                }
            }
        }
        if branches.is_empty() {
            self.inflight_branches.remove(key);
        }
    }

    /// True when `sid` is in flight carrying something other than `tip`.
    fn branch_diverges(&self, key: &str, sid: &str, tip: &str) -> bool {
        self.inflight_branches
            .get(key)
            .and_then(|m| m.get(sid))
            .is_some_and(|e| !e.runs_tip(tip))
    }

    /// Single-pass per-backend `(active_sessions, substantial_active_sessions)` counts.
    /// Substantial counts exclude committed, non-inflight tiny 1-turn one-shots (`count <= 2`,
    /// covering `[user]` and `[system, user]`, with `tokens < 2048`) so utility calls do not
    /// make an idle backend look busier than one holding a real multi-turn or large-context session.
    fn session_counts_locked(&self, now: f64) -> (HashMap<String, usize>, HashMap<String, usize>) {
        const TINY_ONESHOT_TOKENS: u64 = 2048;
        let mut active: HashMap<String, usize> =
            self.backends.iter().map(|b| (b.spec.name.clone(), 0)).collect();
        let mut substantial = active.clone();

        // 1. Non-chat sticky keys counted directly as 1 active session each.
        for (k, rec) in self.sessions.iter() {
            if rec.demand() == SessionDemand::Single
                && now - rec.ts <= ACTIVE_S
                && self.convs.get(k).is_none_or(|c| c.sids.is_empty())
                && !self.has_inflight_branch_locked(k)
            {
                if let Some(c) = active.get_mut(&rec.backend) {
                    *c += 1;
                }
                let tiny = self
                    .key_meta
                    .get(k)
                    .and_then(|m| m.tokens)
                    .is_some_and(|t| t < TINY_ONESHOT_TOKENS);
                if !tiny {
                    if let Some(c) = substantial.get_mut(&rec.backend) {
                        *c += 1;
                    }
                }
            }
        }

        // 2. Chat keys counted strictly by distinct active branches (committed within ACTIVE_S
        //    union live in-flight branches), independent of `sessions` pruning or SSE refusals.
        let mut chat_keys: HashSet<&str> = HashSet::new();
        for (k, conv) in &self.convs {
            if !conv.sids.is_empty() {
                chat_keys.insert(k.as_str());
            }
        }
        chat_keys.extend(self.inflight_branches.keys().map(String::as_str));
        for k in chat_keys {
            let mut active_by_sid: HashMap<&str, (&str, bool)> = HashMap::new();
            let tiny_meta = self
                .key_meta
                .get(k)
                .and_then(|m| m.tokens)
                .is_some_and(|t| t < TINY_ONESHOT_TOKENS);
            if let Some(conv) = self.convs.get(k) {
                for (sid, entry) in &conv.sids {
                    if now - entry.committed_at <= ACTIVE_S {
                        let is_substantial = !(entry.count <= 2 && tiny_meta);
                        active_by_sid.insert(sid.as_str(), (&entry.backend, is_substantial));
                    }
                }
            }
            if let Some(inflight) = self.inflight_branches.get(k) {
                for (sid, entry) in inflight {
                    active_by_sid.insert(sid.as_str(), (entry.backend.as_str(), true));
                }
            }
            for (backend, is_substantial) in active_by_sid.values() {
                if let Some(c) = active.get_mut(*backend) {
                    *c += 1;
                }
                if *is_substantial {
                    if let Some(c) = substantial.get_mut(*backend) {
                        *c += 1;
                    }
                }
            }
        }
        (active, substantial)
    }

    pub fn active_session_total_locked(&self, now: f64) -> u64 {
        self.session_counts_locked(now).0.values().sum::<usize>() as u64
    }

    fn lightest_with_widths_locked(
        &self,
        candidate_indices: &[usize],
        serving_widths: &[u32],
        hint: PrefillHint,
        now: f64,
    ) -> Option<usize> {
        let counts = self.session_counts_locked(now);
        candidate_indices
            .iter()
            .copied()
            .min_by_key(|&idx| self.backend_load_key(idx, &counts, serving_widths, hint))
    }

    const SHORT_DECODE_PACK_CAP: u64 = 8;
    /// Low-priority traffic leaves the rest of the decode pack to interactive requests.
    const LOW_PRIORITY_INFLIGHT_CEILING: u64 = Self::SHORT_DECODE_PACK_CAP / 2;
    const SPILL_ABS_DELTA: u64 = 2;
    const SPILL_REL_PERCENT: u64 = 150;

    /// Dual hysteresis: the queue-cost gap must be large both absolutely and relatively.
    fn is_imbalanced(home_cost: u64, other_cost: u64) -> bool {
        home_cost >= other_cost.saturating_add(Self::SPILL_ABS_DELTA)
            && home_cost.saturating_mul(100) >= other_cost.saturating_mul(Self::SPILL_REL_PERCENT)
    }

    /// Phase compatibility rank for a candidate backend (lower is preferred):
    /// idle always wins (`0`), then same-phase peers (`1`: up to `4` for long prefills or
    /// `SHORT_DECODE_PACK_CAP` for decode), then non-conflicting (`2`), then opposite-phase (`3`).
    fn backend_phase_rank(b: &BackendState, hint: PrefillHint) -> u8 {
        if b.inflight == 0 {
            return 0;
        }
        match hint {
            PrefillHint::LongPrefill => {
                if b.prefilling_long > 0 && b.decoding == 0 {
                    if b.inflight < 4 { 1 } else { 2 }
                } else if b.decoding == 0 {
                    2
                } else {
                    3
                }
            }
            PrefillHint::ShortOrDecode => {
                if b.decoding > 0 && b.prefilling_long == 0 {
                    if b.inflight < Self::SHORT_DECODE_PACK_CAP {
                        1
                    } else {
                        2
                    }
                } else if b.prefilling_long == 0 {
                    2
                } else {
                    3
                }
            }
        }
    }

    /// Phase-aware queue cost (lower is preferred): penalizes long prefills heavily for
    /// incoming decodes (`8x`) and moderately for other long prefills (`4x`), so mixed-phase
    /// tie-breaks never dump decodes onto a backend running multiple long prefills.
    fn backend_phase_cost(b: &BackendState, hint: PrefillHint) -> u64 {
        match hint {
            PrefillHint::LongPrefill => b.prefilling_long.saturating_mul(4).saturating_add(b.inflight),
            PrefillHint::ShortOrDecode => b.prefilling_long.saturating_mul(8).saturating_add(b.inflight),
        }
    }

    /// Ordering key for load balancing: phase compatibility (idle -> same phase -> non-conflicting
    /// -> opposite phase), then phase-aware queue cost, fewest substantial/active sessions,
    /// widest serving group, then fewest routed.
    fn backend_load_key(
        &self,
        idx: usize,
        (active, substantial): &(HashMap<String, usize>, HashMap<String, usize>),
        serving_widths: &[u32],
        hint: PrefillHint,
    ) -> (u8, u64, usize, usize, std::cmp::Reverse<u32>, u64) {
        let b = &self.backends[idx];
        let width = serving_widths.get(idx).copied().unwrap_or(1).max(1);
        (
            Self::backend_phase_rank(b, hint),
            Self::backend_phase_cost(b, hint),
            substantial.get(&b.spec.name).copied().unwrap_or(0),
            active.get(&b.spec.name).copied().unwrap_or(0),
            std::cmp::Reverse(width),
            b.routed,
        )
    }

    pub fn candidates_with_admits_locked(
        &self,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        drained: &HashSet<String>,
        non_admitting: &HashSet<String>,
        now: f64,
    ) -> Vec<usize> {
        let live: Vec<usize> = self
            .backends
            .iter()
            .enumerate()
            .filter(|(_, b)| !skip.contains(&b.spec.name) && !non_admitting.contains(&b.spec.name))
            .map(|(i, _)| i)
            .collect();

        let up: Vec<usize> = live
            .iter()
            .copied()
            .filter(|&i| !self.backends[i].is_down(now))
            .collect();

        let undrained: Vec<usize> = up
            .iter()
            .copied()
            .filter(|&i| !drained.contains(&self.backends[i].spec.name))
            .collect();

        // Pinned group and strict/switcher modes are fail-closed if down, drained, or non-admitting.
        let strict = strict_live || pin_group.is_some();
        let eligible = if strict || !undrained.is_empty() {
            undrained
        } else if !up.is_empty() {
            up
        } else {
            live
        };

        match pin_group {
            Some(pin) => eligible
                .into_iter()
                .filter(|&i| self.backends[i].spec.name == pin)
                .collect(),
            None => eligible,
        }
    }

    fn is_spill_cooled_down_locked(&self, key: &str, home: &str, now: f64) -> bool {
        self.spill_cooldown
            .get(key)
            .is_some_and(|(h, until)| *until > now && h == home)
    }

    fn record_provisional_locked(
        &mut self,
        key: &str,
        chosen_name: &str,
        demand: SessionDemand,
        now: f64,
    ) -> RouteClaim {
        let prior_table_home = self.table.get(key).cloned();
        self.set_home(key, chosen_name);
        let existing = self.sessions.shift_remove(key);
        let prev_confirmed = existing.as_ref().and_then(SessionRecord::last_confirmed);
        let prev_home = if prev_confirmed.is_some() {
            None
        } else {
            match existing.as_ref() {
                Some(rec) => rec.prev_home().map(str::to_string),
                None => prior_table_home,
            }
        };
        let gen = self.next_session_gen();
        let demand = match &prev_confirmed {
            Some(prior) if prior.demand == SessionDemand::Single => SessionDemand::Single,
            _ => demand,
        };
        let rec = SessionRecord {
            ts: now,
            backend: chosen_name.to_string(),
            status: SessionStatus::Provisional {
                demand,
                fallback: prev_confirmed,
                prev_home,
            },
            gen,
        };
        lru_put(&mut self.sessions, key, rec, usize::MAX);
        self.prune_sessions_locked(now);
        RouteClaim { gen }
    }

    #[allow(clippy::too_many_arguments)]
    fn pick_locked_with_claim(
        &mut self,
        key: Option<&str>,
        live_indices: &[usize],
        serving_widths: &[u32],
        spill_open: Option<&[bool]>,
        now: f64,
        demand: SessionDemand,
        defer_spill_commit: bool,
        hint: PrefillHint,
        cold_home: bool,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>, bool) {
        let prev_name = key.and_then(|k| self.table.get(k).cloned());
        let prev = prev_name
            .as_deref()
            .and_then(|pn| self.backend(pn))
            .map(|b| b.spec.clone());

        if live_indices.is_empty() {
            return (None, prev, None, false);
        }

        let prev_live_idx = prev_name.as_deref().and_then(|pn| {
            live_indices
                .iter()
                .copied()
                .find(|&i| self.backends[i].spec.name == pn)
        });

        let (chosen_idx, is_spill) = match (prev_live_idx, spill_open) {
            // Compacted / cold-reset prompt hitting a busy sticky home has no warm KV cache left
            // to preserve, so route straight to the lightest idle backend (including formed TP2
            // groups where `transfer_open` is false) without a peer-fetch gate.
            (Some(home_idx), _)
                if cold_home
                    && live_indices.len() > 1
                    && self.backends[home_idx].inflight >= 1 =>
            {
                let counts = self.session_counts_locked(now);
                let best_idle = live_indices
                    .iter()
                    .copied()
                    .filter(|&i| i != home_idx && self.backends[i].inflight == 0)
                    .min_by_key(|&i| self.backend_load_key(i, &counts, serving_widths, hint));
                match best_idle {
                    Some(other_idx) => (Some(other_idx), false),
                    None => (Some(home_idx), false),
                }
            }
            (Some(home_idx), Some(open))
                if live_indices.len() > 1
                    && open.get(home_idx).copied().unwrap_or(false)
                    && !key.is_some_and(|k| {
                        self.is_spill_cooled_down_locked(
                            k,
                            &self.backends[home_idx].spec.name,
                            now,
                        )
                    }) =>
            {
                let counts = self.session_counts_locked(now);
                let substantial = &counts.1;
                let home_inf = self.backends[home_idx].inflight;
                let home_dec = self.backends[home_idx].decoding;
                let home_long = self.backends[home_idx].prefilling_long;
                let home_act = substantial
                    .get(&self.backends[home_idx].spec.name)
                    .copied()
                    .unwrap_or(0);
                let best_other = live_indices
                    .iter()
                    .copied()
                    .filter(|&i| i != home_idx && open.get(i).copied().unwrap_or(false))
                    .min_by_key(|&i| self.backend_load_key(i, &counts, serving_widths, hint));
                // A warm, decode-only, unsaturated home absorbs queue noise against a busy peer.
                let warm_pack = hint == PrefillHint::ShortOrDecode
                    && home_long == 0
                    && home_dec > 0
                    && home_inf < Self::SHORT_DECODE_PACK_CAP;
                let spill = best_other.filter(|&other_idx| {
                    let other_inf = self.backends[other_idx].inflight;
                    let other_dec = self.backends[other_idx].decoding;
                    let other_long = self.backends[other_idx].prefilling_long;
                    let other_act = substantial
                        .get(&self.backends[other_idx].spec.name)
                        .copied()
                        .unwrap_or(0);
                    if warm_pack
                        && other_inf > 0
                        && !Self::is_imbalanced(
                            Self::backend_phase_cost(&self.backends[home_idx], hint),
                            Self::backend_phase_cost(&self.backends[other_idx], hint),
                        )
                    {
                        return false;
                    }
                    (home_inf >= 2 && home_inf > other_inf)
                        || (home_inf >= 1
                            && other_inf == 0
                            && (other_act == 0 || home_act > other_act))
                        || (home_inf >= 1
                            && home_inf > other_inf
                            && home_act >= other_act + 2)
                        || (hint == PrefillHint::LongPrefill
                            && home_dec > 0
                            && home_long == 0
                            && other_dec == 0
                            && other_inf <= home_inf)
                        || (hint == PrefillHint::ShortOrDecode
                            && home_long > 0
                            && other_long == 0
                            && other_inf < Self::SHORT_DECODE_PACK_CAP)
                });
                match spill {
                    Some(other_idx) => (Some(other_idx), true),
                    None => (Some(home_idx), false),
                }
            }
            (Some(home_idx), _) => (Some(home_idx), false),
            (None, _) => {
                let idx = if key.is_some() {
                    self.lightest_with_widths_locked(live_indices, serving_widths, hint, now)
                } else {
                    live_indices.iter().copied().min_by_key(|&i| {
                        let b = &self.backends[i];
                        let width = serving_widths.get(i).copied().unwrap_or(1).max(1);
                        (
                            Self::backend_phase_rank(b, hint),
                            Self::backend_phase_cost(b, hint),
                            std::cmp::Reverse(width),
                            b.routed,
                        )
                    })
                };
                (idx, false)
            }
        };

        let Some(idx) = chosen_idx else {
            return (None, prev, None, false);
        };

        let chosen_name = self.backends[idx].spec.name.clone();
        let claim = if is_spill && defer_spill_commit {
            // Keep speculative voluntary spills invisible in `table`/`sessions` until
            // `admits`, `barred`, and `transfer_open` are verified with the slot held.
            None
        } else {
            key.map(|k| self.record_provisional_locked(k, &chosen_name, demand, now))
        };
        self.backends[idx].inflight += 1;
        (Some(self.backends[idx].spec.clone()), prev, claim, is_spill)
    }

    pub fn mark_down_locked(&mut self, name: &str, now: f64) -> bool {
        let Some(b) = self.backend_mut(name) else {
            return false;
        };
        if matches!(b.reach, Reachability::Sleeping) {
            return false;
        }
        let deadline = now + DOWN_S;
        let cooling_until = match b.reach {
            Reachability::Down { until } if until > now => Some(until),
            _ => None,
        };
        if deadline <= cooling_until.unwrap_or(now) {
            return false;
        }
        if cooling_until.is_none() {
            b.unready_count += 1;
            b.cooldown_count += 1;
        }
        b.reach = Reachability::Down { until: deadline };
        true
    }

    pub fn export_sid_locked(&self, key: &str) -> Option<String> {
        if let Some(entry) = self.convs.get(key) {
            if let Some(sent) = &entry.sent {
                return Some(sent.clone());
            }
        }
        self.key_meta.get(key).and_then(|m| m.sid.clone())
    }

    fn touch_conv_locked(&mut self, key: &str) -> &mut ConvEntry {
        let entry = self.convs.shift_remove(key).unwrap_or_default();
        let cap = self.sticky_size.max(1);
        lru_put(&mut self.convs, key, entry, cap);
        self.convs.get_mut(key).expect("conv just inserted")
    }

    fn set_home(&mut self, key: &str, backend: &str) {
        let cap = self.sticky_size;
        self.table.set(key, backend, cap);
    }

    /// Confirmed session record for `key` stamped at `now` with a fresh generation.
    fn put_confirmed_session(&mut self, key: &str, backend: &str, now: f64, demand: SessionDemand) {
        let gen = self.next_session_gen();
        let rec = SessionRecord {
            ts: now,
            backend: backend.to_string(),
            status: SessionStatus::Confirmed(demand),
            gen,
        };
        lru_put(&mut self.sessions, key, rec, usize::MAX);
    }
}

/// Handle for promoting an active [`InflightGuard`] from prefill into decode phase once the
/// first non-keepalive token arrives from the backend.
#[derive(Clone)]
pub struct BackendPhaseHandle {
    router: Arc<Router>,
    backend_name: String,
    phase: Arc<std::sync::atomic::AtomicU8>,
}

impl BackendPhaseHandle {
    /// Transitions the owned inflight request into decoding (`decoding += 1`, releasing any
    /// `prefilling_long` count). Safe to call repeatedly; no-op once dropped or already decoding.
    pub fn mark_decoding(&self) {
        use std::sync::atomic::Ordering;
        let cur = self.phase.load(Ordering::Relaxed);
        if cur == PHASE_DECODING || cur == PHASE_DROPPED {
            return;
        }
        let mut core = self.router.core.lock().expect("router core poisoned");
        let cur = self.phase.load(Ordering::Acquire);
        if cur == PHASE_DECODING || cur == PHASE_DROPPED {
            return;
        }
        self.phase.store(PHASE_DECODING, Ordering::Release);
        if let Some(b) = core.backend_mut(&self.backend_name) {
            if cur == PHASE_LONG_PREFILL {
                b.prefilling_long = b.prefilling_long.saturating_sub(1);
            }
            b.decoding = b.decoding.saturating_add(1);
        }
        drop(core);
        if cur == PHASE_LONG_PREFILL {
            self.router.slot_freed.notify_waiters();
        }
    }
}

/// RAII inflight slot guard for `PeerFetch` / `Mover` / proxy requests.
pub struct InflightGuard {
    router: Arc<Router>,
    backend_name: String,
    is_transfer: bool,
    phase: Arc<std::sync::atomic::AtomicU8>,
}

impl InflightGuard {
    pub fn phase_handle(&self) -> BackendPhaseHandle {
        BackendPhaseHandle {
            router: Arc::clone(&self.router),
            backend_name: self.backend_name.clone(),
            phase: Arc::clone(&self.phase),
        }
    }

    /// Promotes an unphased inflight guard into `PHASE_LONG_PREFILL` (e.g. when branch claim
    /// allocates a cold SID whose uncached prompt crosses `LONG_PREFILL_TOKENS`).
    pub fn promote_to_long_prefill(&self) {
        use std::sync::atomic::Ordering;
        if self.phase.load(Ordering::Relaxed) != PHASE_NONE {
            return;
        }
        let mut core = self.router.core.lock().expect("router core poisoned");
        if self.phase.load(Ordering::Acquire) != PHASE_NONE {
            return;
        }
        if let Some(b) = core.backend_mut(&self.backend_name) {
            b.prefilling_long = b.prefilling_long.saturating_add(1);
            self.phase.store(PHASE_LONG_PREFILL, Ordering::Release);
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        {
            let mut core = self.router.core.lock().expect("router core poisoned");
            let prev = self.phase.swap(PHASE_DROPPED, Ordering::AcqRel);
            if let Some(b) = core.backend_mut(&self.backend_name) {
                b.inflight = b.inflight.saturating_sub(1);
                if self.is_transfer {
                    b.transfer_inflight = b.transfer_inflight.saturating_sub(1);
                }
                match prev {
                    PHASE_LONG_PREFILL => b.prefilling_long = b.prefilling_long.saturating_sub(1),
                    PHASE_DECODING => b.decoding = b.decoding.saturating_sub(1),
                    _ => {}
                }
            }
        }
        self.router.slot_freed.notify_waiters();
    }
}

/// RAII guard tracking concurrent active generation requests for TP4 step-down peak detection.
pub struct GenerationGuard {
    router: Arc<Router>,
}

impl Drop for GenerationGuard {
    fn drop(&mut self) {
        let mut core = self.router.core.lock().expect("router core poisoned");
        core.generating = core.generating.saturating_sub(1);
    }
}

pub type RequestLogStatsFn = Arc<dyn Fn() -> Option<Value> + Send + Sync>;

/// Sticky prefix-cache router using a single non-reentrant `Mutex<RouterCore>`.
pub struct Router {
    core: Mutex<RouterCore>,
    probe_locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
    title: String,
    api_key: Option<String>,
    probe_ttl: f64,
    sticky_size: usize,
    clock: ClockFn,
    prober: Arc<dyn HealthProber>,
    start_time: f64,
    start_mono: f64,
    sticky_store: OnceLock<Arc<StickyStore>>,
    request_log_stats_fn: OnceLock<RequestLogStatsFn>,
    slot_freed: tokio::sync::Notify,
}

/// Builder for `Router`.
pub struct RouterBuilder {
    specs: Vec<BackendSpec>,
    title: String,
    api_key: Option<String>,
    probe_ttl: f64,
    sticky_size: usize,
    history_size: usize,
    clock: ClockFn,
    prober: Arc<dyn HealthProber>,
}

impl RouterBuilder {
    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }

    pub fn api_key(mut self, key: Option<String>) -> Self {
        self.api_key = key;
        self
    }

    pub fn probe_ttl(mut self, ttl: f64) -> Self {
        self.probe_ttl = ttl;
        self
    }

    pub fn sticky_size(mut self, size: usize) -> Self {
        self.sticky_size = size;
        self
    }

    pub fn history_size(mut self, size: usize) -> Self {
        self.history_size = size;
        self
    }

    pub fn clock(mut self, clock: ClockFn) -> Self {
        self.clock = clock;
        self
    }

    pub fn prober(mut self, prober: Arc<dyn HealthProber>) -> Self {
        self.prober = prober;
        self
    }

    pub fn build(self) -> Arc<Router> {
        let probe_locks = self
            .specs
            .iter()
            .map(|s| (s.name.clone(), Arc::new(tokio::sync::Mutex::new(()))))
            .collect();
        let start_mono = (self.clock)();
        Arc::new(Router {
            core: Mutex::new(RouterCore::new(
                self.specs,
                self.sticky_size,
                self.history_size,
            )),
            probe_locks,
            title: self.title,
            api_key: self.api_key,
            probe_ttl: self.probe_ttl,
            sticky_size: self.sticky_size,
            clock: self.clock,
            prober: self.prober,
            start_time: round_dp(unix_now_s(), 3),
            start_mono,
            sticky_store: OnceLock::new(),
            request_log_stats_fn: OnceLock::new(),
            slot_freed: tokio::sync::Notify::new(),
        })
    }
}

impl Router {
    /// Start building a `Router` from `BackendSpec` descriptors.
    pub fn builder(specs: Vec<BackendSpec>) -> RouterBuilder {
        RouterBuilder {
            specs,
            title: "mlx-router".to_string(),
            api_key: None,
            probe_ttl: PROBE_TTL_S,
            sticky_size: 4096,
            history_size: HISTORY_MAX,
            clock: Arc::new(unix_now_s),
            prober: Arc::new(HttpHealthProber::default()),
        }
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn api_key(&self) -> Option<&str> {
        self.api_key.as_deref()
    }

    pub fn sticky_size(&self) -> usize {
        self.sticky_size
    }

    pub fn now(&self) -> f64 {
        (self.clock)()
    }

    pub(crate) fn slot_freed(&self) -> &tokio::sync::Notify {
        &self.slot_freed
    }

    /// True while some serving backend (non-down, non-barred, matching `pin_group`) has no long
    /// prefill running and is below the low-priority inflight ceiling.
    pub fn has_low_priority_headroom(&self, barred: &[String], pin_group: Option<&str>) -> bool {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        core.backends
            .iter()
            .filter(|b| pin_group.is_none_or(|pin| b.spec.name == pin))
            .filter(|b| !b.is_down(now) && !barred.contains(&b.spec.name))
            .any(|b| b.prefilling_long == 0 && b.inflight < RouterCore::LOW_PRIORITY_INFLIGHT_CEILING)
    }

    /// Long prefills currently running across all backends.
    pub fn long_prefills(&self) -> u64 {
        let core = self.core.lock().expect("router core poisoned");
        core.backends.iter().map(|b| b.prefilling_long).sum()
    }

    /// Attach a `StickyStore` so `/stats.json` includes `"sticky"`.
    pub fn set_sticky_store(&self, store: Arc<StickyStore>) {
        let _ = self.sticky_store.set(store);
    }

    /// Attach an optional request log stats callback for `/stats.json["request_log"]`.
    pub fn set_request_log_stats_fn(&self, f: Arc<dyn Fn() -> Option<Value> + Send + Sync>) {
        let _ = self.request_log_stats_fn.set(f);
    }

    /// Snapshot configured backend names.
    pub fn backend_names(&self) -> HashSet<String> {
        let core = self.core.lock().expect("router core poisoned");
        core.backends.iter().map(|b| b.spec.name.clone()).collect()
    }

    /// Snapshot all configured `BackendSpec` descriptors in order.
    pub fn backend_specs(&self) -> Vec<BackendSpec> {
        let core = self.core.lock().expect("router core poisoned");
        core.backends.iter().map(|b| b.spec.clone()).collect()
    }

    /// Look up a backend by its `box_name`.
    pub fn backend_by_box(&self, box_name: &str) -> Option<BackendSpec> {
        if box_name.is_empty() {
            return None;
        }
        let core = self.core.lock().expect("router core poisoned");
        core.backends
            .iter()
            .find(|b| b.spec.box_name == box_name)
            .map(|b| b.spec.clone())
    }

    /// Look up a backend by its group `name`.
    pub fn backend_by_name(&self, name: &str) -> Option<BackendSpec> {
        let core = self.core.lock().expect("router core poisoned");
        core.backend(name).map(|b| b.spec.clone())
    }

    /// Check if `name` is a configured backend group.
    pub fn has_backend(&self, name: &str) -> bool {
        let core = self.core.lock().expect("router core poisoned");
        core.backend(name).is_some()
    }

    /// Snapshot per-backend inflight counts.
    pub fn inflight_snapshot(&self) -> BTreeMap<String, u64> {
        let core = self.core.lock().expect("router core poisoned");
        core.backends
            .iter()
            .map(|b| (b.spec.name.clone(), b.inflight))
            .collect()
    }

    /// Total inflight requests across all backends.
    pub fn total_inflight(&self) -> u64 {
        let core = self.core.lock().expect("router core poisoned");
        core.backends.iter().map(|b| b.inflight).sum()
    }

    /// Inflight requests on the named backends only.
    pub fn inflight_of(&self, names: &[String]) -> u64 {
        let core = self.core.lock().expect("router core poisoned");
        core.backends
            .iter()
            .filter(|b| names.contains(&b.spec.name))
            .map(|b| b.inflight)
            .sum()
    }

    /// Active sticky sessions across the cluster, counting distinct active conversation branches.
    pub fn active_session_total(&self) -> u64 {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        core.active_session_total_locked(now)
    }

    /// Read-only snapshot of routing state for the solver tick loop.
    /// Does not mutate `generating_peak` so legacy `SwitchController` behavior is untouched.
    pub fn solver_router_snapshot(&self) -> RouterSolverSnapshot {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let active_generations = core.generating;
        let backend_inflight = core
            .backends
            .iter()
            .map(|b| {
                (
                    b.spec.name.clone(),
                    b.inflight.saturating_sub(b.transfer_inflight),
                )
            })
            .collect();
        let backend_healthy = core
            .backends
            .iter()
            .map(|b| (b.spec.name.clone(), !b.is_down(now)))
            .collect();
        let mut sticky_sessions = Vec::new();
        for (k, branches) in &core.inflight_branches {
            let tokens = core.key_meta.get(k).and_then(|m| m.tokens);
            let last = core.key_meta.get(k).map_or(now, |m| m.last);
            for entry in branches.values() {
                for (backend, &count) in &entry.backends {
                    for _ in 0..count {
                        sticky_sessions.push((k.clone(), backend.clone(), tokens, last));
                    }
                }
            }
        }
        RouterSolverSnapshot {
            now_s: now,
            active_generations,
            backend_inflight,
            backend_healthy,
            sticky_sessions,
        }
    }

    /// Backend the sticky table currently maps `key` to.
    pub fn sticky_home(&self, key: &str) -> Option<String> {
        let core = self.core.lock().expect("router core poisoned");
        core.table.get(key).cloned()
    }

    /// Prompt tokens not yet cached on the leader that would serve `key`: the leader of the
    /// group that `home` (its pin, else its sticky home) belongs to.
    pub fn uncached_for_home(
        &self,
        cluster: &dyn ClusterApi,
        home: Option<&str>,
        key: &str,
        sid: &str,
        tokens: usize,
    ) -> usize {
        cluster
            .candidate_leader(home)
            .and_then(|leader| self.backend_by_name(&leader))
            .map_or(tokens, |leader| self.uncached_prompt_tokens(key, sid, &leader.box_name, tokens))
    }

    fn with_backend<R>(&self, name: &str, f: impl FnOnce(&mut BackendState) -> R) -> Option<R> {
        let mut core = self.core.lock().expect("router core poisoned");
        core.backend_mut(name).map(f)
    }

    /// Acquire an inflight slot on backend `name` (used by `PeerFetch`/`Mover`).
    pub fn acquire_inflight(&self, name: &str) -> bool {
        self.with_backend(name, |b| b.inflight += 1).is_some()
    }

    /// Release an inflight slot on backend `name`.
    pub fn release_inflight(&self, name: &str) -> bool {
        self.with_backend(name, |b| b.inflight = b.inflight.saturating_sub(1))
            .is_some()
    }

    /// Acquire a transfer safety hold on backend `name` (counts for drain/quiesce safety,
    /// excluded from solver HTTP request inflight).
    pub fn acquire_transfer_inflight(&self, name: &str) -> bool {
        self.with_backend(name, |b| {
            b.inflight += 1;
            b.transfer_inflight += 1;
        })
        .is_some()
    }

    /// Release a transfer safety hold on backend `name`.
    pub fn release_transfer_inflight(&self, name: &str) -> bool {
        self.with_backend(name, |b| {
            b.inflight = b.inflight.saturating_sub(1);
            b.transfer_inflight = b.transfer_inflight.saturating_sub(1);
        })
        .is_some()
    }

    /// RAII inflight guard for `PeerFetch` / `Mover` / cluster tasks.
    pub fn inflight_guard(self: &Arc<Self>, name: &str) -> Option<InflightGuard> {
        self.acquire_inflight(name)
            .then(|| self.wrap_acquired_inflight_with_phase(name, false))
    }

    /// RAII transfer safety-hold guard for `PeerFetch` / `Mover`.
    pub fn transfer_inflight_guard(self: &Arc<Self>, name: &str) -> Option<InflightGuard> {
        self.acquire_transfer_inflight(name).then(|| InflightGuard {
            router: Arc::clone(self),
            backend_name: name.to_string(),
            is_transfer: true,
            phase: Arc::new(std::sync::atomic::AtomicU8::new(PHASE_NONE)),
        })
    }

    /// Wrap an already-acquired inflight slot with optional long-prefill phase accounting.
    pub fn wrap_acquired_inflight_with_phase(
        self: &Arc<Self>,
        name: &str,
        is_long_prefill: bool,
    ) -> InflightGuard {
        let initial = if is_long_prefill {
            let mut core = self.core.lock().expect("router core poisoned");
            if let Some(b) = core.backend_mut(name) {
                b.prefilling_long = b.prefilling_long.saturating_add(1);
                PHASE_LONG_PREFILL
            } else {
                PHASE_NONE
            }
        } else {
            PHASE_NONE
        };
        InflightGuard {
            router: Arc::clone(self),
            backend_name: name.to_string(),
            is_transfer: false,
            phase: Arc::new(std::sync::atomic::AtomicU8::new(initial)),
        }
    }

    /// Alias matching v1 `router.done(b)`.
    pub fn done(&self, name: &str) {
        let _ = self.release_inflight(name);
    }

    #[cfg(test)]
    pub fn backend_phase_counts(&self, name: &str) -> (u64, u64, u64) {
        let core = self.core.lock().expect("router core poisoned");
        core.backend(name)
            .map(|b| (b.inflight, b.prefilling_long, b.decoding))
            .unwrap_or((0, 0, 0))
    }

    /// RAII guard for active generation concurrency tracking; also updates the peak since the
    /// last `take_generation_peak`.
    pub fn generation_guard(self: &Arc<Self>) -> GenerationGuard {
        let mut core = self.core.lock().expect("router core poisoned");
        core.generating = core.generating.saturating_add(1);
        core.generating_peak = core.generating_peak.max(core.generating);
        GenerationGuard {
            router: Arc::clone(self),
        }
    }

    /// Current number of live generation requests running at the router.
    pub fn active_generations(&self) -> u64 {
        let core = self.core.lock().expect("router core poisoned");
        core.generating as u64
    }

    /// Return peak concurrent generation requests since the last call, resetting `generating_peak = generating`.
    pub fn take_generation_peak(&self) -> usize {
        let mut core = self.core.lock().expect("router core poisoned");
        let peak = core.generating_peak;
        core.generating_peak = core.generating;
        peak
    }

    /// True if backend `name` is currently in down cooldown (`down_until > now`).
    pub fn is_down(&self, name: &str) -> bool {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        core.backend(name).is_some_and(|b| b.is_down(now))
    }

    /// Atomically flip sticky ownership of `key` from `src` to `dst` under `Mutex<RouterCore>`.
    /// Updates `table`, `sessions`, and `key_meta[key].group` iff `table.get(key) == Some(src)`.
    pub fn flip_sticky_key(&self, key: &str, src: &str, dst: &str) -> bool {
        let mut core = self.core.lock().expect("router core poisoned");
        if core.table.get(key).map(String::as_str) != Some(src) {
            return false;
        }
        core.table.retarget(key, dst);
        if core.sessions.contains_key(key) {
            let gen = core.next_session_gen();
            if let Some(rec) = core.sessions.get_mut(key) {
                rec.move_to(dst, gen);
            }
        }
        if let Some(meta) = core.key_meta.get_mut(key) {
            meta.group = dst.to_string();
            core.key_meta_generation += 1;
        }
        true
    }

    /// Mark backend `name` down for `DOWN_S` seconds and record why (e.g. from `ProgressWatchdog`).
    pub fn mark_down(&self, name: &str, reason: &str) -> bool {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            if matches!(b.reach, Reachability::Sleeping) {
                return false;
            }
            b.note_error(reason.to_string());
        }
        core.mark_down_locked(name, now)
    }

    /// Mark backend `name` as intentionally sleeping (never probed or cooldown-expired) or clear it.
    pub fn set_sleeping(&self, name: &str, sleeping: bool) {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.unready_count = 0;
            if sleeping {
                b.reach = Reachability::Sleeping;
                b.note_error("idle_sleep: sleeping".to_string());
            } else {
                b.reach = Reachability::Unprobed;
                b.clear_error();
            }
        }
    }

    fn last_error(&self, name: &str) -> Option<String> {
        let core = self.core.lock().expect("router core poisoned");
        core.backend(name).and_then(|b| b.last_error.clone())
    }

    /// Record a connection failure and its reason, and mark backend down for `DOWN_S`.
    pub fn failed(&self, name: &str, error: impl Into<String>) -> (u64, bool) {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.failed += 1;
            if !matches!(b.reach, Reachability::Sleeping) {
                b.note_error(error.into());
            }
        }
        let established = core.mark_down_locked(name, now);
        let unready = core.backend(name).map(|b| b.unready_count).unwrap_or(0);
        (unready, established)
    }

    pub fn proxied(&self, name: &str) {
        self.with_backend(name, |b| b.routed += 1);
    }

    pub fn status(&self, name: &str, code: u16) {
        self.with_backend(name, |b| match code {
            200..=299 => b.s2xx += 1,
            400..=499 => b.s4xx += 1,
            500..=599 => b.s5xx += 1,
            _ => {}
        });
    }

    pub fn cut(&self, name: &str) {
        self.with_backend(name, |b| b.cut += 1);
    }

    pub fn refused(&self, name: &str) {
        self.with_backend(name, |b| b.refused += 1);
    }

    /// Pick a route, updating sticky table + session LRU and incrementing `chosen.inflight`.
    pub fn pick_route(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        drained_groups: &[String],
    ) -> (Option<BackendSpec>, Option<BackendSpec>) {
        let now = self.now();
        let drained: HashSet<String> = drained_groups.iter().cloned().collect();
        let mut core = self.core.lock().expect("router core poisoned");
        let live = core.candidates_with_admits_locked(
            skip,
            strict_live,
            pin_group,
            &drained,
            &HashSet::new(),
            now,
        );
        let (chosen, prev, _, _) = core.pick_locked_with_claim(
            key,
            &live,
            &[],
            None,
            now,
            SessionDemand::Single,
            false,
            PrefillHint::ShortOrDecode,
            false,
        );
        if chosen.is_some() {
            if let Some(rec) = key.and_then(|k| core.sessions.get_mut(k)) {
                rec.confirm();
            }
        }
        (chosen, prev)
    }

    /// Pick a route and take its slot, then judge the pick again with the slot held. `barred`
    /// names the backends this request may not use right now. It is read before the pick and
    /// again under the slot: a layout change needs the box idle, so once the slot is held the
    /// answer can no longer change behind the request. A pick that lost admission or became
    /// barred gives its slot back and the pick is retried, at most once per backend.
    pub fn pick_route_with_cluster(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        barred: &dyn Fn() -> Vec<String>,
    ) -> (Option<BackendSpec>, Option<BackendSpec>) {
        let (chosen, prev, _) =
            self.pick_route_for_request(key, skip, strict_live, pin_group, cluster, barred, false);
        if let Some(ref b) = chosen {
            self.confirm_route_claim(key, &b.name);
        }
        (chosen, prev)
    }

    /// Pick a route with explicit `is_chat` flag and return a generation-checked `RouteClaim`
    /// (plus the pre-pick session generation for chaining across retries).
    #[allow(clippy::too_many_arguments)]
    pub fn pick_route_for_request(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        barred: &dyn Fn() -> Vec<String>,
        is_chat: bool,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>) {
        self.pick_route_for_request_with_hint(
            key,
            skip,
            strict_live,
            pin_group,
            cluster,
            barred,
            is_chat,
            PrefillHint::ShortOrDecode,
        )
    }

    /// Same as [`Self::pick_route_for_request`], using `hint` to separate long prefills
    /// (`>= 5k` uncached tokens) from decoding backends.
    #[allow(clippy::too_many_arguments)]
    pub fn pick_route_for_request_with_hint(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        barred: &dyn Fn() -> Vec<String>,
        is_chat: bool,
        hint: PrefillHint,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>) {
        let (chosen, prev, claim, _) = self.pick_route_for_request_with_spill(
            key,
            skip,
            strict_live,
            pin_group,
            cluster,
            barred,
            is_chat,
            hint,
            true,
        );
        (chosen, prev, claim)
    }

    /// Pick a route, returning `(chosen, prev, claim, is_spill)` where `is_spill` is `true` iff
    /// the request was voluntarily spilled off a live, admitting sticky home. Passing
    /// `allow_spill = false` pins the request to its live home (used after a failed spill fetch).
    #[allow(clippy::too_many_arguments)]
    pub fn pick_route_for_request_with_spill(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        barred: &dyn Fn() -> Vec<String>,
        is_chat: bool,
        hint: PrefillHint,
        allow_spill: bool,
    ) -> (
        Option<BackendSpec>,
        Option<BackendSpec>,
        Option<RouteClaim>,
        bool,
    ) {
        self.pick_route_for_request_with_options(
            key,
            skip,
            strict_live,
            pin_group,
            cluster,
            barred,
            is_chat,
            hint,
            allow_spill,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn pick_route_for_request_with_options(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        barred: &dyn Fn() -> Vec<String>,
        is_chat: bool,
        hint: PrefillHint,
        allow_spill: bool,
        cold_home: bool,
    ) -> (
        Option<BackendSpec>,
        Option<BackendSpec>,
        Option<RouteClaim>,
        bool,
    ) {
        let demand = if is_chat {
            SessionDemand::ChatBranches
        } else {
            SessionDemand::Single
        };
        let mut prev = None;
        let max_attempts = self.backend_specs().len();
        for attempt in 0..=max_attempts {
            let attempt_allow_spill = allow_spill && attempt < max_attempts;
            let avoid: HashSet<String> = skip.iter().cloned().chain(barred()).collect();
            let (chosen, before, claim, is_spill) = self.pick_from_snapshot(
                key,
                &avoid,
                strict_live,
                pin_group,
                cluster,
                demand,
                attempt_allow_spill,
                true,
                hint,
                cold_home && pin_group.is_none(),
            );
            prev = before;
            let spill_home = is_spill
                .then(|| prev.as_ref().map(|p| p.name.as_str()))
                .flatten();
            let spill_closed = spill_home
                .zip(chosen.as_ref())
                .is_some_and(|(src, dst)| {
                    !cluster.transfer_open(src) || !cluster.transfer_open(&dst.name)
                });
            let lost = chosen.as_ref().filter(|b| {
                !cluster.admits(&b.name) || barred().contains(&b.name) || spill_closed
            });
            if let Some(backend) = lost {
                self.release_inflight(&backend.name);
                if !is_spill {
                    self.revert_route_claim(key, claim);
                }
                continue;
            }
            if let (true, Some(k), Some(dst), Some(home)) =
                (is_spill, key, chosen.as_ref(), prev.as_ref())
            {
                // Keep `core.table[k]` pointed at warm `home` while `peer_fetch` runs async so
                // concurrent requests for `k` never hijack cold `dst` or defeat rollback. Call
                // `commit_spill_claim` once the cache actually lands on `dst`.
                let still_homed = {
                    let core = self.core.lock().expect("router core poisoned");
                    core.table.get(k).map(String::as_str) == Some(home.name.as_str())
                };
                if !still_homed {
                    self.release_inflight(&dst.name);
                    continue;
                }
                return (chosen, prev, None, true);
            }
            return (chosen, prev, claim, false);
        }
        (None, prev, None, false)
    }

    /// Commit a provisional sticky-table claim for a voluntary spill AFTER `peer_fetch` landed
    /// the session's KV cache on `dst`.
    pub fn commit_spill_claim(&self, key: &str, dst: &str, is_chat: bool) -> RouteClaim {
        let demand = if is_chat {
            SessionDemand::ChatBranches
        } else {
            SessionDemand::Single
        };
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        core.record_provisional_locked(key, dst, demand, now)
    }

    /// Record a brief cooldown against voluntary spills of `key` off `home` after a failed
    /// peer-fetch so unexportable sessions (e.g. multimodal or >512 MiB) stay warm on `home`
    /// without repeating doomed offer round-trips every turn.
    pub fn note_spill_failed(&self, key: &str, home: &str) {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        core.spill_cooldown.retain(|_, (_, until)| *until > now);
        let max_entries = core.sticky_size.max(256);
        if core.spill_cooldown.len() >= max_entries && !core.spill_cooldown.contains_key(key) {
            if let Some(oldest_key) = core
                .spill_cooldown
                .iter()
                .min_by(|a, b| a.1 .1.total_cmp(&b.1 .1))
                .map(|(k, _)| k.clone())
            {
                core.spill_cooldown.remove(&oldest_key);
            }
        }
        core.spill_cooldown
            .insert(key.to_string(), (home.to_string(), now + SPILL_FAIL_COOLDOWN_S));
    }

    #[allow(clippy::too_many_arguments)]
    fn pick_from_snapshot(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        demand: SessionDemand,
        allow_spill: bool,
        defer_spill_commit: bool,
        hint: PrefillHint,
        cold_home: bool,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>, bool) {
        let names = self.backend_names_vec();
        let drained: HashSet<String> = names.iter().filter(|n| cluster.is_drained(n)).cloned().collect();
        let non_admitting: HashSet<String> = names.iter().filter(|n| !cluster.admits(n)).cloned().collect();
        let serving_widths: Vec<u32> = names.iter().map(|n| cluster.serving_width(n).max(1)).collect();
        let strict = strict_live || cluster.switcher_active();
        let allow_rebalance_spill = allow_spill
            && demand == SessionDemand::ChatBranches
            && pin_group.is_none()
            && cluster.fetch_enabled();
        let spill_open = allow_rebalance_spill
            .then(|| names.iter().map(|n| cluster.transfer_open(n)).collect::<Vec<_>>());
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        let live = core.candidates_with_admits_locked(
            skip,
            strict,
            pin_group,
            &drained,
            &non_admitting,
            now,
        );
        core.pick_locked_with_claim(
            key,
            &live,
            &serving_widths,
            spill_open.as_deref(),
            now,
            demand,
            defer_spill_commit,
            hint,
            cold_home,
        )
    }

    fn backend_names_vec(&self) -> Vec<String> {
        let core = self.core.lock().expect("router core poisoned");
        core.backends.iter().map(|b| b.spec.name.clone()).collect()
    }

    /// Snapshot of per-backend routing load and admission state for diagnostic `route_move` logs.
    pub fn route_debug_snapshot(&self, cluster: &dyn ClusterApi) -> Value {
        let non_admitting = self.collect_non_admitting_from(cluster);
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let (active, substantial) = core.session_counts_locked(now);
        let admitting: Vec<String> = core
            .backends
            .iter()
            .filter(|b| !non_admitting.contains(&b.spec.name))
            .map(|b| b.spec.name.clone())
            .collect();
        let inflight: HashMap<String, u64> = core
            .backends
            .iter()
            .map(|b| (b.spec.name.clone(), b.inflight))
            .collect();
        serde_json::json!({
            "admitting": admitting,
            "inflight": inflight,
            "active_sessions": active,
            "substantial_sessions": substantial,
        })
    }

    /// Collect non-admitting backend names from `ClusterApi` without holding `RouterCore`.
    pub fn collect_non_admitting_from(&self, cluster: &dyn ClusterApi) -> HashSet<String> {
        let mut names = self.backend_names_vec();
        names.retain(|n| !cluster.admits(n));
        names.into_iter().collect()
    }

    /// Collect drained backend names from `ClusterApi` without holding `RouterCore`.
    pub fn collect_drained_from(&self, cluster: &dyn ClusterApi) -> Vec<String> {
        let mut names = self.backend_names_vec();
        names.retain(|n| cluster.is_drained(n));
        names
    }

    /// Read-only lookup of an existing session branch matching `messages` + `variant`.
    /// Safe before admission and inside post-slot cap checks: never mutates `convs` or evicts checkpoints.
    /// Returns `None` if the matched ancestor SID is currently in-flight with a different tip.
    pub fn peek_session(
        &self,
        key: &str,
        messages: &[Value],
        variant: Option<&IndexMap<String, String>>,
    ) -> Option<String> {
        self.peek_chain(key, &message_chain(messages, variant))
    }

    /// [`Router::peek_session`] over a precomputed [`message_chain`].
    pub(crate) fn peek_chain(&self, key: &str, chain: &[String]) -> Option<String> {
        let tip = chain[chain.len() - 1].as_str();
        let core = self.core.lock().expect("router core poisoned");
        let matched = core
            .convs
            .get(key)
            .and_then(|entry| continued_session(&entry.sids, chain))?;
        (!core.branch_diverges(key, &matched, tip)).then_some(matched)
    }

    /// Read-only check: `key` has committed conversation history in `convs`, yet `chain` does not
    /// continue any committed branch (context compaction / reset) or `uncached` is >=75% of a
    /// large prompt (>=16K tokens). Returns `false` when `convs` has no committed history (e.g.
    /// right after router restart) so warm SSD prefixes are not bypassed.
    pub(crate) fn is_cold_on_home(
        &self,
        key: &str,
        chain: Option<&[String]>,
        prompt_tokens: usize,
        uncached: usize,
    ) -> bool {
        let core = self.core.lock().expect("router core poisoned");
        let Some(entry) = core.convs.get(key) else {
            return false;
        };
        if entry.sids.is_empty() {
            return false;
        }
        if let Some(ch) = chain {
            if continued_session(&entry.sids, ch).is_none() {
                return true;
            }
        }
        prompt_tokens >= 16_384 && uncached.saturating_mul(4) >= prompt_tokens.saturating_mul(3)
    }

    /// Resolve or allocate a candidate session ID after admission and route pick, and hold an
    /// RAII in-flight branch guard on `backend_name`. Concurrent identical tips reuse one ID;
    /// divergent continuations from the same committed ancestor get distinct IDs.
    pub fn claim_branch_for_backend(
        self: &Arc<Self>,
        key: &str,
        messages: &[Value],
        variant: Option<&IndexMap<String, String>>,
        backend_name: &str,
    ) -> (String, InflightBranchGuard) {
        self.claim_chain_for_backend(key, &message_chain(messages, variant), backend_name)
    }

    /// [`Router::claim_branch_for_backend`] over a precomputed [`message_chain`].
    pub(crate) fn claim_chain_for_backend(
        self: &Arc<Self>,
        key: &str,
        chain: &[String],
        backend_name: &str,
    ) -> (String, InflightBranchGuard) {
        let tip = chain[chain.len() - 1].clone();
        let mut core = self.core.lock().expect("router core poisoned");

        // 1. Exact in-flight tip match -> reuse the same sid for concurrent identical requests.
        let same_inflight_sid = core.inflight_branches.get(key).and_then(|m| {
            m.iter()
                .find(|(_, e)| e.runs_tip(&tip))
                .map(|(sid, _)| sid.clone())
        });

        // 2. Committed ancestor match -> reuse ONLY if not currently in-flight with a different tip.
        let reusable_committed_sid = if same_inflight_sid.is_none() {
            core.convs
                .get(key)
                .and_then(|entry| continued_session(&entry.sids, chain))
                .filter(|matched| !core.branch_diverges(key, matched, &tip))
        } else {
            None
        };

        let sid = match same_inflight_sid.or(reusable_committed_sid) {
            Some(s) => s,
            None => {
                let conv_empty = core.convs.get(key).is_none_or(|e| e.sids.is_empty());
                let inflight_empty = core.inflight_branches.get(key).is_none_or(|m| m.is_empty());
                if conv_empty && inflight_empty {
                    core.key_meta
                        .get(key)
                        .filter(|m| m.group.is_empty() || m.group == backend_name)
                        .and_then(|m| m.sid.as_deref())
                        .filter(|s| !s.is_empty())
                        .map_or_else(|| key.to_string(), ToString::to_string)
                } else {
                    alloc_branch_sid(key, &tip, |d| {
                        core.convs.get(key).is_some_and(|e| e.sids.contains_key(d))
                            || core.inflight_branches.get(key).is_some_and(|m| m.contains_key(d))
                    })
                }
            }
        };

        core.join_branch(key, &sid, backend_name, BranchKind::Chain { tip });
        (
            sid.clone(),
            InflightBranchGuard {
                router: Arc::clone(self),
                key: key.to_string(),
                sid,
                backend: backend_name.to_string(),
            },
        )
    }

    /// Hold an RAII in-flight branch guard for chat requests that carry a sticky key without `messages`.
    pub fn acquire_inflight_branch(
        self: &Arc<Self>,
        key: &str,
        sid: &str,
        backend_name: &str,
    ) -> InflightBranchGuard {
        let mut core = self.core.lock().expect("router core poisoned");
        core.join_branch(key, sid, backend_name, BranchKind::Messageless);
        InflightBranchGuard {
            router: Arc::clone(self),
            key: key.to_string(),
            sid: sid.to_string(),
            backend: backend_name.to_string(),
        }
    }

    /// Commit a conversation branch checkpoint and durable activity timestamp once the upstream
    /// completes a non-refused 2xx response on `backend_name`. Returns the canonical committed `sid`.
    pub fn commit_session_branch(
        &self,
        key: &str,
        candidate_sid: &str,
        messages: &[Value],
        variant: Option<&IndexMap<String, String>>,
        backend_name: &str,
    ) -> String {
        let chain = message_chain(messages, variant);
        self.commit_chain(key, candidate_sid, chain, backend_name)
    }

    /// [`Router::commit_session_branch`] over a precomputed [`message_chain`].
    pub(crate) fn commit_chain(
        &self,
        key: &str,
        candidate_sid: &str,
        chain: Vec<String>,
        backend_name: &str,
    ) -> String {
        let count = chain.len() - 1;
        let now = self.now();
        let fresh = SessionEntry {
            count,
            tip: chain[count].clone(),
            tips: chain,
            committed_at: now,
            backend: backend_name.to_string(),
        };
        let mut core = self.core.lock().expect("router core poisoned");
        let active_inflight: HashSet<String> = core
            .inflight_branches
            .get(key)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();

        let canonical_sid = {
            let entry = core.touch_conv_locked(key);
            // Commit under `candidate_sid` (the exact SID sent upstream) rather than rematching
            // an ancestor that another concurrent branch may still be running under.
            let cand = || candidate_sid.to_string();
            let (canonical_sid, value) = match entry.sids.get(candidate_sid).cloned() {
                None => (cand(), fresh),
                Some(e) if e.count <= count && fresh.tips.get(e.count) == Some(&e.tip) => {
                    (cand(), fresh)
                }
                // Slow earlier turn of the exact same branch: refresh without regressing.
                Some(e) if e.tips.get(count) == Some(&fresh.tip) => {
                    let refreshed = SessionEntry {
                        committed_at: fresh.committed_at,
                        backend: fresh.backend,
                        ..e
                    };
                    (cand(), refreshed)
                }
                Some(_) => (
                    alloc_branch_sid(key, &fresh.tip, |d| entry.sids.contains_key(d)),
                    fresh,
                ),
            };
            lru_put(&mut entry.sids, &canonical_sid, value, usize::MAX);

            // Retain all currently active branches (within ACTIVE_S or in-flight); only evict
            // expired checkpoints once above CONV_PER_KEY.
            while entry.sids.len() > CONV_PER_KEY {
                let inactive_idx = entry.sids.iter().position(|(s, se)| {
                    !active_inflight.contains(s) && now - se.committed_at > ACTIVE_S
                });
                let Some(idx) = inactive_idx else { break };
                if let Some((evicted, _)) = entry.sids.shift_remove_index(idx) {
                    entry.prompts.remove(&evicted);
                }
            }

            entry.sent = Some(canonical_sid.clone());
            let tagged_cap = entry.sids.len().max(CONV_PER_KEY);
            lru_tag(&mut entry.tagged, &canonical_sid, tagged_cap);
            canonical_sid
        };

        // Ensure sticky table and confirmed session record stay current even if `sessions[key]`
        // was pruned while a long stream ran.
        core.set_home(key, backend_name);
        let demand = core
            .sessions
            .get(key)
            .and_then(SessionRecord::last_confirmed)
            .map_or(SessionDemand::ChatBranches, |c| c.demand);
        core.put_confirmed_session(key, backend_name, now, demand);
        canonical_sid
    }

    /// Record sent/tagged metadata on a successful 2xx chat request that had no `messages` array.
    pub fn commit_non_msg_chat_tag(&self, key: &str, sid: &str, backend_name: &str) {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        {
            let entry = core.touch_conv_locked(key);
            entry.sent = Some(sid.to_string());
            lru_tag(&mut entry.tagged, sid, CONV_PER_KEY);
        }
        core.put_confirmed_session(key, backend_name, now, SessionDemand::Single);
    }

    pub fn fetch_sid(&self, key: &str, sid: Option<&str>) -> String {
        self.fetch_sid_for_chain(key, sid, None, None)
    }

    /// Choose the best cached source session ID to export when moving `key` to another backend.
    /// Prefers an exact tagged match for `sid` resident on `src_backend`; otherwise picks the
    /// tagged branch sharing the longest prefix with `messages` (+ `variant`, requiring at least
    /// one shared message beyond the variant seed hash), preferring candidates tracked as resident
    /// on `src_backend` and breaking ties by tag recency.
    pub fn fetch_sid_for_messages(
        &self,
        key: &str,
        sid: Option<&str>,
        messages: Option<&[Value]>,
        variant: Option<&IndexMap<String, String>>,
        src_backend: Option<&str>,
    ) -> String {
        let chain = messages.map(|msgs| message_chain(msgs, variant));
        self.fetch_sid_for_chain(key, sid, chain.as_deref(), src_backend)
    }

    /// [`Router::fetch_sid_for_messages`] over a precomputed [`message_chain`].
    pub(crate) fn fetch_sid_for_chain(
        &self,
        key: &str,
        sid: Option<&str>,
        req_chain: Option<&[String]>,
        src_backend: Option<&str>,
    ) -> String {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let src_box = src_backend
            .and_then(|name| core.backend(name))
            .map(|b| b.spec.box_name.as_str());
        if let Some(entry) = core.convs.get(key) {
            let is_on_src = |candidate: &str, se: &SessionEntry| -> bool {
                src_backend.is_some_and(|name| se.backend == name)
                    || src_box.is_some_and(|b| {
                        entry
                            .prompts
                            .get(candidate)
                            .and_then(|p| p.get(b))
                            .is_some_and(|e| (0.0..PROMPT_CREDIT_S).contains(&(now - e.ts)))
                    })
            };
            let exact_tagged = sid.filter(|s| entry.tagged.contains(*s));
            if let Some(s) = exact_tagged {
                if src_backend.is_none() || entry.sids.get(s).is_none_or(|se| is_on_src(s, se)) {
                    return s.to_string();
                }
            }
            if let Some(chain) = req_chain {
                let mut best_on_src: Option<(usize, &str)> = None;
                let mut best_any: Option<(usize, &str)> = None;
                for tagged_sid in entry.tagged.iter().rev() {
                    if let Some(se) = entry.sids.get(tagged_sid) {
                        // Index 0 is the variant seed hash; require at least 1 shared message.
                        let shared = common_prefix_len(&se.tips, chain);
                        if shared > 1 {
                            if is_on_src(tagged_sid, se)
                                && best_on_src.is_none_or(|(b, _)| shared > b)
                            {
                                best_on_src = Some((shared, tagged_sid.as_str()));
                            }
                            if best_any.is_none_or(|(b, _)| shared > b) {
                                best_any = Some((shared, tagged_sid.as_str()));
                            }
                        }
                    }
                }
                if let Some((_, best_sid)) = best_on_src {
                    return best_sid.to_string();
                }
                if let Some(s) = exact_tagged {
                    return s.to_string();
                }
                if let Some((_, best_sid)) = best_any {
                    return best_sid.to_string();
                }
            } else if let Some(s) = exact_tagged {
                return s.to_string();
            }
        }
        core.export_sid_locked(key)
            .or_else(|| sid.map(String::from))
            .unwrap_or_else(|| key.to_string())
    }

    /// Return current `PromptCredit` for `(key, sid, box_name)` if valid and unexpired.
    pub fn prompt_credit(&self, key: &str, sid: &str, box_name: &str) -> Option<PromptCredit> {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let entry = core.convs.get(key)?;
        let p = entry.prompts.get(sid)?.get(box_name)?;
        let age = now - p.ts;
        if (0.0..PROMPT_CREDIT_S).contains(&age) {
            Some(p.credit)
        } else {
            None
        }
    }

    pub fn uncached_prompt_tokens(
        &self,
        key: &str,
        sid: &str,
        box_name: &str,
        tokens: usize,
    ) -> usize {
        let credited = self
            .prompt_credit(key, sid, box_name)
            .map(|c| c.tokens)
            .unwrap_or(0);
        tokens.saturating_sub(credited)
    }

    /// Record estimated prompt residency on `box_name` with a fresh monotonic `credit_gen`.
    pub fn remember_prompt(&self, key: &str, sid: &str, box_name: &str, tokens: usize) {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        let gen = core.next_credit_gen();
        let Some(entry) = core.convs.get_mut(key) else {
            return;
        };
        if !entry.sids.contains_key(sid) {
            return;
        }
        let prompts = entry.prompts.entry(sid.to_string()).or_default();
        if tokens >= live_credit_tokens(prompts, box_name, now) {
            prompts.insert(
                box_name.to_string(),
                PromptCreditEntry {
                    credit: PromptCredit { tokens, gen },
                    ts: now,
                },
            );
        }
    }

    /// Propagate a `PromptCredit` across a peer KV-cache import ONLY if `credit.gen` still matches `src_box`.
    pub fn remember_imported_prompt(
        &self,
        key: &str,
        sid: &str,
        src_box: &str,
        dst_box: &str,
        expected: PromptCredit,
    ) -> bool {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        let gen = core.next_credit_gen();
        let Some(entry) = core.convs.get_mut(key) else {
            return false;
        };
        if !entry.sids.contains_key(sid) {
            return false;
        }
        let Some(prompts) = entry.prompts.get_mut(sid) else {
            return false;
        };
        let Some(src_entry) = prompts.get(src_box).cloned() else {
            return false;
        };
        let age = now - src_entry.ts;
        if !(0.0..PROMPT_CREDIT_S).contains(&age) || src_entry.credit != expected || expected.tokens == 0
        {
            return false;
        }
        if expected.tokens > live_credit_tokens(prompts, dst_box, now) {
            prompts.insert(
                dst_box.to_string(),
                PromptCreditEntry {
                    credit: PromptCredit {
                        tokens: expected.tokens,
                        gen,
                    },
                    ts: src_entry.ts,
                },
            );
            true
        } else {
            false
        }
    }

    /// Invalidate prompt credits for the given box names (called on restart, drain, or TP switch).
    pub fn invalidate_prompt_credit(&self, boxes: &[&str]) {
        if boxes.is_empty() {
            return;
        }
        let mut core = self.core.lock().expect("router core poisoned");
        core.next_credit_gen();
        for entry in core.convs.values_mut() {
            for prompts in entry.prompts.values_mut() {
                for &b in boxes {
                    prompts.remove(b);
                }
            }
        }
    }

    pub fn export_sid(&self, key: &str) -> Option<String> {
        let core = self.core.lock().expect("router core poisoned");
        core.export_sid_locked(key)
    }

    pub fn record_key_usage(&self, key: &str, group: &str, usage: Option<&Value>) {
        let mut core = self.core.lock().expect("router core poisoned");
        let prior_tokens = core.key_meta.get(key).and_then(|m| m.tokens);
        let tok = |a: &str, b: &str| {
            let u = usage?.as_object()?;
            u.get(a).or_else(|| u.get(b)).and_then(Value::as_u64)
        };
        let tokens = match (tok("prompt_tokens", "input_tokens"), tok("completion_tokens", "output_tokens")) {
            (None, None) => prior_tokens,
            (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
        };
        let sid = core.export_sid_locked(key);
        let meta = KeyMeta {
            last: unix_now_s(),
            tokens,
            group: group.to_string(),
            sid,
        };
        let cap = core.sticky_size;
        lru_put(&mut core.key_meta, key, meta, cap);
        core.key_meta_generation += 1;
    }

    pub fn rehome_after_refusal(
        &self,
        key: Option<&str>,
        backend_name: &str,
        drained_groups: &[String],
    ) -> Option<BackendSpec> {
        let key = key?;
        let now = self.now();
        let drained: HashSet<String> = drained_groups.iter().cloned().collect();
        let mut core = self.core.lock().expect("router core poisoned");

        let mut refused = core.key_refusals.shift_remove(key).unwrap_or_default();
        refused.insert(backend_name.to_string());
        let cap = core.sticky_size;
        lru_put(&mut core.key_refusals, key, refused.clone(), cap);

        let live = core.candidates_with_admits_locked(
            &refused,
            true,
            None,
            &drained,
            &HashSet::new(),
            now,
        );
        let chosen_idx =
            core.lightest_with_widths_locked(&live, &[], PrefillHint::ShortOrDecode, now)?;
        let chosen_spec = core.backends[chosen_idx].spec.clone();

        core.set_home(key, &chosen_spec.name);
        if let Some(mut rec) = core.sessions.shift_remove(key) {
            let gen = core.next_session_gen();
            rec.move_to(&chosen_spec.name, gen);
            core.sessions.insert(key.to_string(), rec);
        }
        if let Some(meta) = core.key_meta.get_mut(key) {
            meta.group = chosen_spec.name.clone();
            core.key_meta_generation += 1;
        }
        Some(chosen_spec)
    }

    pub fn clear_refusals(&self, key: Option<&str>) {
        let Some(k) = key else {
            return;
        };
        let mut core = self.core.lock().expect("router core poisoned");
        core.key_refusals.shift_remove(k);
    }

    /// Confirm a provisional sticky route claim after a successful 2xx non-chat response.
    pub fn confirm_route_claim(&self, key: Option<&str>, backend_name: &str) {
        let Some(k) = key else {
            return;
        };
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        core.set_home(k, backend_name);
        let demand = core
            .sessions
            .get(k)
            .map_or(SessionDemand::Single, SessionRecord::demand);
        core.put_confirmed_session(k, backend_name, now, demand);
    }

    /// Revert a provisional route claim if and only if no concurrent request has updated
    /// `sessions[key].gen` (picked, rehomed, flipped, or committed). Restores the previous
    /// confirmed session record when present, or removes the provisional record when none
    /// existed and no branch is currently in flight.
    pub fn revert_route_claim(&self, key: Option<&str>, claim: Option<RouteClaim>) {
        let (Some(k), Some(claim)) = (key, claim) else {
            return;
        };
        let mut core = self.core.lock().expect("router core poisoned");
        let Some(rec) = core.sessions.get(k).filter(|r| r.gen == claim.gen) else {
            return;
        };
        if let Some(prev) = rec.last_confirmed() {
            core.set_home(k, &prev.backend);
            lru_put(&mut core.sessions, k, prev.into(), usize::MAX);
        } else if let Some(prev_home) = rec.prev_home().map(str::to_string) {
            core.set_home(k, &prev_home);
            core.sessions.shift_remove(k);
        } else if !core.has_inflight_branch_locked(k) {
            core.table.remove(k);
            core.sessions.shift_remove(k);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &self,
        backend_name: Option<&str>,
        is_error: bool,
        ttfb_ms: Option<f64>,
        duration_ms: Option<f64>,
        bytes_in: u64,
        bytes_out: u64,
        ts: Option<f64>,
    ) {
        let now = ts.unwrap_or_else(|| self.now());
        let mut core = self.core.lock().expect("router core poisoned");
        core.prune_records_locked(now);
        core.total_bytes_in += bytes_in;
        core.total_bytes_out += bytes_out;
        if let Some(name) = backend_name {
            if let Some(b) = core.backend_mut(name) {
                b.bytes_in += bytes_in;
                b.bytes_out += bytes_out;
            }
        }
        if core.records.len() >= core.history_size {
            core.records.pop_front();
        }
        core.records.push_back(TrafficRecord {
            ts: now,
            backend: backend_name.map(String::from),
            is_error,
            ttfb_ms: ttfb_ms.map(windows::round2),
            duration_ms: duration_ms.map(windows::round2),
            bytes_in,
            bytes_out,
        });
    }

    /// Probe reachability of one backend using TTL cache and per-backend async lock.
    /// NEVER holds `Mutex<RouterCore>` across `.await`.
    pub async fn reachable(&self, name: &str) -> bool {
        if let Some(cached) = self.cached_reach(name) {
            return cached;
        }
        let Some(probe_lock) = self.probe_locks.get(name) else {
            return false;
        };
        let _guard = probe_lock.lock().await;
        if let Some(cached) = self.cached_reach(name) {
            return cached;
        }
        let spec = {
            let core = self.core.lock().expect("router core poisoned");
            core.backend(name).map(|b| b.spec.clone())
        };
        let Some(spec) = spec else {
            return false;
        };
        let probed = self.prober.probe(&spec).await;
        let ok = probed.is_ok();

        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            if b.is_down(now) {
                return false;
            }
            b.reach = Reachability::Cached {
                ok,
                until: now + self.probe_ttl,
            };
            match probed {
                Ok(()) => b.clear_error(),
                Err(error) => b.note_error(error),
            }
        }
        ok
    }

    fn cached_reach(&self, name: &str) -> Option<bool> {
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let b = core.backend(name)?;
        match b.reach {
            Reachability::Sleeping => Some(false),
            Reachability::Down { until } if now < until => Some(false),
            Reachability::Cached { ok, until } if now < until => Some(ok),
            _ => None,
        }
    }

    /// Probe `/health` across awake backends concurrently (returns `true` as soon as any responds 200).
    pub async fn any_healthy(&self) -> bool {
        let specs: Vec<BackendSpec> = {
            let core = self.core.lock().expect("router core poisoned");
            core.backends
                .iter()
                .filter(|b| !matches!(b.reach, Reachability::Sleeping))
                .map(|b| b.spec.clone())
                .collect()
        };
        any_true(specs.into_iter().map(|spec| async move { self.prober.probe(&spec).await.is_ok() })).await
    }

    /// Build `/router.json` payload.
    pub fn report(&self, cluster: &dyn ClusterApi) -> Value {
        let drained = self.collect_drained_from(cluster);
        let drained_set: HashSet<String> = drained.into_iter().collect();
        let (mode, n) = cluster.layout_mode_n();
        let cluster_snap = cluster.cluster_stats();

        let (keys, mut groups_map) = {
            let now = self.now();
            let core = self.core.lock().expect("router core poisoned");
            let mut gm = Map::new();
            for b in &core.backends {
                let mut g = Map::new();
                Counters::of(b).insert_into(&mut g);
                g.insert(
                    "drained".into(),
                    Value::from(drained_set.contains(&b.spec.name)),
                );
                g.insert("down".into(), Value::from(b.is_down(now)));
                g.insert("last_error".into(), Value::from(b.last_error.clone()));
                g.insert("at".into(), Value::from(b.spec.addr()));
                g.insert("box".into(), Value::from(b.spec.box_name.clone()));
                gm.insert(b.spec.name.clone(), Value::Object(g));
            }
            (core.table.homes.len(), gm)
        };

        if let Some(formed) = cluster_snap.pointer("/switcher/formed").and_then(Value::as_array) {
            mirror_group_occupancy(&mut groups_map, formed);
        } else if mode == "tp4" {
            let leader_inflight = cluster_snap
                .get("leader")
                .and_then(|v| v.as_str())
                .and_then(|l| groups_map.get(l))
                .or_else(|| groups_map.values().next())
                .and_then(|g| g.get("inflight"))
                .and_then(|v| v.as_u64());
            if let Some(linf) = leader_inflight {
                for g in groups_map.values_mut() {
                    if let Some(obj) = g.as_object_mut() {
                        obj.insert("inflight".into(), Value::from(linf));
                    }
                }
            }
        }

        let mut out = Map::new();
        out.insert("keys".into(), Value::from(keys));
        out.insert("groups".into(), Value::Object(groups_map));
        out.insert(
            "layout".into(),
            serde_json::json!({"mode": mode, "N": n}),
        );
        if !cluster_snap.is_null() {
            out.insert("cluster".into(), cluster_snap);
        }
        Value::Object(out)
    }

    /// Build `/stats.json` payload (exact v1 schema + `"layout"` + optional `"cluster"`).
    /// NEVER emits secrets (`api_key`, etc.).
    pub async fn stats(&self, cluster: &dyn ClusterApi) -> Value {
        let drained: HashSet<String> = self.collect_drained_from(cluster).into_iter().collect();
        let layout_stats = cluster.layout_stats();
        let cluster_stats = cluster.cluster_stats();

        let (now, keys_n, sess_total, tot_in, tot_out, recs, snaps, sess_by_group) = {
            let now = self.now();
            let mut core = self.core.lock().expect("router core poisoned");
            core.prune_records_locked(now);
            core.prune_sessions_locked(now);

            let mut sess_by_group: HashMap<String, usize> = HashMap::new();
            for rec in core.sessions.values() {
                *sess_by_group.entry(rec.backend.clone()).or_default() += 1;
            }
            (
                now,
                core.table.homes.len(),
                core.sessions.len(),
                core.total_bytes_in,
                core.total_bytes_out,
                core.records.iter().cloned().collect::<Vec<TrafficRecord>>(),
                core.backends.clone(),
                sess_by_group,
            )
        };

        let reach_results = join_all(snaps.iter().map(|b| async move {
            let ok = !b.is_down(now) && self.reachable(&b.spec.name).await;
            (b.spec.name.clone(), ok)
        }))
        .await;
        let reach_map: HashMap<String, bool> = reach_results.into_iter().collect();

        let mut by_group: HashMap<&str, Vec<TrafficRecord>> = snaps
            .iter()
            .map(|b| (b.spec.name.as_str(), Vec::new()))
            .collect();
        for r in &recs {
            if let Some(bname) = r.backend.as_deref() {
                if let Some(vec) = by_group.get_mut(bname) {
                    vec.push(r.clone());
                }
            }
        }

        let mut groups = Map::new();
        let mut totals = Counters::default();
        for b in &snaps {
            let name = &b.spec.name;
            let down = b.is_down(now) || !reach_map.get(name).copied().unwrap_or(false);
            let is_borrowed = layout_stats
                .get(name)
                .and_then(|v| v.get("borrowed"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let state = GroupState::of(is_borrowed, drained.contains(name), down);
            let grecs = by_group.get(name.as_str()).map(Vec::as_slice).unwrap_or(&[]);

            let counters = Counters::of(b);
            totals += counters;
            let mut g = Map::new();
            counters.insert_into(&mut g);
            g.insert("down".into(), Value::from(down));
            g.insert("state".into(), Value::from(state.as_str()));
            g.insert("last_error".into(), Value::from(self.last_error(name)));
            g.insert("at".into(), Value::from(b.spec.addr()));
            g.insert("box".into(), Value::from(b.spec.box_name.clone()));
            g.insert(
                "sessions".into(),
                Value::from(sess_by_group.get(name).copied().unwrap_or(0)),
            );
            g.insert("bytes_in".into(), Value::from(b.bytes_in));
            g.insert("bytes_out".into(), Value::from(b.bytes_out));
            g.insert("windows".into(), windows_json(grecs, now));
            g.insert(
                "series_1h".into(),
                serde_json::to_value(windows::summarize_series(grecs, now)).unwrap_or(Value::Null),
            );
            groups.insert(name.clone(), Value::Object(g));
        }

        let mut total = Map::new();
        totals.insert_into(&mut total);
        total.insert("bytes_in".into(), Value::from(tot_in));
        total.insert("bytes_out".into(), Value::from(tot_out));
        total.insert("windows".into(), windows_json(&recs, now));
        total.insert(
            "series_1h".into(),
            serde_json::to_value(windows::summarize_series(&recs, now)).unwrap_or(Value::Null),
        );

        let mut out = Map::new();
        out.insert("title".into(), Value::from(self.title.clone()));
        out.insert("keys".into(), Value::from(keys_n));
        out.insert("sessions".into(), Value::from(sess_total));
        out.insert("start_time".into(), Value::from(self.start_time));
        out.insert(
            "uptime_s".into(),
            Value::from(round_dp((now - self.start_mono).max(0.0), 3)),
        );
        out.insert("total".into(), Value::Object(total));
        out.insert("groups".into(), Value::Object(groups));
        out.insert("layout".into(), layout_stats);
        if !cluster_stats.is_null() {
            out.insert("cluster".into(), cluster_stats);
        }

        let sticky_snap = self.sticky_store.get().map(|s| s.stats());
        if let Some(st) = sticky_snap {
            out.insert("sticky".into(), serde_json::to_value(st).unwrap_or(Value::Null));
        }

        let req_log_snap = self.request_log_stats_fn.get().and_then(|f| f());
        if let Some(rl) = req_log_snap {
            out.insert("request_log".into(), rl);
        }

        Value::Object(out)
    }

    /// Stats helper for pure v1 callers using `NoopCluster`.
    pub async fn stats_v1(&self) -> Value {
        self.stats(&NoopCluster).await
    }

    // --- StickyStore internal helpers ---

    pub(crate) fn sticky_table_snapshot(&self) -> Vec<(String, String)> {
        self.sticky_table_versioned().1
    }

    pub(crate) fn sticky_table_versioned(&self) -> (u64, Vec<(String, String)>) {
        let core = self.core.lock().expect("router core poisoned");
        let homes = core
            .table
            .homes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        (core.table.generation, homes)
    }

    pub(crate) fn replace_sticky_table(&self, table: IndexMap<String, String>) -> u64 {
        let mut core = self.core.lock().expect("router core poisoned");
        core.table.replace(table)
    }

    pub(crate) fn key_meta_snapshot(&self) -> (u64, IndexMap<String, KeyMeta>) {
        let core = self.core.lock().expect("router core poisoned");
        (core.key_meta_generation, core.key_meta.clone())
    }

    pub(crate) fn replace_key_meta(&self, meta: IndexMap<String, KeyMeta>) -> u64 {
        let mut core = self.core.lock().expect("router core poisoned");
        core.key_meta = meta;
        core.key_meta_generation += 1;
        core.key_meta_generation
    }
}

/// `/stats.json` group state, highest precedence first.
#[derive(Debug, Clone, Copy)]
enum GroupState {
    Borrowed,
    Drained,
    Down,
    Serving,
}

impl GroupState {
    fn of(borrowed: bool, drained: bool, down: bool) -> Self {
        match (borrowed, drained, down) {
            (true, _, _) => Self::Borrowed,
            (false, true, _) => Self::Drained,
            (false, false, true) => Self::Down,
            (false, false, false) => Self::Serving,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Borrowed => "borrowed",
            Self::Drained => "drained",
            Self::Down => "down",
            Self::Serving => "serving",
        }
    }
}

fn windows_json(recs: &[TrafficRecord], now: f64) -> Value {
    serde_json::to_value(windows::windows_for(recs, now)).unwrap_or(Value::Null)
}

// --- HTTP Health & Metrics Helpers ---

/// `GET path` over a fresh HTTP/1.1 connection to `addr`; errors read as `connect: ..` / `health: ..`.
async fn http1_get(
    addr: &str,
    path: &str,
    bearer: Option<&str>,
) -> Result<hyper::Response<hyper::body::Incoming>, String> {
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| format!("health: {}", error_chain(&e)))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method("GET")
        .uri(path)
        .header(header::HOST, addr)
        .header(header::CONNECTION, "close");
    if let Some(key) = bearer.filter(|k| !k.is_empty()) {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
    }
    let req = builder
        .body(Empty::<Bytes>::new())
        .map_err(|e| format!("health: {e}"))?;
    sender
        .send_request(req)
        .await
        .map_err(|e| format!("health: {}", error_chain(&e)))
}

/// Probe `GET /health` on `backend` with `timeout`. `Ok` iff status == 200; `Err` says what failed.
pub async fn probe_health(backend: &BackendSpec, timeout: Duration) -> Result<(), String> {
    if backend.scheme != "http" {
        return Err(format!("unsupported scheme: {}", backend.scheme));
    }
    let attempt = async {
        let resp = http1_get(&backend.addr(), "/health", None).await?;
        let code = resp.status().as_u16();
        if code != 200 {
            return Err(format!("health: HTTP {code}"));
        }
        let _ = Limited::new(resp.into_body(), 65536).collect().await;
        Ok(())
    };
    tokio::time::timeout(timeout, attempt)
        .await
        .unwrap_or_else(|_| Err(format!("health: timed out after {}s", timeout.as_secs_f64())))
}

/// Fetch `GET /metrics.json` from `backend`, injecting `Authorization: Bearer <api_key>` when configured.
/// Returns `(status, body_bytes, content_type)`, or `(502, [], "application/json")` on connection/timeout error.
pub async fn fetch_metrics(
    backend: &BackendSpec,
    api_key: Option<&str>,
    timeout: Duration,
) -> (u16, Vec<u8>, String) {
    let failed = || (502, Vec::new(), "application/json".to_string());
    if backend.scheme != "http" {
        return failed();
    }
    let res = tokio::time::timeout(timeout, async {
        let resp = http1_get(&backend.addr(), "/metrics.json", api_key).await.ok()?;
        let status = resp.status().as_u16();
        let ctype = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/json")
            .to_string();
        let body = Limited::new(resp.into_body(), 16 * 1024 * 1024)
            .collect()
            .await
            .ok()?
            .to_bytes()
            .to_vec();
        Some((status, body, ctype))
    })
    .await;
    res.ok().flatten().unwrap_or_else(failed)
}

// --- Hashing, Parsing & Memory-Refusal Helpers ---

/// A formed group works as one unit, so every member shows its leader's occupancy.
fn mirror_group_occupancy(groups_map: &mut Map<String, Value>, formed: &[Value]) {
    for group in formed {
        let leader_inflight = group
            .get("leader")
            .and_then(Value::as_str)
            .and_then(|leader| groups_map.get(leader))
            .and_then(|g| g.get("inflight"))
            .cloned();
        let Some(inflight) = leader_inflight else {
            continue;
        };
        let members = group.get("members").and_then(Value::as_array);
        for member in members.into_iter().flatten().filter_map(Value::as_str) {
            if let Some(obj) = groups_map.get_mut(member).and_then(Value::as_object_mut) {
                obj.insert("inflight".into(), inflight.clone());
            }
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

static UUID_COUNTER: AtomicU64 = AtomicU64::new(1);

fn uuid_hex_8() -> String {
    let n = UUID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = (unix_now_s() * 1_000_000.0) as u64;
    let mixed = ts ^ (n.wrapping_mul(0x9e3779b97f4a7c15));
    format!("{:08x}", (mixed ^ (mixed >> 32)) as u32)
}

/// Extract text from OpenAI/Anthropic `content` (string or list of `{"text": ...}` blocks).
pub fn text_of(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => {
            let mut out = String::new();
            for item in items {
                if let Some(obj) = item.as_object() {
                    if let Some(Value::String(t)) = obj.get("text") {
                        out.push_str(t);
                    }
                }
            }
            out
        }
        _ => String::new(),
    }
}

/// Derive the sticky conversation key from a decoded JSON request and optional `messages`.
pub fn conversation_key_of(req: &Value, msgs: Option<&Value>) -> Option<String> {
    let seed = if let Some(Value::Array(arr)) = msgs {
        let mut system = String::new();
        let mut first_user = String::new();
        let mut found_user = false;
        for m in arr {
            let Some(obj) = m.as_object() else {
                continue;
            };
            let role = obj.get("role").and_then(|v| v.as_str());
            if role == Some("system") {
                system.push_str(&text_of(obj.get("content")));
            } else if !found_user && role == Some("user") {
                first_user = text_of(obj.get("content"));
                found_user = true;
            }
        }
        format!("{system}\0{first_user}")
    } else {
        let p = match req.get("prompt") {
            None | Some(Value::Null) => String::new(),
            Some(Value::String(s)) => s.clone(),
            Some(Value::Bool(b)) => (if *b { "True" } else { "False" }).to_string(),
            Some(other) => other.to_string(),
        };
        p.chars().take(4096).collect()
    };

    if seed.trim_matches('\0').is_empty() {
        None
    } else {
        Some(sha256_hex(seed.as_bytes()))
    }
}

/// Parse a POST request body into `(sticky_key, messages, decoded_request)`.
pub fn parse_request(body: &[u8]) -> (Option<String>, Option<Vec<Value>>, Option<Value>) {
    let Ok(req) = serde_json::from_slice::<Value>(body) else {
        return (None, None, None);
    };
    if !req.is_object() {
        return (None, None, None);
    }
    let msgs_val = req.get("messages");
    let messages = match msgs_val {
        Some(Value::Array(arr)) if arr.iter().all(|m| m.is_object()) => Some(arr.clone()),
        _ => None,
    };
    let key = conversation_key_of(&req, msgs_val);
    (key, messages, Some(req))
}

/// Parse a POST request body into `(sticky_key, messages)`.
pub fn parse_conversation(body: &[u8]) -> (Option<String>, Option<Vec<Value>>) {
    let (key, messages, _) = parse_request(body);
    (key, messages)
}

/// Extract only the sticky conversation key from a POST request body.
pub fn conversation_key(body: &[u8]) -> Option<String> {
    parse_conversation(body).0
}

fn skip_json_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r' | b'\n') {
        pos += 1;
    }
    pos
}

fn scan_json_string(bytes: &[u8], start: usize) -> Result<usize, String> {
    if start >= bytes.len() || bytes[start] != b'"' {
        return Err("expected string".into());
    }
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Ok(i + 1),
            b'\\' => {
                i += 1;
                if i >= bytes.len() {
                    return Err("unterminated escape".into());
                }
                if bytes[i] == b'u' {
                    if i + 4 >= bytes.len()
                        || !bytes[i + 1..i + 5].iter().all(u8::is_ascii_hexdigit)
                    {
                        return Err("invalid unicode escape".into());
                    }
                    i += 5;
                } else {
                    i += 1;
                }
            }
            c if c < 0x20 => return Err("unescaped control char".into()),
            _ => i += 1,
        }
    }
    Err("unterminated string".into())
}

fn scan_json_value(s: &str, start: usize, depth: usize) -> Result<usize, String> {
    if depth > 256 {
        return Err("recursion limit".into());
    }
    let bytes = s.as_bytes();
    if start >= bytes.len() {
        return Err("unexpected EOF".into());
    }
    match bytes[start] {
        b'"' => scan_json_string(bytes, start),
        b'{' | b'[' => {
            let (close, is_object) = if bytes[start] == b'{' {
                (b'}', true)
            } else {
                (b']', false)
            };
            let mut pos = skip_json_ws(bytes, start + 1);
            if bytes.get(pos) == Some(&close) {
                return Ok(pos + 1);
            }
            loop {
                pos = skip_json_ws(bytes, pos);
                if is_object {
                    pos = scan_json_string(bytes, pos)?;
                    pos = skip_json_ws(bytes, pos);
                    if bytes.get(pos) != Some(&b':') {
                        return Err("expected ':'".into());
                    }
                    pos = skip_json_ws(bytes, pos + 1);
                }
                pos = scan_json_value(s, pos, depth + 1)?;
                pos = skip_json_ws(bytes, pos);
                match bytes.get(pos) {
                    None => {
                        return Err(if is_object { "unterminated object" } else { "unterminated array" }.into())
                    }
                    Some(b',') => pos += 1,
                    Some(&c) if c == close => return Ok(pos + 1),
                    _ => {
                        return Err(format!("expected ',' or '{}'", close as char));
                    }
                }
            }
        }
        b't' | b'f' | b'n' => {
            let lit: &[u8] = match bytes[start] {
                b't' => b"true",
                b'f' => b"false",
                _ => b"null",
            };
            if bytes[start..].starts_with(lit) {
                Ok(start + lit.len())
            } else {
                Err("invalid literal".into())
            }
        }
        b'-' | b'0'..=b'9' => {
            let mut i = start;
            if bytes[i] == b'-' {
                i += 1;
            }
            if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                return Err("invalid number".into());
            }
            if bytes[i] == b'0' {
                i += 1;
            } else {
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < bytes.len() && bytes[i] == b'.' {
                i += 1;
                if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                    return Err("invalid fraction".into());
                }
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
                i += 1;
                if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
                    i += 1;
                }
                if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                    return Err("invalid exponent".into());
                }
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            Ok(i)
        }
        _ => Err("unexpected token".into()),
    }
}

/// Walk the top-level object of `text`, calling `f(field_name, value_start, value_end)` per field.
fn for_each_top_level_field(
    text: &str,
    mut f: impl FnMut(&str, usize, usize),
) -> Result<(), String> {
    let bytes = text.as_bytes();
    let mut pos = skip_json_ws(bytes, 0);
    if bytes.get(pos) != Some(&b'{') {
        return Err("expected '{'".into());
    }
    pos += 1;
    loop {
        pos = skip_json_ws(bytes, pos);
        match bytes.get(pos) {
            None => return Err("unexpected EOF".into()),
            Some(b'}') => return Ok(()),
            _ => {}
        }
        let key_end = scan_json_string(bytes, pos)?;
        let field_name: String = serde_json::from_str(&text[pos..key_end])
            .map_err(|e| format!("invalid key string: {e}"))?;
        pos = skip_json_ws(bytes, key_end);
        if bytes.get(pos) != Some(&b':') {
            return Err("expected ':'".into());
        }
        let val_start = skip_json_ws(bytes, pos + 1);
        let val_end = scan_json_value(text, val_start, 0)?;
        f(&field_name, val_start, val_end);
        pos = skip_json_ws(bytes, val_end);
        match bytes.get(pos) {
            None => return Err("unexpected EOF after value".into()),
            Some(b',') => pos += 1,
            Some(b'}') => return Ok(()),
            _ => return Err("expected ',' or '}'".into()),
        }
    }
}

/// Exact byte scanner preserving raw JSON text & schema key order for `CHAT_CACHE_FIELDS`.
pub fn raw_cache_variant(body: &[u8]) -> Result<IndexMap<String, String>, String> {
    let text = std::str::from_utf8(body).map_err(|e| e.to_string())?;
    let text = text.strip_prefix('\u{FEFF}').unwrap_or(text);
    let mut fields: HashMap<&str, &str> = HashMap::new();
    for_each_top_level_field(text, |name, start, end| {
        if let Some(&field) = CHAT_CACHE_FIELDS.iter().find(|f| **f == name) {
            fields.insert(field, &text[start..end]);
        }
    })?;
    Ok(CHAT_CACHE_FIELDS
        .iter()
        .filter_map(|f| fields.get(f).map(|v| (f.to_string(), v.to_string())))
        .collect())
}

/// Replace top-level JSON string `"model"` values in-place while preserving every other byte
/// (whitespace, key order, and nested objects like `tools` / `messages` for KV prefix caching).
pub fn rewrite_top_level_model(body: &[u8], replacement: &str) -> Option<Vec<u8>> {
    let raw_text = std::str::from_utf8(body).ok()?;
    let text = raw_text.strip_prefix('\u{FEFF}').unwrap_or(raw_text);
    let bom_len = raw_text.len() - text.len();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for_each_top_level_field(text, |name, start, end| {
        if name == "model" && text.as_bytes().get(start) == Some(&b'"') {
            spans.push((bom_len + start, bom_len + end));
        }
    })
    .ok()?;
    if spans.is_empty() {
        return None;
    }
    let encoded = serde_json::to_string(replacement).ok()?;
    let mut out = Vec::with_capacity(body.len() + spans.len() * encoded.len());
    let mut cursor = 0usize;
    for (start, end) in spans {
        out.extend_from_slice(&body[cursor..start]);
        out.extend_from_slice(encoded.as_bytes());
        cursor = end;
    }
    out.extend_from_slice(&body[cursor..]);
    Some(out)
}

/// Extract chat cache variant fields, falling back to `serde_json` decode if raw scan fails.
pub fn chat_cache_variant(body: &[u8]) -> IndexMap<String, String> {
    if let Ok(v) = raw_cache_variant(body) {
        return v;
    }
    let Ok(Value::Object(req)) = serde_json::from_slice::<Value>(body) else {
        return IndexMap::new();
    };
    let mut out = IndexMap::new();
    for &field in CHAT_CACHE_FIELDS {
        if let Some(val) = req.get(field) {
            if let Ok(s) = serde_json::to_string(val) {
                out.insert(field.to_string(), s);
            }
        }
    }
    out
}

/// Serializes a `Value` with object keys in sorted order, without building a sorted copy.
struct Canonical<'a>(&'a Value);

impl Serialize for Canonical<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(map) => {
                let mut fields: Vec<(&String, &Value)> = map.iter().collect();
                fields.sort_unstable_by_key(|(k, _)| *k);
                serializer.collect_map(fields.into_iter().map(|(k, v)| (k, Canonical(v))))
            }
            Value::Array(items) => serializer.collect_seq(items.iter().map(Canonical)),
            scalar => scalar.serialize(serializer),
        }
    }
}

/// Compute cumulative SHA-256 hash chain matching `ds41-router.py:3792-3799`:
/// insertion-order `variant` seed + sorted-key message JSON blobs.
///
/// Hashing a long conversation is the costly part of routing it, so the proxy builds the chain
/// once per request, outside the core lock, and hands it to the `*_chain` methods.
pub fn message_chain(
    messages: &[Value],
    variant: Option<&IndexMap<String, String>>,
) -> Vec<String> {
    let seed_hash = match variant {
        Some(v) if !v.is_empty() => {
            let seed = serde_json::to_string(v).unwrap_or_default();
            sha256_hex(seed.as_bytes())
        }
        _ => String::new(),
    };

    let mut chain = Vec::with_capacity(messages.len() + 1);
    chain.push(seed_hash);
    let mut blob = Vec::new();
    for m in messages {
        blob.clear();
        // Writing a `Value` into a `Vec` cannot fail.
        let _ = serde_json::to_writer(&mut blob, &Canonical(m));
        let mut hasher = Sha256::new();
        hasher.update(chain.last().expect("chain non-empty"));
        hasher.update(&blob);
        chain.push(hex::encode(hasher.finalize()));
    }
    chain
}

fn common_prefix_len(a: &[String], b: &[String]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

/// Find the most recent matching session id along `chain`.
pub fn continued_session(
    sids: &IndexMap<String, SessionEntry>,
    chain: &[String],
) -> Option<String> {
    let length = chain.len().saturating_sub(1);
    for (sid, entry) in sids.iter().rev() {
        if entry.count <= length && chain[entry.count] == entry.tip {
            return Some(sid.clone());
        }
    }
    None
}

pub(crate) fn obj_is_memory_refusal(v: &Value) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };
    let err = obj.get("error");
    if let Some(Value::String(s)) = err {
        return crate::util::text_is_memory_refusal(s);
    }
    let target = match err {
        Some(Value::Object(e)) => e,
        _ if !obj.contains_key("choices") => obj,
        _ => return false,
    };
    let reason = if target.contains_key("reason") {
        target.get("reason")
    } else {
        obj.get("reason")
    };
    if let Some(r) = reason {
        if !r.is_null() {
            return r
                .as_str()
                .map(|s| MEMORY_REFUSAL_REASONS.contains(&s))
                .unwrap_or(false);
        }
    }
    target
        .get("message")
        .and_then(|m| m.as_str())
        .map(crate::util::text_is_memory_refusal)
        .unwrap_or(false)
}

/// Return true when a backend buffered JSON body or SSE stream tail indicates GPU memory refusal.
pub fn is_memory_refusal(body: &[u8], is_stream: bool) -> bool {
    if body.is_empty() {
        return false;
    }
    if is_stream {
        let text = String::from_utf8_lossy(body);
        let payloads: Vec<&str> = text
            .lines()
            .filter_map(|line| line.strip_prefix("data:").map(str::trim))
            .collect();
        for payload in payloads.into_iter().rev() {
            if let Ok(obj) = serde_json::from_str::<Value>(payload) {
                if obj_is_memory_refusal(&obj) {
                    return true;
                }
            }
        }
        return false;
    }
    if let Ok(val) = serde_json::from_slice::<Value>(body) {
        obj_is_memory_refusal(&val)
    } else {
        let text = String::from_utf8_lossy(body);
        text.contains("\"reason\":\"memory_refused\"") || crate::util::text_is_memory_refusal(&text)
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub fn make_spec(name: &str, port: u16, box_name: &str) -> BackendSpec {
        BackendSpec {
            name: name.to_string(),
            url: format!("http://127.0.0.1:{port}"),
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port,
            box_name: box_name.to_string(),
            mem_total_gb: Some(256.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        }
    }

    pub struct StaticProber {
        pub up: Arc<Mutex<HashMap<String, bool>>>,
        pub calls: Arc<Mutex<HashMap<String, usize>>>,
    }

    impl StaticProber {
        pub fn new(initial: &[(&str, bool)]) -> Arc<Self> {
            let mut up = HashMap::new();
            let mut calls = HashMap::new();
            for &(n, ok) in initial {
                up.insert(n.to_string(), ok);
                calls.insert(n.to_string(), 0);
            }
            Arc::new(Self {
                up: Arc::new(Mutex::new(up)),
                calls: Arc::new(Mutex::new(calls)),
            })
        }
    }

    #[async_trait]
    impl HealthProber for StaticProber {
        async fn probe(&self, backend: &BackendSpec) -> Result<(), String> {
            let mut c = self.calls.lock().unwrap();
            *c.entry(backend.name.clone()).or_insert(0) += 1;
            let u = self.up.lock().unwrap();
            match u.get(&backend.name) {
                Some(true) => Ok(()),
                _ => Err("probe: down".to_string()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn test_conversation_key_and_raw_cache_variant() {
        let body1 = br#"{"model":"ds41","messages":[{"role":"system","content":"be concise"},{"role":"user","content":"hello"}]}"#;
        let body2 = br#"{"model":"ds41","messages":[{"role":"system","content":"be concise"},{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]}"#;
        let k1 = conversation_key(body1);
        let k2 = conversation_key(body2);
        assert!(k1.is_some());
        assert_eq!(k1, k2);

        assert!(conversation_key(br#"{"messages":[]}"#).is_none());
        assert!(conversation_key(b"not-json").is_none());
        assert!(conversation_key(br#"{"prompt":"complete me"}"#).is_some());

        // Exact raw whitespace + nested key order preserved!
        let raw_body = br#"{"tools": [ {"b": 1, "a": 2} ], "model": "ds41", "extra": 99}"#;
        let variant = raw_cache_variant(raw_body).unwrap();
        let keys: Vec<&String> = variant.keys().collect();
        assert_eq!(keys, vec!["model", "tools"]);
        assert_eq!(variant["model"], "\"ds41\"");
        assert_eq!(variant["tools"], "[ {\"b\": 1, \"a\": 2} ]");

        // UTF-8 BOM + escaped key (ablation stays in cache variant for key isolation)
        let bom_body = "\u{FEFF}{\"mo\\u0064el\": \"x\", \"ablation\": true}".as_bytes();
        let v_bom = raw_cache_variant(bom_body).unwrap();
        assert_eq!(v_bom["model"], "\"x\"");
        assert_eq!(v_bom["ablation"], "true");

        // rewrite_top_level_model preserves nested JSON & raw tools byte-for-byte
        let raw_live = br#"{"tools": [ {"b": 1, "a": 2} ], "model": "live", "messages": [{"role":"user","content":"{\"model\":\"live\"}"}]}"#;
        let rewritten = rewrite_top_level_model(raw_live, "DeepSeek-V4.1-Flash-1214").unwrap();
        assert_eq!(
            std::str::from_utf8(&rewritten).unwrap(),
            r#"{"tools": [ {"b": 1, "a": 2} ], "model": "DeepSeek-V4.1-Flash-1214", "messages": [{"role":"user","content":"{\"model\":\"live\"}"}]}"#
        );
        let v_rewritten = raw_cache_variant(&rewritten).unwrap();
        assert_eq!(v_rewritten["model"], "\"DeepSeek-V4.1-Flash-1214\"");
        assert_eq!(v_rewritten["tools"], "[ {\"b\": 1, \"a\": 2} ]");

        // BOM + escaped key name still rewrites cleanly
        let bom_live = "\u{FEFF}{\"mo\\u0064el\": \"live\", \"messages\": []}".as_bytes();
        let bom_rewritten = rewrite_top_level_model(bom_live, "Primary-1").unwrap();
        assert_eq!(
            std::str::from_utf8(&bom_rewritten).unwrap(),
            "\u{FEFF}{\"mo\\u0064el\": \"Primary-1\", \"messages\": []}"
        );
        assert!(rewrite_top_level_model(br#"{"messages":[]}"#, "Primary-1").is_none());
    }

    #[test]
    fn test_message_chain_parity_with_python() {
        // Verify exact SHA-256 chain parity against Python's json.dumps behavior:
        // seed: '{"model":"ds41","tools":[{"b":1,"a":2}]}'
        // msg0: '{"content":"hi","role":"user"}' (sorted keys!)
        let mut variant = IndexMap::new();
        variant.insert("model".to_string(), "\"ds41\"".to_string());
        variant.insert("tools".to_string(), "[{\"b\":1,\"a\":2}]".to_string());
        let msgs = vec![serde_json::json!({"role": "user", "content": "hi"})];
        let chain = message_chain(&msgs, Some(&variant));
        assert_eq!(chain.len(), 2);

        let expected_seed = sha256_hex(br#"{"model":"\"ds41\"","tools":"[{\"b\":1,\"a\":2}]"}"#);
        assert_eq!(chain[0], expected_seed);
        let expected_tip = sha256_hex(format!("{expected_seed}{{\"content\":\"hi\",\"role\":\"user\"}}").as_bytes());
        assert_eq!(chain[1], expected_tip);
    }

    /// The pre-streaming implementation: sorted deep clone, serialize, concatenate, hash.
    fn cloning_chain_oracle(messages: &[Value]) -> Vec<String> {
        fn sorted(v: &Value) -> Value {
            match v {
                Value::Object(map) => {
                    let fields: BTreeMap<&String, Value> =
                        map.iter().map(|(k, v)| (k, sorted(v))).collect();
                    Value::Object(fields.into_iter().map(|(k, v)| (k.clone(), v)).collect())
                }
                Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
                other => other.clone(),
            }
        }
        let mut chain = vec![String::new()];
        for m in messages {
            let blob = serde_json::to_string(&sorted(m)).unwrap();
            let combined = format!("{}{blob}", chain.last().unwrap());
            chain.push(sha256_hex(combined.as_bytes()));
        }
        chain
    }

    #[test]
    fn message_chain_is_bit_identical_on_nested_unicode_and_numeric_messages() {
        let msgs: Vec<Value> = serde_json::from_str(
            r#"[
              {"role":"user","content":[{"type":"text","text":"héllo 🌊 \u0000 \n \"q\""},{"z":null,"a":true}]},
              {"tool_calls":[{"function":{"name":"f","arguments":"{}"},"id":"1"}],"role":"assistant","content":""},
              {"Z":1,"a":2,"é":3,"_":4,"10":5,"9":6,"":7},
              {"n":[0,-0,-1,18446744073709551615,-9223372036854775808,1.0,-0.0,1e300,5e-324,0.1]},
              "bare string", 7, [], {}
            ]"#,
        )
        .unwrap();
        assert_eq!(message_chain(&msgs, None), cloning_chain_oracle(&msgs));
    }

    #[test]
    fn precomputed_chain_survives_retries_across_divergent_branches() {
        let r = Router::builder(vec![
            make_spec("A", 11301, "s1"),
            make_spec("B", 11302, "s2"),
        ])
        .build();
        let turn = |last: &str| {
            vec![
                serde_json::json!({"role": "user", "content": "root"}),
                serde_json::json!({"role": "assistant", "content": "ok"}),
                serde_json::json!({"role": "user", "content": last}),
            ]
        };
        let (one, two) = (message_chain(&turn("one"), None), message_chain(&turn("two"), None));

        // A refused attempt drops its guard; the retry reuses the same chain on the next backend.
        let (_, refused) = r.claim_chain_for_backend("k", &one, "A");
        drop(refused);
        let (sid_one, guard_one) = r.claim_chain_for_backend("k", &one, "B");
        let (sid_two, guard_two) = r.claim_chain_for_backend("k", &two, "B");
        assert_ne!(sid_one, sid_two);
        assert_eq!(r.commit_chain("k", &sid_one, one.clone(), "B"), sid_one);
        assert_eq!(r.commit_chain("k", &sid_two, two.clone(), "B"), sid_two);
        drop((guard_one, guard_two));

        assert_eq!(r.peek_chain("k", &one).as_deref(), Some(sid_one.as_str()));
        assert_eq!(r.peek_session("k", &turn("two"), None).as_deref(), Some(sid_two.as_str()));
    }

    #[test]
    fn test_assign_session_and_branching() {
        let r = Router::builder(vec![make_spec("A", 11301, "s1")]).build();
        let t1 = vec![serde_json::json!({"role": "user", "content": "hi"})];
        let t2 = vec![
            serde_json::json!({"role": "user", "content": "hi"}),
            serde_json::json!({"role": "assistant", "content": "hey"}),
            serde_json::json!({"role": "user", "content": "q2"}),
        ];
        let branch = vec![
            serde_json::json!({"role": "user", "content": "hi"}),
            serde_json::json!({"role": "assistant", "content": "hey"}),
            serde_json::json!({"role": "user", "content": "alt"}),
        ];
        let key = conversation_key_of(&Value::Null, Some(&Value::Array(t1.clone()))).unwrap();
        let mut variant = IndexMap::new();
        variant.insert("model".to_string(), "\"m\"".to_string());

        let (cand1, g1) = r.claim_branch_for_backend(&key, &t1, Some(&variant), "A");
        let sid1 = r.commit_session_branch(&key, &cand1, &t1, Some(&variant), "A");
        drop(g1);
        assert_eq!(r.peek_session(&key, &t2, Some(&variant)).as_deref(), Some(sid1.as_str()));
        let (cand2, g2) = r.claim_branch_for_backend(&key, &t2, Some(&variant), "A");
        let sid2 = r.commit_session_branch(&key, &cand2, &t2, Some(&variant), "A");
        drop(g2);
        assert_eq!(sid1, sid2);

        assert_eq!(r.peek_session(&key, &branch, Some(&variant)), None);
        let (cand_b, gb) = r.claim_branch_for_backend(&key, &branch, Some(&variant), "A");
        let sid_b = r.commit_session_branch(&key, &cand_b, &branch, Some(&variant), "A");
        drop(gb);
        assert_ne!(sid_b, sid1);
        assert!(sid_b.starts_with(&(key + ".")));
    }

    #[test]
    fn claim_branch_reuses_persisted_key_meta_sid_after_restart() {
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
        ])
        .build();
        let persisted_sid = "conv-restart.deadbeef";
        let mut meta = IndexMap::new();
        meta.insert(
            "conv-restart".to_string(),
            KeyMeta {
                last: 100.0,
                tokens: Some(350_000),
                group: "S2".to_string(),
                sid: Some(persisted_sid.to_string()),
            },
        );
        r.replace_key_meta(meta);

        let msgs = vec![serde_json::json!({"role": "user", "content": "keep going"})];
        // First request on the persisted home backend reuses the branch SID instead of clobbering it with `key`.
        let (sid_s2, g1) = r.claim_branch_for_backend("conv-restart", &msgs, None, "S2");
        assert_eq!(sid_s2, persisted_sid);
        // A concurrent request on a different tip still allocates a distinct branch SID.
        let msgs_other = vec![serde_json::json!({"role": "user", "content": "other branch"})];
        let (sid_concurrent, g2) =
            r.claim_branch_for_backend("conv-restart", &msgs_other, None, "S2");
        assert_ne!(sid_concurrent, persisted_sid);
        assert!(sid_concurrent.starts_with("conv-restart."));
        drop(g2);
        drop(g1);

        // If landing on a different backend while `convs` is still empty, fall back to the base key.
        let (sid_s1, g3) = r.claim_branch_for_backend("conv-restart", &msgs, None, "S1");
        assert_eq!(sid_s1, "conv-restart");
        drop(g3);
    }

    #[test]
    fn test_is_memory_refusal_cases() {
        assert!(is_memory_refusal(
            br#"{"error":{"message":"short","reason":"memory_refused"}}"#,
            false
        ));
        assert!(is_memory_refusal(
            br#"{"error":{"message":"requires ~8000MB GPU memory but only ~4000MB is available"}}"#,
            false
        ));
        assert!(is_memory_refusal(
            br#"{"error":{"message":"This prompt (100 tokens) does not fit in GPU memory"}}"#,
            false
        ));
        assert!(!is_memory_refusal(
            br#"{"error":{"message":"Server ran out of GPU memory during this request."}}"#,
            false
        ));
        assert!(!is_memory_refusal(
            br#"{"error":"Server ran out of GPU memory during this request."}"#,
            false
        ));
        assert!(!is_memory_refusal(
            b"Server ran out of GPU memory during this request.",
            false
        ));
        assert!(!is_memory_refusal(
            br#"{"error":{"message":"requires GPU memory","reason":"other"}}"#,
            false
        ));
        assert!(is_memory_refusal(
            b"data: {\"error\":{\"message\":\"x\",\"reason\":\"memory_refused\"}}\n\n",
            true
        ));
        assert!(!is_memory_refusal(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"GPU memory\"}}]}\n\n",
            true
        ));
    }

    #[test]
    fn test_prompt_credit_gen_prevents_aba() {
        let now = Arc::new(Mutex::new(1000.0));
        let now_c = Arc::clone(&now);
        let r = Router::builder(vec![
            make_spec("A", 11301, "studio1"),
            make_spec("B", 11302, "studio2"),
        ])
        .clock(Arc::new(move || *now_c.lock().unwrap()))
        .build();

        let t1 = vec![serde_json::json!({"role": "user", "content": "hi"})];
        let key = "conv-aba";
        let (cand, _g) = r.claim_branch_for_backend(key, &t1, None, "A");
        let sid = r.commit_session_branch(key, &cand, &t1, None, "A");
        r.remember_prompt(key, &sid, "studio1", 5000);
        let c1 = r.prompt_credit(key, &sid, "studio1").unwrap();
        assert_eq!(c1.tokens, 5000);

        // Invalidate studio1 and re-remember with same token count -> new gen!
        r.invalidate_prompt_credit(&["studio1"]);
        assert!(r.prompt_credit(key, &sid, "studio1").is_none());
        r.remember_prompt(key, &sid, "studio1", 5000);
        let c2 = r.prompt_credit(key, &sid, "studio1").unwrap();
        assert_ne!(c1.gen, c2.gen);

        // Stale c1 MUST NOT be imported into studio2!
        assert!(!r.remember_imported_prompt(key, &sid, "studio1", "studio2", c1));
        assert!(r.prompt_credit(key, &sid, "studio2").is_none());

        // Fresh c2 succeeds!
        assert!(r.remember_imported_prompt(key, &sid, "studio1", "studio2", c2));
        assert_eq!(
            r.prompt_credit(key, &sid, "studio2").map(|c| c.tokens),
            Some(5000)
        );
    }

    #[tokio::test]
    async fn test_stats_and_probe_cache() {
        let now = Arc::new(Mutex::new(100.0));
        let now_c = Arc::clone(&now);
        let prober = StaticProber::new(&[("A", false), ("B", true)]);

        let r = Router::builder(vec![
            make_spec("A", 11301, "studio1"),
            make_spec("B", 11302, "studio2"),
        ])
        .title("Test Cluster")
        .history_size(20)
        .clock(Arc::new(move || *now_c.lock().unwrap()))
        .prober(prober.clone())
        .build();

        let st = r.stats(&NoopCluster).await;
        assert_eq!(st["title"], "Test Cluster");
        assert_eq!(st["groups"]["A"]["down"], true);
        assert_eq!(st["groups"]["A"]["state"], "down");
        assert_eq!(st["groups"]["B"]["down"], false);
        assert_eq!(st["groups"]["B"]["state"], "serving");
        assert_eq!(prober.calls.lock().unwrap()["A"], 1);
        assert_eq!(prober.calls.lock().unwrap()["B"], 1);

        // Within probe TTL -> cached!
        prober.up.lock().unwrap().insert("A".into(), true);
        *now.lock().unwrap() = 101.5;
        let st2 = r.stats(&NoopCluster).await;
        assert_eq!(st2["groups"]["A"]["down"], true);
        assert_eq!(prober.calls.lock().unwrap()["A"], 1);

        // Past probe TTL -> re-probed!
        *now.lock().unwrap() = 100.0 + PROBE_TTL_S + 0.1;
        let st3 = r.stats(&NoopCluster).await;
        assert_eq!(st3["groups"]["A"]["down"], false);
        assert_eq!(prober.calls.lock().unwrap()["A"], 2);

        // failed() marks down immediately
        *now.lock().unwrap() += 0.5;
        r.failed("A", "connect: refused");
        let st4 = r.stats(&NoopCluster).await;
        assert_eq!(st4["groups"]["A"]["down"], true);
        assert_eq!(st4["groups"]["A"]["failed"], 1);
    }

    #[test]
    fn test_pick_route_sticky_least_inflight_drain_and_report() {
        let specs = vec![
            make_spec("A", 11301, "studio1"),
            make_spec("B", 11302, "studio2"),
        ];
        let r = Router::builder(specs).build();

        // First key picks A; while A is inflight, second key picks B!
        let (b1, p1) = r.pick_route(Some("k1"), &Default::default(), false, None, &[]);
        assert_eq!(b1.as_ref().unwrap().name, "A");
        assert!(p1.is_none());

        let (b2, _) = r.pick_route(Some("k2"), &Default::default(), false, None, &[]);
        assert_eq!(b2.as_ref().unwrap().name, "B");

        // Sticky hit returns k1 to A even while A is inflight.
        let (b1_again, prev1) = r.pick_route(Some("k1"), &Default::default(), false, None, &[]);
        assert_eq!(b1_again.as_ref().unwrap().name, "A");
        assert_eq!(prev1.as_ref().unwrap().name, "A");
        r.done("A");
        r.done("A");
        r.done("B");

        // Draining A moves k1 off A onto B!
        let drained = vec!["A".to_string()];
        let (b1_drained, prev_d) =
            r.pick_route(Some("k1"), &Default::default(), false, None, &drained);
        assert_eq!(b1_drained.as_ref().unwrap().name, "B");
        assert_eq!(prev_d.as_ref().unwrap().name, "A");
        r.done("B");

        // Pinned to drained A fails closed (None).
        let (pinned_none, _) =
            r.pick_route(Some("k1"), &Default::default(), false, Some("A"), &drained);
        assert!(pinned_none.is_none());

        // report() includes keys, groups, and layout
        let rep = r.report(&NoopCluster);
        assert_eq!(rep["keys"], 2);
        assert_eq!(rep["layout"]["mode"], "tp1");
        assert_eq!(rep["groups"]["A"]["box"], "studio1");
    }

    #[tokio::test]
    async fn test_flip_sticky_key_generation_peak_and_strict_admits() {
        let specs = vec![
            make_spec("S1", 11301, "studio1"),
            make_spec("S2", 11302, "studio2"),
        ];
        let r = Router::builder(specs)
            .prober(StaticProber::new(&[("S1", true), ("S2", true)]))
            .build();

        // 1. flip_sticky_key atomic update of table, sessions, and key_meta
        let (b1, _) = r.pick_route(Some("k1"), &Default::default(), false, None, &[]);
        assert_eq!(b1.unwrap().name, "S1");
        r.done("S1");
        let (b2, _) = r.pick_route(Some("k2"), &Default::default(), false, None, &[]);
        assert_eq!(b2.unwrap().name, "S2");
        r.done("S2");
        r.record_key_usage("k1", "S1", Some(&serde_json::json!({"prompt_tokens": 10, "completion_tokens": 5})));
        let (gen_before, meta_before) = r.key_meta_snapshot();
        assert_eq!(meta_before["k1"].group, "S1");

        // Wrong src returns false and leaves table untouched
        assert!(!r.flip_sticky_key("k1", "S2", "S1"));
        assert!(r.flip_sticky_key("k1", "S1", "S2"));

        let table: HashMap<String, String> = r.sticky_table_snapshot().into_iter().collect();
        assert_eq!(table.get("k1").map(String::as_str), Some("S2"));
        assert_eq!(table.get("k2").map(String::as_str), Some("S2"));
        let (gen_after, meta_after) = r.key_meta_snapshot();
        assert_eq!(meta_after["k1"].group, "S2");
        assert!(gen_after > gen_before);
        let st = r.stats(&NoopCluster).await;
        assert_eq!(st["groups"]["S1"]["sessions"], 0);
        assert_eq!(st["groups"]["S2"]["sessions"], 2);

        // 2. Generation peak tracking & reset
        assert_eq!(r.take_generation_peak(), 0);
        {
            let _g1 = r.generation_guard();
            let _g2 = r.generation_guard();
        }
        assert_eq!(r.take_generation_peak(), 2);
        assert_eq!(r.take_generation_peak(), 0);
        let g3 = r.generation_guard();
        assert_eq!(r.take_generation_peak(), 1);
        assert_eq!(r.take_generation_peak(), 1);
        drop(g3);
        assert_eq!(r.take_generation_peak(), 1);
        assert_eq!(r.take_generation_peak(), 0);

        // 3. switcher_active + !admits NEVER falls back to TP4 follower or drained/down boxes
        struct StrictCluster {
            admitted: HashSet<String>,
            drained: HashSet<String>,
        }
        #[async_trait]
        impl ClusterApi for StrictCluster {
            fn is_drained(&self, name: &str) -> bool {
                self.drained.contains(name)
            }
            fn admits(&self, name: &str) -> bool {
                self.admitted.contains(name)
            }
            fn switcher_active(&self) -> bool {
                true
            }
        }
        let cluster_tp4_follower_only = StrictCluster {
            admitted: HashSet::from(["S1".to_string()]),
            drained: HashSet::from(["S2".to_string()]),
        };
        r.mark_down("S1", "test");
        let (chosen, _) = r.pick_route_with_cluster(
            Some("k1"),
            &Default::default(),
            false,
            None,
            &cluster_tp4_follower_only,
            &Vec::new,
        );
        assert!(chosen.is_none(), "must never fall back to TP4 follower S2 when S1 is down");
    }

    #[test]
    fn test_record_key_usage_none_and_rehome_syncs_key_meta_group() {
        let specs = vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
        ];
        let r = Router::builder(specs)
            .prober(StaticProber::new(&[("S1", true), ("S2", true)]))
            .build();
        let req_bytes = br#"{"messages":[{"role":"user","content":"stream without usage"}]}"#;
        let (key, msgs) = parse_conversation(req_bytes);
        let key = key.expect("conversation key");
        let msgs = msgs.expect("messages");
        let (cand, _g) = r.claim_branch_for_backend(&key, &msgs, None, "S1");
        let sid = r.commit_session_branch(&key, &cand, &msgs, None, "S1");
        assert_eq!(r.export_sid(&key).as_deref(), Some(sid.as_str()));

        // Recording usage=None (standard OpenAI SSE stream without include_usage) still populates key_meta
        r.record_key_usage(&key, "S1", None);
        let (gen1, meta1) = r.key_meta_snapshot();
        let m1 = meta1.get(&key).expect("key_meta populated on usage=None");
        assert_eq!(m1.group, "S1");
        assert_eq!(m1.sid.as_deref(), Some(sid.as_str()));

        // Re-homing after SSE refusal updates key_meta[key].group and bumps generation
        let rehomed = r.rehome_after_refusal(Some(&key), "S1", &[]).expect("rehomed");
        assert_eq!(rehomed.name, "S2");
        let (gen2, meta2) = r.key_meta_snapshot();
        assert!(gen2 > gen1);
        assert_eq!(meta2.get(&key).unwrap().group, "S2");
    }

    /// A cluster with formed groups: leaders admit, followers are drained.
    struct GroupedCluster {
        groups: Vec<(&'static str, Vec<&'static str>)>,
    }

    impl GroupedCluster {
        fn pairs() -> Self {
            Self {
                groups: vec![("P12", vec!["S1", "S2"]), ("P34", vec!["S3", "S4"])],
            }
        }

        fn t4() -> Self {
            Self {
                groups: vec![("T4", vec!["S1", "S2", "S3", "S4"])],
            }
        }

        fn leader_of(&self, name: &str) -> Option<&'static str> {
            self.groups
                .iter()
                .find(|(_, members)| members.contains(&name))
                .map(|(_, members)| members[0])
        }
    }

    #[async_trait]
    impl ClusterApi for GroupedCluster {
        fn layout_mode_n(&self) -> (String, u64) {
            (format!("tp{}", self.groups[0].1.len()), 2)
        }
        fn is_drained(&self, name: &str) -> bool {
            !self.admits(name)
        }
        fn admits(&self, name: &str) -> bool {
            self.leader_of(name) == Some(name)
        }
        fn switcher_active(&self) -> bool {
            true
        }
        fn leader_name(&self) -> Option<String> {
            Some("S1".to_string())
        }
        fn candidate_leader(&self, home: Option<&str>) -> Option<String> {
            home.and_then(|h| self.leader_of(h))
                .map(String::from)
                .or_else(|| self.leader_name())
        }
        fn cluster_stats(&self) -> Value {
            let formed: Vec<Value> = self
                .groups
                .iter()
                .map(|(name, members)| {
                    serde_json::json!({"group": name, "members": members, "leader": members[0], "N": 2})
                })
                .collect();
            serde_json::json!({"switcher": {"leader": "S1", "formed": formed}})
        }
    }

    fn four_boxes() -> Arc<Router> {
        let names = ["S1", "S2", "S3", "S4"];
        let specs = names
            .iter()
            .enumerate()
            .map(|(i, name)| make_spec(name, 11301 + i as u16, &format!("studio{}", i + 1)))
            .collect();
        Router::builder(specs)
            .prober(StaticProber::new(&names.map(|n| (n, true))))
            .build()
    }

    #[test]
    fn pairs_route_to_leaders_only_and_count_their_work_once() {
        let r = four_boxes();
        let pairs = GroupedCluster::pairs();
        let route = |key: &str, pin: Option<&str>| {
            r.pick_route_with_cluster(Some(key), &Default::default(), false, pin, &pairs, &Vec::new)
                .0
                .map(|b| b.name)
        };

        // Followers are never destinations; three streams stay open on the two leaders.
        let landed: Vec<Option<String>> = ["a", "b", "c"].iter().map(|k| route(k, None)).collect();
        assert_eq!(landed, [Some("S1".into()), Some("S3".into()), Some("S1".into())]);

        // Physical pins still work for a leader, and never reach a follower.
        assert_eq!(route("pinned", Some("S3")), Some("S3".to_string()));
        r.done("S3");
        assert_eq!(route("pinned-follower", Some("S4")), None);

        // Demand counts each session once; followers mirror their own leader's occupancy.
        assert_eq!(r.active_session_total(), 4);
        assert_eq!(r.total_inflight(), 3);
        let rep = r.report(&pairs);
        let inflight = |name: &str| rep["groups"][name]["inflight"].as_u64();
        assert_eq!((inflight("S1"), inflight("S2")), (Some(2), Some(2)));
        assert_eq!((inflight("S3"), inflight("S4")), (Some(1), Some(1)));
        assert_eq!(r.total_inflight(), 3, "the mirrored view never adds work");
    }

    #[test]
    fn f1_a_box_reserved_between_the_snapshot_and_the_slot_is_never_routed() {
        /// S1 admits for its first `open_asks` answers, then is reserved. S3 always admits.
        struct ReservingCluster {
            open_asks: usize,
            asked: Mutex<usize>,
        }
        #[async_trait]
        impl ClusterApi for ReservingCluster {
            fn admits(&self, name: &str) -> bool {
                if name != "S1" {
                    return name == "S3";
                }
                let mut asked = self.asked.lock().unwrap();
                *asked += 1;
                *asked <= self.open_asks
            }
            fn switcher_active(&self) -> bool {
                true
            }
        }
        let racing = || ReservingCluster {
            open_asks: 1,
            asked: Mutex::new(0),
        };
        let s1 = ["S1".to_string()];
        let r = four_boxes();
        let (home, _) = r.pick_route(Some("k"), &Default::default(), false, Some("S1"), &[]);
        assert_eq!(home.unwrap().name, "S1");
        r.done("S1");

        // The reservation lands after the eligibility snapshot: the slot is given back and re-picked.
        let (chosen, prev) =
            r.pick_route_with_cluster(Some("k"), &Default::default(), false, None, &racing(), &Vec::new);
        assert_eq!(chosen.map(|b| b.name).as_deref(), Some("S3"));
        assert_eq!(prev.map(|b| b.name).as_deref(), Some("S1"));
        assert_eq!(r.inflight_of(&s1), 0, "no stale slot on the reserved box");

        // With nowhere else to go the request gets no route, no slot and no new home.
        let (chosen, _) =
            r.pick_route_with_cluster(Some("pinned"), &Default::default(), false, Some("S1"), &racing(), &Vec::new);
        assert!(chosen.is_none());
        assert_eq!(r.inflight_of(&s1), 0);
        assert_eq!(r.sticky_home("pinned"), None);
    }

    #[test]
    fn f13_a_pick_barred_once_its_slot_is_held_gives_the_slot_back() {
        /// Nothing is barred when the candidates are read; `names` are barred from then on.
        fn barred_after_the_snapshot(names: &[&str]) -> impl Fn() -> Vec<String> {
            let late: Vec<String> = names.iter().map(|n| n.to_string()).collect();
            let asked = Mutex::new(0);
            move || {
                let mut asked = asked.lock().unwrap();
                *asked += 1;
                if *asked == 1 {
                    Vec::new()
                } else {
                    late.clone()
                }
            }
        }
        let s1 = ["S1".to_string()];
        let r = four_boxes();
        let (home, _) = r.pick_route(Some("k"), &Default::default(), false, Some("S1"), &[]);
        assert_eq!(home.unwrap().name, "S1");
        r.done("S1");

        // A group formed on S1 between the barred set and the slot: the request moves on.
        let barred = barred_after_the_snapshot(&["S1"]);
        let (chosen, prev) =
            r.pick_route_with_cluster(Some("k"), &Default::default(), false, None, &NoopCluster, &barred);
        let landed = chosen.expect("another box takes it").name;
        assert_ne!(landed, "S1");
        assert_eq!(prev.map(|b| b.name).as_deref(), Some("S1"));
        assert_eq!(r.inflight_of(&s1), 0, "the barred pick gave its slot back");
        r.done(&landed);

        // Barred everywhere under the slot: the request is refused and holds nothing.
        let barred = barred_after_the_snapshot(&["S1", "S2", "S3", "S4"]);
        let (chosen, _) =
            r.pick_route_with_cluster(Some("k2"), &Default::default(), false, None, &NoopCluster, &barred);
        assert!(chosen.is_none());
        assert_eq!(r.total_inflight(), 0);
    }

    #[test]
    fn f13_f17_prompt_credit_is_judged_against_the_candidate_group_leader() {
        let r = four_boxes();
        let (pairs, t4) = (GroupedCluster::pairs(), GroupedCluster::t4());
        let key = "conv";
        let (home, _) = r.pick_route(Some(key), &Default::default(), false, Some("S4"), &[]);
        assert_eq!(home.unwrap().name, "S4");
        r.done("S4");
        assert_eq!(r.sticky_home(key).as_deref(), Some("S4"));
        assert_eq!(r.sticky_home("unknown"), None);
        let msgs = [serde_json::json!({"role": "user", "content": "hi"})];
        let (cand, _g) = r.claim_branch_for_backend(key, &msgs, None, "S4");
        let sid = r.commit_session_branch(key, &cand, &msgs, None, "S4");

        // F13: credit on S1 does not count for a request that P34's leader S3 would serve.
        let home = Some("S4");
        r.remember_prompt(key, &sid, "studio1", 5000);
        assert_eq!(r.uncached_for_home(&pairs, home, key, &sid, 6000), 6000);
        assert_eq!(r.uncached_for_home(&t4, home, key, &sid, 6000), 1000);
        r.remember_prompt(key, &sid, "studio3", 5000);
        assert_eq!(r.uncached_for_home(&pairs, home, key, &sid, 6000), 1000);

        // F17: S3 becomes a T4 follower, so its credit is discarded and S1's is kept.
        r.invalidate_prompt_credit(&["studio2", "studio3", "studio4"]);
        assert_eq!(r.uncached_for_home(&pairs, home, key, &sid, 6000), 6000);
        assert_eq!(r.uncached_for_home(&t4, home, key, &sid, 6000), 1000);

        // Without a switcher there is no leader to credit against.
        assert_eq!(r.uncached_for_home(&NoopCluster, home, key, &sid, 6000), 6000);
    }

    #[test]
    fn demand_counts_distinct_active_branches_under_one_sticky_key() {
        let now = Arc::new(Mutex::new(1000.0f64));
        let now_ref = now.clone();
        let specs: Vec<BackendSpec> = ["S1", "S2", "S3", "S4"]
            .iter()
            .enumerate()
            .map(|(i, name)| make_spec(name, 11301 + i as u16, &format!("studio{}", i + 1)))
            .collect();
        let r = Router::builder(specs)
            .sticky_size(8)
            .prober(StaticProber::new(&[("S1", true), ("S2", true), ("S3", true), ("S4", true)]))
            .clock(Arc::new(move || *now_ref.lock().unwrap()))
            .build();

        let key = "shared-key";
        let (chosen, _) = r.pick_route(Some(key), &Default::default(), false, None, &[]);
        r.done(&chosen.unwrap().name);

        let m1 = serde_json::json!({"role": "user", "content": "root"});
        let a1 = serde_json::json!({"role": "assistant", "content": "reply"});
        let b1 = serde_json::json!({"role": "user", "content": "branch-1"});
        let b2 = serde_json::json!({"role": "user", "content": "branch-2"});
        let b3 = serde_json::json!({"role": "user", "content": "branch-3"});
        let b_rej = serde_json::json!({"role": "user", "content": "branch-rejected"});

        // Initial branch and linear continuation count as 1 active session once committed.
        let (c1, g1) = r.claim_branch_for_backend(key, std::slice::from_ref(&m1), None, "S1");
        let sid1 = r.commit_session_branch(key, &c1, std::slice::from_ref(&m1), None, "S1");
        drop(g1);
        assert_eq!(r.active_session_total(), 1);
        let turn1_cont = [m1.clone(), a1.clone(), b1.clone()];
        assert_eq!(r.peek_session(key, &turn1_cont, None).as_deref(), Some(sid1.as_str()));
        let (c1b, g1b) = r.claim_branch_for_backend(key, &turn1_cont, None, "S1");
        let sid1_cont = r.commit_session_branch(key, &c1b, &turn1_cont, None, "S1");
        drop(g1b);
        assert_eq!(sid1_cont, sid1);
        assert_eq!(r.active_session_total(), 1);

        // Concurrent divergent continuations A and B from the same committed ancestor:
        // A claims the ancestor SID, B receives a distinct SID. Even if B finishes FIRST,
        // B commits under its OWN SID (not A's ancestor SID), keeping demand == 2 while A runs.
        let div_long = [
            m1.clone(),
            a1.clone(),
            b1.clone(),
            serde_json::json!({"role": "assistant", "content": "r2"}),
            serde_json::json!({"role": "user", "content": "div-long"}),
        ];
        let div_short = [
            m1.clone(),
            a1.clone(),
            b1.clone(),
            serde_json::json!({"role": "user", "content": "div-short"}),
        ];
        let (c_long_div, g_long_div) = r.claim_branch_for_backend(key, &div_long, None, "S1");
        let (c_short_div, g_short_div) = r.claim_branch_for_backend(key, &div_short, None, "S1");
        assert_eq!(c_long_div, sid1);
        assert_ne!(c_long_div, c_short_div, "concurrent divergent continuations must get distinct SIDs");
        assert_eq!(r.active_session_total(), 2, "both divergent in-flight continuations count");
        // B finishes BEFORE A: B must commit under c_short_div (never hijacking A's sid1).
        let sid_short_div = r.commit_session_branch(key, &c_short_div, &div_short, None, "S1");
        drop(g_short_div);
        assert_eq!(sid_short_div, c_short_div, "B must commit under its own upstream SID, not A's");
        assert_eq!(r.active_session_total(), 2, "A in-flight + B committed still count as 2");
        let sid_long_div = r.commit_session_branch(key, &c_long_div, &div_long, None, "S1");
        drop(g_long_div);
        assert_eq!(sid_long_div, sid1);
        assert_ne!(sid_long_div, sid_short_div);
        assert_eq!(r.active_session_total(), 2);

        // Advance clock past ACTIVE_S to reset baseline for the remaining scenarios.
        *now.lock().unwrap() += ACTIVE_S + 10.0;
        let (c1_reset, g1_reset) = r.claim_branch_for_backend(key, &turn1_cont, None, "S1");
        let sid1_reset = r.commit_session_branch(key, &c1_reset, &turn1_cont, None, "S1");
        drop(g1_reset);
        assert_eq!(r.active_session_total(), 1);

        // Pre-admission peek_session flood (> CONV_PER_KEY) neither raises demand nor evicts checkpoints.
        for idx in 0..(CONV_PER_KEY + 4) {
            let rej = serde_json::json!({"role": "user", "content": format!("rejected-flood-{idx}")});
            assert_eq!(r.peek_session(key, &[m1.clone(), a1.clone(), rej], None), None);
        }
        assert_eq!(r.active_session_total(), 1);
        assert_eq!(
            r.peek_session(key, &turn1_cont, None).as_deref(),
            Some(sid1_reset.as_str()),
            "rejected peeks must not evict branch-1 checkpoint"
        );

        // Concurrent dual refusals on a new divergent branch share one tip-matched sid while in-flight
        // and drop cleanly back to 1 when both guards drop without committing.
        let rej_msgs = [m1.clone(), a1.clone(), b_rej];
        let (cand_a, guard_a) = r.claim_branch_for_backend(key, &rej_msgs, None, "S1");
        let (cand_b, guard_b) = r.claim_branch_for_backend(key, &rej_msgs, None, "S1");
        assert_eq!(cand_a, cand_b, "identical concurrent new branches must share one sid");
        assert_eq!(r.active_session_total(), 2, "counted once while both identical requests run");
        drop(guard_a);
        assert_eq!(r.active_session_total(), 2, "still active while B is in-flight");
        drop(guard_b);
        assert_eq!(r.active_session_total(), 1, "dual refusal leaves zero residual demand");

        // Concurrent refusal + success on the same branch: B commits, A's drop never erases B.
        let b2_msgs = [m1.clone(), a1.clone(), b2];
        let (cand_a2, guard_a2) = r.claim_branch_for_backend(key, &b2_msgs, None, "S1");
        let (cand_b2, guard_b2) = r.claim_branch_for_backend(key, &b2_msgs, None, "S1");
        assert_eq!(cand_a2, cand_b2);
        let sid2 = r.commit_session_branch(key, &cand_b2, &b2_msgs, None, "S1");
        drop(guard_b2);
        drop(guard_a2);
        assert_ne!(sid2, sid1_reset);
        assert_eq!(r.active_session_total(), 2);

        // Third committed branch increases demand to 3.
        let b3_msgs = [m1.clone(), a1.clone(), b3];
        let (c3, g3) = r.claim_branch_for_backend(key, &b3_msgs, None, "S1");
        let sid3 = r.commit_session_branch(key, &c3, &b3_msgs, None, "S1");
        drop(g3);
        assert_ne!(sid3, sid1_reset);
        assert_ne!(sid3, sid2);
        assert_eq!(r.active_session_total(), 3);

        // Even with sticky.table_size == 8, committing 9 active branches within ACTIVE_S retains all 9.
        for idx in 4..=9 {
            let bi = [
                m1.clone(),
                a1.clone(),
                serde_json::json!({"role": "user", "content": format!("active-branch-{idx}")}),
            ];
            let (ci, gi) = r.claim_branch_for_backend(key, &bi, None, "S1");
            let _ = r.commit_session_branch(key, &ci, &bi, None, "S1");
            drop(gi);
        }
        assert_eq!(r.active_session_total(), 9, "all 9 active branches remain counted even at sticky_size=8");
        assert_eq!(
            r.peek_session(key, &turn1_cont, None).as_deref(),
            Some(sid1_reset.as_str()),
            "oldest still-active branch checkpoint is not evicted by 9th active branch"
        );

        // Long in-flight stream (> SESSION_S = 600s) survives session pruning and stays counted before and after commit.
        let b1_next = serde_json::json!({"role": "user", "content": "branch-1-next"});
        let long_msgs = [m1.clone(), a1.clone(), b1.clone(), b1_next.clone()];
        let (c_long, g_long) = r.claim_branch_for_backend(key, &long_msgs, None, "S1");
        *now.lock().unwrap() += SESSION_S + 30.0;
        let _ = r.report(&NoopCluster); // triggers prune_sessions_locked(now)
        assert_eq!(r.active_session_total(), 1, "in-flight stream >600s survives session pruning");
        let sid1_again = r.commit_session_branch(key, &c_long, &long_msgs, None, "S1");
        drop(g_long);
        assert_eq!(sid1_again, sid1_reset);
        assert_eq!(r.active_session_total(), 1, "committed 600s+ stream stays counted for ACTIVE_S");

        // RouteClaim::chain keeps the earlier claim when the final retry finds no candidate (next == None),
        // so reverting a non-chat key refused on every backend removes its provisional demand.
        let nc_key = "non-chat-all-refused";
        let (nc1, _, nc_claim1) = r.pick_route_for_request(
            Some(nc_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            false,
        );
        let nc_b1 = nc1.unwrap().name;
        r.done(&nc_b1);
        r.revert_route_claim(Some(nc_key), nc_claim1);
        assert_eq!(r.sticky_home(nc_key), None);
        assert_eq!(r.active_session_total(), 1, "reverted non-chat key leaves 0 demand");

        // Post-slot rejected pick for a key with earlier committed checkpoints still restores its previous home.
        assert_eq!(r.sticky_home(key).as_deref(), Some("S1"));
        let mut skip_s1 = HashSet::new();
        skip_s1.insert("S1".to_string());
        let (c_s2, _, claim_s2) = r.pick_route_for_request(
            Some(key),
            &skip_s1,
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_s2 = c_s2.unwrap().name;
        assert_ne!(b_s2, "S1");
        r.done(&b_s2);
        r.revert_route_claim(Some(key), claim_s2);
        assert_eq!(
            r.sticky_home(key).as_deref(),
            Some("S1"),
            "rejected pick on key with committed checkpoints restores previous confirmed home"
        );

        // Concurrent request A failing cannot erase concurrent request B's committed branch on a new key.
        let conc_key = "concurrent-new-key";
        let (c_a, _, claim_a) = r.pick_route_for_request(
            Some(conc_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_a = c_a.unwrap().name;
        let (c_b, _, _claim_b) = r.pick_route_for_request(
            Some(conc_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_b = c_b.unwrap().name;
        let topic_b_only = [serde_json::json!({"role": "user", "content": "winner B"})];
        let (cb_only, gb_only) = r.claim_branch_for_backend(conc_key, &topic_b_only, None, &b_b);
        let _ = r.commit_session_branch(conc_key, &cb_only, &topic_b_only, None, &b_b);
        drop(gb_only);
        r.done(&b_b);
        r.done(&b_a);
        r.revert_route_claim(Some(conc_key), claim_a);
        assert_eq!(r.active_session_total(), 2, "A rollback must never erase B's committed branch");

        // First-request chat pick that never commits (e.g. HTTP 200 SSE refusal) leaves zero phantom demand.
        let sse_ref_key = "sse-refused-first";
        let (c_sse, _, _) = r.pick_route_for_request(
            Some(sse_ref_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_sse = c_sse.unwrap().name;
        let (_, g_sse) = r.claim_branch_for_backend(sse_ref_key, &topic_b_only, None, &b_sse);
        assert_eq!(r.active_session_total(), 3, "counted while in-flight");
        drop(g_sse);
        r.done(&b_sse);
        assert_eq!(r.active_session_total(), 2, "uncommitted first-request SSE refusal leaves 0 demand");

        // Concurrent divergent first-turn requests on a fresh key get distinct sids and never overwrite each other.
        let fresh_key = "fresh-shared-key";
        let (chosen, _, _) = r.pick_route_for_request(
            Some(fresh_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_fresh = chosen.unwrap().name;
        r.done(&b_fresh);
        let topic_a = [serde_json::json!({"role": "user", "content": "topic A"})];
        let topic_b = [serde_json::json!({"role": "user", "content": "topic B"})];
        let (ca, ga) = r.claim_branch_for_backend(fresh_key, &topic_a, None, &b_fresh);
        let (cb, gb) = r.claim_branch_for_backend(fresh_key, &topic_b, None, &b_fresh);
        assert_ne!(ca, cb, "divergent concurrent first turns must get distinct sids");
        let sa = r.commit_session_branch(fresh_key, &ca, &topic_a, None, &b_fresh);
        let sb = r.commit_session_branch(fresh_key, &cb, &topic_b, None, &b_fresh);
        drop(ga);
        drop(gb);
        assert_ne!(sa, sb);
        assert_eq!(r.peek_session(fresh_key, &topic_a, None).as_deref(), Some(sa.as_str()));
        assert_eq!(r.peek_session(fresh_key, &topic_b, None).as_deref(), Some(sb.as_str()));
        assert_eq!(r.active_session_total(), 4);

        // Regression (Round 7): a duplicate prompt that received distinct SID Y while X was
        // occupied by an in-flight continuation must commit under Y even if X's continuation fails
        // first, never rematching X and attaching Y's prompt credit to X.
        let dup_key = "distinct-sid-no-rematch";
        let p = [serde_json::json!({"role": "user", "content": "shared prompt P"})];
        let p_cont = [
            serde_json::json!({"role": "user", "content": "shared prompt P"}),
            serde_json::json!({"role": "assistant", "content": "ans"}),
            serde_json::json!({"role": "user", "content": "followup"}),
        ];
        let (cx, gx) = r.claim_branch_for_backend(dup_key, &p, None, "S1");
        let sx = r.commit_session_branch(dup_key, &cx, &p, None, "S1");
        drop(gx);
        let (cx_cont, gx_cont) = r.claim_branch_for_backend(dup_key, &p_cont, None, "S1");
        assert_eq!(cx_cont, sx, "continuation claims committed SID X");
        let (cy, gy) = r.claim_branch_for_backend(dup_key, &p, None, "S1");
        assert_ne!(cy, sx, "duplicate prompt while X is occupied gets distinct SID Y");
        // Continuation on X fails and drops its guard before Y finishes.
        drop(gx_cont);
        let sy = r.commit_session_branch(dup_key, &cy, &p, None, "S1");
        drop(gy);
        assert_eq!(
            sy, cy,
            "commit must stay under candidate SID Y and never rematch X"
        );
        assert_ne!(sy, sx);
    }

    #[test]
    fn fetch_sid_for_messages_picks_longest_shared_prefix_then_recency() {
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
        ])
        .build();
        let key = "branch-key";

        let msg = |role: &str, content: &str| serde_json::json!({"role": role, "content": content});
        let branch_a = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "a2"),
            msg("user", "u3"),
        ];
        let branch_b = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "b1"),
            msg("user", "v2"),
        ];
        let branch_a_edit = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "a2"),
            msg("user", "u3x"),
        ];

        // A is served first, B is served second (so B is the newest tagged session).
        let (ca, ga) = r.claim_branch_for_backend(key, &branch_a, None, "S1");
        let sa = r.commit_session_branch(key, &ca, &branch_a, None, "S1");
        drop(ga);
        let (cb, gb) = r.claim_branch_for_backend(key, &branch_b, None, "S1");
        let sb = r.commit_session_branch(key, &cb, &branch_b, None, "S1");
        drop(gb);
        assert_ne!(sa, sb);

        // Editing A's last turn produces a new untagged branch SID; fetch must export A (5 shared msgs), not B (2 shared msgs).
        let (ca_edit, ga_edit) = r.claim_branch_for_backend(key, &branch_a_edit, None, "S2");
        assert_ne!(ca_edit, sa);
        assert_ne!(ca_edit, sb);
        assert_eq!(
            r.fetch_sid_for_messages(key, Some(&ca_edit), Some(&branch_a_edit), None, None),
            sa,
            "new branch must export the tagged session with the longest shared prefix"
        );
        // Without messages (legacy caller), fallback keeps newest tagged/sent session.
        assert_eq!(r.fetch_sid(key, Some(&ca_edit)), sb);
        // Exact tagged SID still resolves directly.
        assert_eq!(
            r.fetch_sid_for_messages(key, Some(&sa), Some(&branch_b), None, None),
            sa
        );
        drop(ga_edit);

        // Equal shared-prefix length breaks ties by recency (B is newer than A, both share [sys, u1]).
        let branch_c = vec![msg("system", "sys"), msg("user", "u1"), msg("assistant", "c1")];
        let (cc, gc) = r.claim_branch_for_backend(key, &branch_c, None, "S2");
        assert_eq!(
            r.fetch_sid_for_messages(key, Some(&cc), Some(&branch_c), None, None),
            sb,
            "tied prefix length must break ties by recency"
        );
        drop(gc);

        // Variant mismatch disqualifies a newer branch with another tool/variant hash.
        let mut var_v1 = IndexMap::new();
        var_v1.insert("tools".to_string(), "v1".to_string());
        let mut var_v2 = IndexMap::new();
        var_v2.insert("tools".to_string(), "v2".to_string());
        let vkey = "variant-key";
        let (cv1, gv1) = r.claim_branch_for_backend(vkey, &branch_a, Some(&var_v1), "S1");
        let sv1 = r.commit_session_branch(vkey, &cv1, &branch_a, Some(&var_v1), "S1");
        drop(gv1);
        let (cv2, gv2) = r.claim_branch_for_backend(vkey, &branch_a, Some(&var_v2), "S1");
        let sv2 = r.commit_session_branch(vkey, &cv2, &branch_a, Some(&var_v2), "S1");
        drop(gv2);
        assert_ne!(sv1, sv2);
        assert_eq!(
            r.fetch_sid_for_messages(vkey, Some("untagged"), Some(&branch_a_edit), Some(&var_v1), None),
            sv1,
            "variant mismatch must prefer matching-variant session over newer mismatched variant"
        );

        // Zero shared messages (only variant seed hash matches) must NOT match an older branch.
        let unrelated = vec![msg("system", "completely-different"), msg("user", "hello")];
        assert_eq!(
            r.fetch_sid_for_messages(vkey, Some("untagged"), Some(&unrelated), Some(&var_v1), None),
            sv2,
            "seed-only match (0 shared messages) must fall back to newest tagged session"
        );
    }

    #[test]
    fn fetch_sid_for_messages_prefers_candidates_resident_on_source_backend() {
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
            make_spec("S3", 11313, "studio3"),
        ])
        .build();
        let key = "src-key";
        let msg = |role: &str, content: &str| serde_json::json!({"role": role, "content": content});
        let branch_a = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "a2"),
            msg("user", "u3"),
        ];
        let branch_b = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "b1"),
        ];
        let branch_a_edit = vec![
            msg("system", "sys"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "a2"),
            msg("user", "u3x"),
        ];

        // Branch A cached on S1; shorter Branch B cached on S2.
        let (ca, ga) = r.claim_branch_for_backend(key, &branch_a, None, "S1");
        let sa = r.commit_session_branch(key, &ca, &branch_a, None, "S1");
        drop(ga);
        let (cb, gb) = r.claim_branch_for_backend(key, &branch_b, None, "S2");
        let sb = r.commit_session_branch(key, &cb, &branch_b, None, "S2");
        drop(gb);

        // Moving edited A off S2 -> S3 must pick B (resident on S2), not A (only on S1).
        assert_eq!(
            r.fetch_sid_for_messages(key, Some("untagged"), Some(&branch_a_edit), None, Some("S2")),
            sb
        );
        // Moving edited A off S1 -> S3 picks A (resident on S1).
        assert_eq!(
            r.fetch_sid_for_messages(key, Some("untagged"), Some(&branch_a_edit), None, Some("S1")),
            sa
        );
        // Moving edited A off S3 (neither branch tracked there) falls back to longest prefix A.
        assert_eq!(
            r.fetch_sid_for_messages(key, Some("untagged"), Some(&branch_a_edit), None, Some("S3")),
            sa
        );
        // Once A gains live prompt credit on S2's box (e.g. via prior peer fetch), S2 prefers A.
        r.remember_prompt(key, &sa, "studio2", 5000);
        assert_eq!(
            r.fetch_sid_for_messages(key, Some("untagged"), Some(&branch_a_edit), None, Some("S2")),
            sa
        );
    }

    #[test]
    fn live_sticky_spillover_balances_eight_sessions_off_s1_without_ping_pong() {
        struct FetchEnabledCluster {
            router: Arc<Router>,
        }
        impl ClusterApi for FetchEnabledCluster {
            fn fetch_enabled(&self) -> bool {
                // Proves Router::pick_from_snapshot calls fetch_enabled() WITHOUT holding self.core;
                // locking self.core inside report() would deadlock immediately on lock-order inversion.
                let _ = self.router.report(&crate::types::NoopCluster);
                true
            }
        }

        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
                make_spec("S3", 11313, "studio3"),
                make_spec("S4", 11314, "studio4"),
            ])
            .build(),
        );
        let msg = |role: &str, content: &str| serde_json::json!({"role": role, "content": content});
        let cluster = FetchEnabledCluster {
            router: Arc::clone(&r),
        };
        let skip = HashSet::new();
        let no_barred = || Vec::new();

        // Seed 8 active chat sessions all sticky-homed on S1 (as after a TP4 -> 4xTP1 step-down).
        let keys: Vec<String> = (1..=8).map(|i| format!("sess-{i}")).collect();
        for k in &keys {
            let msgs = vec![msg("user", k)];
            let (chosen, _, _) = r.pick_route_for_request(
                Some(k),
                &skip,
                false,
                Some("S1"),
                &cluster,
                &no_barred,
                true,
            );
            assert_eq!(chosen.unwrap().name, "S1");
            let (sid, g) = r.claim_branch_for_backend(k, &msgs, None, "S1");
            let _ = r.commit_session_branch(k, &sid, &msgs, None, "S1");
            r.confirm_route_claim(Some(k), "S1");
            drop(g);
            r.release_inflight("S1");
        }

        // Now all 8 sessions fire concurrently in 4xTP1 -> must spread evenly (2 each) across S1..S4,
        // returning prev=Some(S1) for spilled keys so proxy runs RDMA peer_fetch!
        let mut held: Vec<(String, String)> = Vec::new();
        let mut per_node: HashMap<String, usize> = HashMap::new();
        let mut spilled_from_s1 = 0usize;
        for k in &keys {
            let (chosen, prev, _) = r.pick_route_for_request(
                Some(k),
                &skip,
                false,
                None,
                &cluster,
                &no_barred,
                true,
            );
            let dst = chosen.unwrap().name;
            if dst != "S1" {
                assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
                spilled_from_s1 += 1;
            }
            let msgs = vec![msg("user", k), msg("assistant", "a"), msg("user", "turn2")];
            let (sid, g) = r.claim_branch_for_backend(k, &msgs, None, &dst);
            let _ = r.commit_session_branch(k, &sid, &msgs, None, &dst);
            r.confirm_route_claim(Some(k), &dst);
            drop(g);
            *per_node.entry(dst.clone()).or_insert(0) += 1;
            held.push((k.clone(), dst));
        }
        assert_eq!(spilled_from_s1, 6, "6 of 8 sessions should spill off S1 via KV transfer");
        for node in ["S1", "S2", "S3", "S4"] {
            assert_eq!(per_node.get(node).copied().unwrap_or(0), 2, "node {node} should hold 2 sessions: {per_node:?}");
        }
        for (_, dst) in &held {
            r.release_inflight(dst);
        }

        // Steady state: S1 has 1 inflight and S2 has 0 inflight, both have 2 active sessions ->
        // S1's second session must stay sticky on S1 (no ping-pong!).
        let s1_keys: Vec<String> = held
            .iter()
            .filter(|(_, d)| d == "S1")
            .map(|(k, _)| k.clone())
            .collect();
        let (c1, _, _) = r.pick_route_for_request(
            Some(&s1_keys[0]),
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            true,
        );
        assert_eq!(c1.unwrap().name, "S1");
        let (c2, _, _) = r.pick_route_for_request(
            Some(&s1_keys[1]),
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            true,
        );
        assert_eq!(c2.unwrap().name, "S1", "balanced 2-per-node steady state must not ping-pong");
        r.release_inflight("S1");
        r.release_inflight("S1");

        // Imbalanced skew (e.g. S4 already holds 2 inflight while S2 holds 1): a 3rd colliding
        // request on S4 must spill to S2 (2/2) instead of piling 3 vs 1 on S4.
        let s4_keys: Vec<String> = held
            .iter()
            .filter(|(_, d)| d == "S4")
            .map(|(k, _)| k.clone())
            .collect();
        let s2_keys: Vec<String> = held
            .iter()
            .filter(|(_, d)| d == "S2")
            .map(|(k, _)| k.clone())
            .collect();
        let s3_keys: Vec<String> = held
            .iter()
            .filter(|(_, d)| d == "S3")
            .map(|(k, _)| k.clone())
            .collect();
        // Seed a 3rd sticky session on S4 and hold S1=2, S3=2, S2=1, S4=2 inflight.
        let (k3_c, _, _) = r.pick_route_for_request(Some("s4-extra"), &skip, false, Some("S4"), &cluster, &no_barred, true);
        assert_eq!(k3_c.unwrap().name, "S4");
        r.confirm_route_claim(Some("s4-extra"), "S4");
        r.release_inflight("S4");
        for k in [&s1_keys[0], &s1_keys[1], &s3_keys[0], &s3_keys[1], &s2_keys[0], &s4_keys[0], &s4_keys[1]] {
            let (c, _, _) = r.pick_route_for_request(Some(k), &skip, false, None, &cluster, &no_barred, true);
            assert!(c.is_some());
        }
        let (c3, prev3, _) = r.pick_route_for_request(Some("s4-extra"), &skip, false, None, &cluster, &no_barred, true);
        assert_eq!(prev3.as_ref().map(|b| b.name.as_str()), Some("S4"));
        assert_eq!(c3.unwrap().name, "S2", "3rd colliding request on S4 must spill to 1-inflight S2");
    }

    #[test]
    fn prefers_wider_formed_tp_leader_over_narrower_tp1_peer_when_tied() {
        struct MixedWidthCluster;
        impl ClusterApi for MixedWidthCluster {
            fn is_drained(&self, name: &str) -> bool {
                matches!(name, "S1" | "S4")
            }
            fn admits(&self, name: &str) -> bool {
                matches!(name, "S2" | "S3")
            }
            fn serving_width(&self, name: &str) -> u32 {
                if name == "S3" { 2 } else { 1 }
            }
            fn switcher_active(&self) -> bool {
                true
            }
        }

        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
            make_spec("S3", 11313, "studio3"),
            make_spec("S4", 11314, "studio4"),
        ])
        .sticky_size(16)
        .build();
        let cluster = MixedWidthCluster;
        let skip = HashSet::new();
        let no_barred = || Vec::<String>::new();

        // Keyed session: idle S3 (TP2) beats idle S2 (TP1) despite S2 appearing earlier in config.
        let (c1, _, _) = r.pick_route_for_request(
            Some("sess-a"),
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            true,
        );
        assert_eq!(c1.unwrap().name, "S3");
        r.confirm_route_claim(Some("sess-a"), "S3");

        // Second concurrent session spreads onto idle S2 rather than queueing behind S3.
        let (c2, _, _) = r.pick_route_for_request(
            Some("sess-b"),
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            true,
        );
        assert_eq!(c2.unwrap().name, "S2");
        r.confirm_route_claim(Some("sess-b"), "S2");
        r.release_inflight("S3");
        r.release_inflight("S2");

        // Keyless request when both are idle (inflight=0) still prefers wider S3 over S2.
        let (c3, _, _) = r.pick_route_for_request(
            None,
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            false,
        );
        assert_eq!(c3.unwrap().name, "S3");
        r.release_inflight("S3");
    }

    #[test]
    fn tiny_oneshot_sessions_do_not_skew_placement_onto_busy_coding_backend() {
        let now = Arc::new(Mutex::new(1000.0_f64));
        let clock_ref = Arc::clone(&now);
        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S3", 11313, "studio3"),
            ])
            .clock(Arc::new(move || *clock_ref.lock().unwrap()))
            .build(),
        );
        let skip = HashSet::new();

        // Commit two tiny 1-turn [system, user] 461-token title-generator calls on S1 (entry.count == 2).
        for key in ["title-1", "title-2"] {
            let msgs = vec![
                serde_json::json!({"role": "system", "content": "Generate a short title."}),
                serde_json::json!({"role": "user", "content": format!("title {key}")}),
            ];
            let (chosen, _) = r.pick_route(Some(key), &skip, false, Some("S1"), &[]);
            assert_eq!(chosen.unwrap().name, "S1");
            let (sid, bg) = r.claim_branch_for_backend(key, &msgs, None, "S1");
            r.commit_session_branch(key, &sid, &msgs, None, "S1");
            r.record_key_usage(key, "S1", Some(&serde_json::json!({"prompt_tokens": 461})));
            drop(bg);
            r.done("S1");
        }

        // Commit two real 278K multi-turn coding sessions on S3.
        let coding_msgs = vec![
            serde_json::json!({"role": "user", "content": "turn 1"}),
            serde_json::json!({"role": "assistant", "content": "reply 1"}),
            serde_json::json!({"role": "user", "content": "turn 2"}),
        ];
        for key in ["coding-a", "coding-c"] {
            let (chosen, _) = r.pick_route(Some(key), &skip, false, Some("S3"), &[]);
            assert_eq!(chosen.unwrap().name, "S3");
            let (sid, bg) = r.claim_branch_for_backend(key, &coding_msgs, None, "S3");
            r.commit_session_branch(key, &sid, &coding_msgs, None, "S3");
            r.record_key_usage(
                key,
                "S3",
                Some(&serde_json::json!({"prompt_tokens": 278_000})),
            );
            drop(bg);
            r.done("S3");
        }

        // 1) Rebalance spillover: coding-a is active on S3 (inflight=1, substantial=2) while S1 is idle
        //    with 2 tiny [system, user] calls (active=2, substantial=0). coding-c (also homed on S3)
        //    must spill to S1 via substantial_active (not stay stuck on S3 due to raw active=2).
        struct FetchEnabledCluster;
        impl ClusterApi for FetchEnabledCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let cluster = FetchEnabledCluster;
        let (active_a, _, claim_a, _) = r.pick_from_snapshot(
            Some("coding-a"),
            &skip,
            false,
            None,
            &cluster,
            SessionDemand::ChatBranches,
            true,
            false,
            PrefillHint::ShortOrDecode,
            false,
        );
        assert_eq!(active_a.unwrap().name, "S3");
        let (spilled_c, _, claim_c, _) = r.pick_from_snapshot(
            Some("coding-c"),
            &skip,
            false,
            None,
            &cluster,
            SessionDemand::ChatBranches,
            true,
            false,
            PrefillHint::ShortOrDecode,
            false,
        );
        assert_eq!(
            spilled_c.unwrap().name,
            "S1",
            "rebalance spillover must prefer S1 (substantial=0) over overloaded S3 even when S1 has raw active=2"
        );
        let _ = (claim_a, claim_c);
        r.done("S1");
        r.done("S3");

        // 2) A brand-new coding session arriving with no home must land on S1 (substantial=0),
        //    NOT pile onto S3 (substantial=2), despite S1 having 2 tiny [system, user] calls.
        let (picked, _) = r.pick_route(Some("coding-b"), &skip, false, None, &[]);
        assert_eq!(
            picked.unwrap().name,
            "S1",
            "two 461-token [system, user] calls on S1 must not make S1 look busier than S3"
        );
        r.done("S1");
    }

    #[test]
    fn reachability_transitions_hold_when_clock_is_not_positive() {
        let now_bits = Arc::new(std::sync::atomic::AtomicU64::new((-100.0_f64).to_bits()));
        let now_c = Arc::clone(&now_bits);
        let r = Router::builder(vec![make_spec("S1", 11311, "s1")])
            .clock(Arc::new(move || f64::from_bits(now_c.load(Ordering::SeqCst))))
            .build();
        let set_now = |t: f64| now_bits.store(t.to_bits(), Ordering::SeqCst);

        assert!(!r.is_down("S1"), "a never-failed backend is not down");
        let (_, established) = r.failed("S1", "connect: refused");
        assert!(established, "first failure starts a cooldown");
        assert!(r.is_down("S1"));

        set_now(-100.0 + DOWN_S + 1.0);
        assert!(!r.is_down("S1"), "cooldown expires");
        set_now(0.0);
        assert!(r.mark_down("S1", "again"));
        assert!(r.is_down("S1"));
    }

    #[tokio::test]
    async fn sleeping_backend_never_expires_or_probes_until_cleared() {
        let now_bits = Arc::new(std::sync::atomic::AtomicU64::new((1000.0_f64).to_bits()));
        let now_c = Arc::clone(&now_bits);
        let probe_calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let probe_calls_c = Arc::clone(&probe_calls);
        struct CountingProber(Arc<Mutex<Vec<String>>>);
        #[async_trait]
        impl HealthProber for CountingProber {
            async fn probe(&self, backend: &BackendSpec) -> Result<(), String> {
                self.0.lock().unwrap().push(backend.name.clone());
                Ok(())
            }
        }
        let r = Router::builder(vec![make_spec("S1", 11311, "s1"), make_spec("S2", 11312, "s2")])
            .clock(Arc::new(move || f64::from_bits(now_c.load(Ordering::SeqCst))))
            .prober(Arc::new(CountingProber(probe_calls_c)))
            .build();
        r.set_sleeping("S2", true);
        assert!(r.is_down("S2"));
        assert_eq!(r.last_error("S2").as_deref(), Some("idle_sleep: sleeping"));
        // Even far past DOWN_S, sleeping stays down and never sends /health probes.
        now_bits.store((1000.0 + DOWN_S * 100.0).to_bits(), Ordering::SeqCst);
        assert!(r.is_down("S2"));
        assert!(!r.reachable("S2").await);
        assert!(!r.mark_down("S2", "overwrite attempt"));
        assert_eq!(r.failed("S2", "connect timeout"), (0, false));
        assert_eq!(r.last_error("S2").as_deref(), Some("idle_sleep: sleeping"));
        assert!(r.any_healthy().await);
        assert_eq!(*probe_calls.lock().unwrap(), vec!["S1".to_string()]);

        r.set_sleeping("S2", false);
        assert!(!r.is_down("S2"));
        assert!(r.last_error("S2").is_none());
        assert!(r.reachable("S2").await);
    }

    #[test]
    fn provisional_pick_is_never_reported_as_confirmed() {
        let specs = vec![make_spec("S1", 11311, "s1"), make_spec("S2", 11312, "s2")];
        let r = Router::builder(specs).build();
        let skip = HashSet::new();
        let (home, _) = r.pick_route(Some("k"), &skip, false, None, &[]);
        let home = home.unwrap().name;

        let chat_pick = || {
            r.pick_route_for_request(Some("k"), &skip, false, None, &NoopCluster, &Vec::new, true)
        };
        let (_, _, first) = chat_pick();
        let (_, _, second) = chat_pick();
        assert!(matches!(
            r.core.lock().unwrap().sessions["k"].status,
            SessionStatus::Provisional {
                demand: SessionDemand::Single,
                fallback: Some(_),
                ..
            }
        ));

        for claim in [second, first] {
            r.revert_route_claim(Some("k"), claim);
            let core = r.core.lock().unwrap();
            let rec = &core.sessions["k"];
            assert!(matches!(rec.status, SessionStatus::Confirmed(SessionDemand::Single)));
            assert_eq!(rec.backend, home);
        }
    }

    #[test]
    fn messageless_branch_hold_is_released_by_the_last_guard() {
        let r = Router::builder(vec![make_spec("S1", 11311, "s1")]).build();
        let plain = r.acquire_inflight_branch("k", "k", "S1");
        let msgs = vec![serde_json::json!({"role": "user", "content": "u"})];
        let (sid, chain) = r.claim_branch_for_backend("k", &msgs, None, "S1");
        assert_eq!(sid, "k.".to_string() + &message_chain(&msgs, None)[1][..8]);
        drop(plain);
        assert_eq!(r.active_session_total(), 1);
        drop(chain);
        assert_eq!(r.active_session_total(), 0);
        assert!(r.core.lock().unwrap().inflight_branches.is_empty());
    }

    #[test]
    fn commit_session_branch_does_not_regress_on_slow_earlier_turn() {
        let specs = vec![make_spec("S1", 11311, "s1"), make_spec("S2", 11312, "s2")];
        let now_bits = Arc::new(std::sync::atomic::AtomicU64::new(10.0_f64.to_bits()));
        let now_c = Arc::clone(&now_bits);
        let r = Router::builder(specs)
            .clock(Arc::new(move || f64::from_bits(now_c.load(Ordering::SeqCst))))
            .build();
        let m1 = vec![
            serde_json::json!({"role": "system", "content": "sys"}),
            serde_json::json!({"role": "user", "content": "u1"}),
        ];
        let m3 = vec![
            serde_json::json!({"role": "system", "content": "sys"}),
            serde_json::json!({"role": "user", "content": "u1"}),
            serde_json::json!({"role": "assistant", "content": "a1"}),
            serde_json::json!({"role": "user", "content": "u2"}),
        ];
        r.commit_session_branch("k", "cand-1", &m3, None, "S1");
        now_bits.store(20.0_f64.to_bits(), Ordering::SeqCst);
        r.commit_session_branch("k", "cand-1", &m1, None, "S2");
        let core = r.core.lock().unwrap();
        let se = core.convs.get("k").unwrap().sids.get("cand-1").unwrap();
        assert_eq!(se.count, m3.len(), "slow earlier turn must not regress count");
        assert_eq!(se.tips.len(), m3.len() + 1, "slow earlier turn must not regress tips");
        assert_eq!(se.committed_at, 20.0, "committed_at should refresh");
        assert_eq!(se.backend, "S2", "backend should refresh");
    }

    #[test]
    fn sticky_spillover_respects_transfer_open_per_pair() {
        struct PairCluster {
            router: Arc<Router>,
            open: HashSet<String>,
            drained: HashSet<String>,
        }
        impl ClusterApi for PairCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn transfer_open(&self, backend_name: &str) -> bool {
                // Calling report() verifies self.core is NOT held across transfer_open().
                let _ = self.router.report(&crate::types::NoopCluster);
                self.open.contains(backend_name)
            }
            fn is_drained(&self, backend_name: &str) -> bool {
                self.drained.contains(backend_name)
            }
        }

        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S3", 11313, "studio3"),
                make_spec("S4", 11314, "studio4"),
            ])
            .build(),
        );
        let skip = HashSet::new();
        let no_barred = || Vec::new();
        let msgs = vec![serde_json::json!({"role": "user", "content": "hi"})];

        let seed = |key: &str, home: &str, cluster: &PairCluster| {
            let (chosen, _, _) = r.pick_route_for_request(
                Some(key),
                &skip,
                false,
                Some(home),
                cluster,
                &no_barred,
                true,
            );
            assert_eq!(chosen.unwrap().name, home);
            let (sid, g) = r.claim_branch_for_backend(key, &msgs, None, home);
            let _ = r.commit_session_branch(key, &sid, &msgs, None, home);
            r.confirm_route_claim(Some(key), home);
            drop(g);
            r.release_inflight(home);
        };

        // Case 1: home S1 is closed (formed TP2 leader) -> stays sticky even with inflight=2 vs idle S3/S4.
        let c1 = PairCluster {
            router: Arc::clone(&r),
            open: ["S3", "S4"].into_iter().map(str::to_string).collect(),
            drained: HashSet::new(),
        };
        seed("s1-k", "S1", &c1);
        let _h1 = r.inflight_guard("S1");
        let _h2 = r.inflight_guard("S1");
        let (chosen, _, _) =
            r.pick_route_for_request(Some("s1-k"), &skip, false, None, &c1, &no_barred, true);
        assert_eq!(chosen.unwrap().name, "S1", "closed home must not spill");
        r.release_inflight("S1");
        drop(_h1);
        drop(_h2);

        // Case 2: open home S3 (inflight=2) with closed S1 (0 inflight, strictly lightest)
        // and open S4 (1 inflight) -> must skip lightest closed peer S1 and spill to S4.
        // Moving the peer filter after min_by_key would pick S1 then fail the filter and stay on S3.
        seed("s3-k", "S3", &c1);
        let _h3a = r.inflight_guard("S3");
        let _h3b = r.inflight_guard("S3");
        let _h4 = r.inflight_guard("S4");
        let (chosen, prev, claim) =
            r.pick_route_for_request(Some("s3-k"), &skip, false, None, &c1, &no_barred, true);
        assert_eq!(chosen.unwrap().name, "S4", "open home must skip closed lightest peer and spill to open peer");
        assert_eq!(prev.unwrap().name, "S3");
        r.release_inflight("S4");
        r.revert_route_claim(Some("s3-k"), claim);
        drop(_h4);
        drop(_h3b);
        drop(_h3a);

        // Case 3: open home S3 with only closed peer S1 available -> stays sticky on S3.
        let c3 = PairCluster {
            router: Arc::clone(&r),
            open: ["S3"].into_iter().map(str::to_string).collect(),
            drained: HashSet::new(),
        };
        let _h3b = r.inflight_guard("S3");
        let (chosen, _, _) =
            r.pick_route_for_request(Some("s3-k"), &skip, false, None, &c3, &no_barred, true);
        assert_eq!(chosen.unwrap().name, "S3", "open home with no open peers must stay sticky");
        r.release_inflight("S3");
        drop(_h3b);

        // Case 4: drained home (compulsory reroute) still picks live closed S1 when others drained.
        let c4 = PairCluster {
            router: Arc::clone(&r),
            open: HashSet::new(),
            drained: ["S3", "S4"].into_iter().map(str::to_string).collect(),
        };
        let (chosen, _, _) =
            r.pick_route_for_request(Some("s3-k"), &skip, false, None, &c4, &no_barred, true);
        assert_eq!(chosen.unwrap().name, "S1", "compulsory reroute must ignore transfer_open");
        r.release_inflight("S1");
    }

    #[test]
    fn voluntary_spill_rechecks_transfer_open_under_slot_after_snapshot_race() {
        // Simulates S1 or S2 closing transfer_open AFTER pick_from_snapshot read open=true
        // but BEFORE the post-slot recheck runs (while admits remains true).
        struct FlappingCluster {
            calls: std::sync::atomic::AtomicUsize,
            close_target: &'static str,
        }
        impl ClusterApi for FlappingCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn transfer_open(&self, backend_name: &str) -> bool {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                !(n >= 2 && backend_name == self.close_target)
            }
        }

        let skip = HashSet::new();
        let no_barred = || Vec::new();
        let msgs = vec![serde_json::json!({"role": "user", "content": "hi"})];

        for (restored_only, close_target) in [
            (false, "S1"),
            (false, "S2"),
            (true, "S1"),
            (true, "S2"),
        ] {
            let r = Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .build();
            if restored_only {
                let mut core = r.core.lock().unwrap();
                core.set_home("k", "S1");
            } else {
                let open_all = FlappingCluster {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                    close_target: "NONE",
                };
                let (chosen, _, _) = r.pick_route_for_request(
                    Some("k"),
                    &skip,
                    false,
                    Some("S1"),
                    &open_all,
                    &no_barred,
                    true,
                );
                assert_eq!(chosen.unwrap().name, "S1");
                let (sid, g) = r.claim_branch_for_backend("k", &msgs, None, "S1");
                let _ = r.commit_session_branch("k", &sid, &msgs, None, "S1");
                r.confirm_route_claim(Some("k"), "S1");
                drop(g);
                r.release_inflight("S1");
            }

            let _h1 = r.inflight_guard("S1");
            let _h2 = r.inflight_guard("S1");
            let racing = FlappingCluster {
                calls: std::sync::atomic::AtomicUsize::new(0),
                close_target,
            };
            let (chosen, _, claim) =
                r.pick_route_for_request(Some("k"), &skip, false, None, &racing, &no_barred, true);
            assert_eq!(
                chosen.unwrap().name,
                "S1",
                "restored={restored_only}, closing {close_target} must roll back voluntary spill and stay on S1"
            );
            assert_eq!(r.inflight_of(&["S2".to_string()]), 0, "rolled-back spill must release S2 slot");
            assert_eq!(r.sticky_home("k").as_deref(), Some("S1"));
            r.release_inflight("S1");
            r.revert_route_claim(Some("k"), claim);
            drop(_h1);
            drop(_h2);
        }
    }

    #[test]
    fn repeated_slot_closure_sticky_cap_and_barred_spill_preserve_home() {
        // 1. Slot-keyed repeated closure: S2 appears open at every snapshot (inflight==0) and
        //    closed while its claimed slot is held (inflight>0). Only allow_spill = attempt < max_attempts
        //    terminates on sticky S1 instead of exhausting retries and returning None.
        struct SlotKeyedCloseCluster {
            router: Arc<Router>,
            calls: std::sync::atomic::AtomicUsize,
        }
        impl ClusterApi for SlotKeyedCloseCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn transfer_open(&self, backend_name: &str) -> bool {
                self.calls.fetch_add(1, Ordering::SeqCst);
                backend_name != "S2" || self.router.inflight_of(&["S2".to_string()]) == 0
            }
        }

        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .build(),
        );
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k0", "S1");
        }
        let _h1 = r.inflight_guard("S1");
        let _h2 = r.inflight_guard("S1");
        let slot_keyed = SlotKeyedCloseCluster {
            router: Arc::clone(&r),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let (chosen, _, claim) = r.pick_route_for_request(
            Some("k0"),
            &HashSet::new(),
            false,
            None,
            &slot_keyed,
            &|| Vec::new(),
            true,
        );
        assert_eq!(
            chosen.unwrap().name,
            "S1",
            "slot-keyed repeated closure must fall back to sticky S1, not None"
        );
        assert!(
            slot_keyed.calls.load(Ordering::SeqCst) >= 8,
            "must exercise all spill retry attempts before disabling spill"
        );
        assert_eq!(r.inflight_of(&["S2".to_string()]), 0);
        r.release_inflight("S1");
        r.revert_route_claim(Some("k0"), claim);
        drop(_h1);
        drop(_h2);

        // 2. sticky_size=1 with A actively streaming on S1 and B committed on S1:
        //    unvalidated voluntary spills never mutate table/sessions, so rejecting S2 leaves
        //    B mapped to S1 with prev=Some("S1").
        let r_cap = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .sticky_size(1)
            .build(),
        );
        let msgs = vec![serde_json::json!({"role": "user", "content": "hi"})];
        let _branch_a = r_cap.acquire_inflight_branch("A", "A", "S1");
        let _ = r_cap.commit_session_branch("A", "A", &msgs, None, "S1");
        r_cap.confirm_route_claim(Some("A"), "S1");
        r_cap.confirm_route_claim(Some("B"), "S1");
        let _h1 = r_cap.inflight_guard("S1");
        let _h2 = r_cap.inflight_guard("S1");
        let cap_cluster = SlotKeyedCloseCluster {
            router: Arc::clone(&r_cap),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let (chosen, prev, claim) = r_cap.pick_route_for_request(
            Some("B"),
            &HashSet::new(),
            false,
            None,
            &cap_cluster,
            &|| Vec::new(),
            true,
        );
        assert_eq!(chosen.unwrap().name, "S1");
        assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
        assert_eq!(r_cap.sticky_home("B").as_deref(), Some("S1"));
        assert_eq!(r_cap.inflight_of(&["S2".to_string()]), 0);
        r_cap.release_inflight("S1");
        r_cap.revert_route_claim(Some("B"), claim);
        drop(_branch_a);
        drop(_h1);
        drop(_h2);

        // 3. Restored key rejected by barred() (not transfer_open) also preserves home S1.
        let r_bar = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
            make_spec("S3", 11313, "studio3"),
        ])
        .build();
        {
            let mut core = r_bar.core.lock().unwrap();
            core.set_home("k0", "S1");
        }
        let _b1 = r_bar.inflight_guard("S1");
        let _b2 = r_bar.inflight_guard("S1");
        let _b3 = r_bar.inflight_guard("S3");
        struct AlwaysOpen;
        impl ClusterApi for AlwaysOpen {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let barred_calls = std::sync::atomic::AtomicUsize::new(0);
        let barred = || {
            let n = barred_calls.fetch_add(1, Ordering::SeqCst);
            if n >= 1 { vec!["S2".to_string()] } else { Vec::new() }
        };
        let (chosen, prev, _) = r_bar.pick_route_for_request(
            Some("k0"),
            &HashSet::new(),
            false,
            None,
            &AlwaysOpen,
            &barred,
            true,
        );
        assert_eq!(chosen.unwrap().name, "S3");
        assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
        r_bar.release_inflight("S3");
        drop(_b3);
        drop(_b2);
        drop(_b1);
    }

    #[test]
    fn concurrent_spill_rejection_keeps_home_invisible_to_peer_pick() {
        // Thread A reserves S2 for a voluntary spill of k (home S1) and pauses at the
        // post-slot transfer_open recheck. S2 closes while Thread A is paused. Thread B
        // picks k concurrently -> must still see home S1 (never unchecked S2), and Thread A
        // must release S2 and land on S1 with prev=Some("S1").
        struct PausingCluster {
            router: Arc<Router>,
            s2_open: std::sync::atomic::AtomicBool,
            entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
            resume: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
            pause_once: std::sync::atomic::AtomicBool,
        }
        impl ClusterApi for PausingCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn transfer_open(&self, backend_name: &str) -> bool {
                if backend_name == "S2"
                    && self.router.inflight_of(&["S2".to_string()]) > 0
                    && self.pause_once.swap(false, Ordering::SeqCst)
                {
                    if let Some(tx) = self.entered.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = self.resume.lock().unwrap().take() {
                        let _ = rx.recv();
                    }
                }
                backend_name != "S2" || self.s2_open.load(Ordering::SeqCst)
            }
        }

        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .build(),
        );
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k", "S1");
        }
        let _h1 = r.inflight_guard("S1");
        let _h2 = r.inflight_guard("S1");

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let cluster = Arc::new(PausingCluster {
            router: Arc::clone(&r),
            s2_open: std::sync::atomic::AtomicBool::new(true),
            entered: std::sync::Mutex::new(Some(entered_tx)),
            resume: std::sync::Mutex::new(Some(resume_rx)),
            pause_once: std::sync::atomic::AtomicBool::new(true),
        });
        let r_a = Arc::clone(&r);
        let c_a = Arc::clone(&cluster);
        let th_a = std::thread::spawn(move || {
            r_a.pick_route_for_request(
                Some("k"),
                &HashSet::new(),
                false,
                None,
                c_a.as_ref(),
                &|| Vec::new(),
                true,
            )
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("thread A must pause at S2 post-slot recheck");
        // Close S2 and confirm Thread B sees home S1 while Thread A holds S2's unchecked slot.
        cluster.s2_open.store(false, Ordering::SeqCst);
        let (b_chosen, b_prev, _) = r.pick_route_for_request(
            Some("k"),
            &HashSet::new(),
            false,
            None,
            cluster.as_ref(),
            &|| Vec::new(),
            true,
        );
        assert_eq!(b_chosen.unwrap().name, "S1", "peer pick must not adopt unchecked spill home S2");
        assert_eq!(b_prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
        r.release_inflight("S1");

        resume_tx.send(()).unwrap();
        let (a_chosen, a_prev, _) = th_a.join().unwrap();
        assert_eq!(a_chosen.unwrap().name, "S1");
        assert_eq!(a_prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
        assert_eq!(r.inflight_of(&["S2".to_string()]), 0);
        r.release_inflight("S1");
        drop(_h1);
        drop(_h2);
    }

    #[test]
    fn concurrent_rehome_aborts_stale_spill_commit_and_releases_slot() {
        // Keep S2 open while Thread A pauses at S2's post-slot recheck; meanwhile Thread B
        // confirms k onto idle S3 and releases its slot. On commit, Thread A must notice
        // table["k"] != "S1", release S2's slot, and retry against S3 (returns (S3, S3, S2=0)).
        struct RehomePauseCluster {
            router: Arc<Router>,
            entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
            resume: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
            pause_once: std::sync::atomic::AtomicBool,
        }
        impl ClusterApi for RehomePauseCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn transfer_open(&self, backend_name: &str) -> bool {
                if backend_name == "S2"
                    && self.router.inflight_of(&["S2".to_string()]) > 0
                    && self.pause_once.swap(false, Ordering::SeqCst)
                {
                    if let Some(tx) = self.entered.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = self.resume.lock().unwrap().take() {
                        let _ = rx.recv();
                    }
                }
                true
            }
        }

        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
                make_spec("S3", 11313, "studio3"),
            ])
            .build(),
        );
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k", "S1");
        }
        let _h1 = r.inflight_guard("S1");
        let _h2 = r.inflight_guard("S1");

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let cluster = Arc::new(RehomePauseCluster {
            router: Arc::clone(&r),
            entered: std::sync::Mutex::new(Some(entered_tx)),
            resume: std::sync::Mutex::new(Some(resume_rx)),
            pause_once: std::sync::atomic::AtomicBool::new(true),
        });
        let r_a = Arc::clone(&r);
        let c_a = Arc::clone(&cluster);
        let th_a = std::thread::spawn(move || {
            r_a.pick_route_for_request(
                Some("k"),
                &HashSet::new(),
                false,
                None,
                c_a.as_ref(),
                &|| Vec::new(),
                true,
            )
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("thread A must pause at S2 post-slot recheck");

        // Confirm k onto S3 while Thread A still holds S2's unvalidated slot.
        let (b_chosen, _, _) = r.pick_route_for_request(
            Some("k"),
            &HashSet::new(),
            false,
            Some("S3"),
            cluster.as_ref(),
            &|| Vec::new(),
            true,
        );
        assert_eq!(b_chosen.unwrap().name, "S3");
        r.confirm_route_claim(Some("k"), "S3");
        r.release_inflight("S3");

        resume_tx.send(()).unwrap();
        let (a_chosen, a_prev, _) = th_a.join().unwrap();
        assert_eq!(
            a_chosen.unwrap().name,
            "S3",
            "stale spill commit must abort and retry onto new home S3"
        );
        assert_eq!(
            a_prev.as_ref().map(|b| b.name.as_str()),
            Some("S3"),
            "retry after concurrent rehome must report S3 as prev"
        );
        assert_eq!(
            r.inflight_of(&["S2".to_string()]),
            0,
            "aborted stale spill commit must release S2 slot"
        );
        r.release_inflight("S3");
        drop(_h2);
        drop(_h1);
    }

    #[test]
    fn phase_aware_routing_mixes_long_prefills_and_decodes_separately() {
        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .build(),
        );
        let cluster = NoopCluster;
        let skip = HashSet::new();

        // 1. S1 gets a request that enters Decoding; S2 gets a LongPrefill (>= 5k).
        let (b1, _, _) = r.pick_route_for_request_with_hint(
            Some("dec1"),
            &skip,
            false,
            Some("S1"),
            &cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(b1.unwrap().name, "S1");
        let g1 = r.wrap_acquired_inflight_with_phase("S1", false);
        g1.phase_handle().mark_decoding();
        g1.phase_handle().mark_decoding(); // idempotent

        let (b2, _, _) = r.pick_route_for_request_with_hint(
            Some("pref1"),
            &skip,
            false,
            Some("S2"),
            &cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
        );
        assert_eq!(b2.unwrap().name, "S2");
        let g2 = r.wrap_acquired_inflight_with_phase("S2", true);

        // 2. A new LongPrefill must mix with S2 (prefill + prefill), NOT S1 (decoding).
        let (b3, _, _) = r.pick_route_for_request_with_hint(
            Some("pref2"),
            &skip,
            false,
            None,
            &cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
        );
        assert_eq!(b3.unwrap().name, "S2");
        let g3 = r.wrap_acquired_inflight_with_phase("S2", true);

        // 3. A new ShortOrDecode must mix with S1 (decode + decode), NOT S2 (prefilling).
        let (b4, _, _) = r.pick_route_for_request_with_hint(
            Some("dec2"),
            &skip,
            false,
            None,
            &cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(b4.unwrap().name, "S1");
        let g4 = r.wrap_acquired_inflight_with_phase("S1", false);

        // 4. With fetch disabled, homed LongPrefill stays sticky (avoids discarding un-fetchable KV).
        //    With fetch enabled (RDMA KV transfer), homed LongPrefill voluntarily spills off
        //    decoding home S1 onto prefilling S2, while ShortOrDecode (< 5k) stays sticky on S1.
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("homed-long", "S1");
            core.set_home("homed-short", "S1");
        }
        let (b5_nofetch, _, _) = r.pick_route_for_request_with_hint(
            Some("homed-long"),
            &skip,
            false,
            None,
            &cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
        );
        assert_eq!(
            b5_nofetch.unwrap().name,
            "S1",
            "without KV fetch enabled, homed long prefill stays on home to keep cached prefix"
        );
        r.release_inflight("S1");

        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let fetch_cluster = FetchCluster;
        let (b5, _, _) = r.pick_route_for_request_with_hint(
            Some("homed-long"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
        );
        assert_eq!(
            b5.unwrap().name,
            "S2",
            "with KV fetch enabled, long uncached prefill spills off decoding home S1 onto prefilling S2"
        );
        r.release_inflight("S2");

        let (b6, _, _) = r.pick_route_for_request_with_hint(
            Some("homed-short"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(
            b6.unwrap().name,
            "S1",
            "short/warm prefill (< 5k) must stay sticky on decoding home S1"
        );
        r.release_inflight("S1");

        // 5. Transition g2 from LongPrefill -> Decoding and verify exact counter cleanup on drop.
        g2.phase_handle().mark_decoding();
        {
            let core = r.core.lock().unwrap();
            assert_eq!(core.backend("S1").unwrap().decoding, 1);
            assert_eq!(core.backend("S1").unwrap().prefilling_long, 0);
            assert_eq!(core.backend("S2").unwrap().decoding, 1);
            assert_eq!(core.backend("S2").unwrap().prefilling_long, 1);
        }

        // 6. Bounded phase-spill: never spill off a home onto a heavier peer (avoids overload
        //    and static-workload ping-pong onto non-decoding/non-streaming peers).
        let mut s2_extra = Vec::new();
        for _ in 0..5 {
            assert!(r.acquire_inflight("S2"));
            s2_extra.push(r.wrap_acquired_inflight_with_phase("S2", true));
        }
        // S1 has 1 decode (inflight=1); S2 has inflight=7 -> homed-long stays on S1.
        let (b_bounded, _, _) = r.pick_route_for_request_with_hint(
            Some("homed-long"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
        );
        assert_eq!(b_bounded.unwrap().name, "S1", "must not spill onto busier peer S2");
        r.release_inflight("S1");
        drop(s2_extra);

        // 7. promote_to_long_prefill updates an unphased guard (e.g. cold diverging branch).
        assert!(r.acquire_inflight("S1"));
        let g_promo = r.wrap_acquired_inflight_with_phase("S1", false);
        g_promo.promote_to_long_prefill();
        {
            let core = r.core.lock().unwrap();
            assert_eq!(core.backend("S1").unwrap().prefilling_long, 1);
        }
        drop(g_promo);
        {
            let core = r.core.lock().unwrap();
            assert_eq!(core.backend("S1").unwrap().prefilling_long, 0);
        }
        let stale_handle = g3.phase_handle();
        drop(g1);
        drop(g2);
        drop(g3);
        drop(g4);
        stale_handle.mark_decoding(); // must be a strict no-op after drop
        let core = r.core.lock().unwrap();
        for name in ["S1", "S2"] {
            let b = core.backend(name).unwrap();
            assert_eq!(b.inflight, 0);
            assert_eq!(b.decoding, 0);
            assert_eq!(b.prefilling_long, 0);
        }
    }

    #[test]
    fn warm_decode_home_ignores_one_request_noise_and_long_prefill_leaves_decodes_alone() {
        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let r = Arc::new(
            Router::builder(vec![make_spec("S1", 11311, "studio1"), make_spec("S2", 11312, "studio2")])
                .build(),
        );
        let skip = HashSet::new();
        let occupy = |name: &str, long: bool| {
            assert!(r.acquire_inflight(name));
            let guard = r.wrap_acquired_inflight_with_phase(name, long);
            if !long {
                guard.phase_handle().mark_decoding();
            }
            guard
        };
        let route = |hint: PrefillHint| {
            r.core.lock().unwrap().set_home("warm", "S1");
            let (chosen, _, _) = r.pick_route_for_request_with_hint(
                Some("warm"),
                &skip,
                false,
                None,
                &FetchCluster,
                &|| Vec::new(),
                true,
                hint,
            );
            let name = chosen.unwrap().name;
            r.release_inflight(&name);
            name
        };

        let mut s1 = vec![occupy("S1", false), occupy("S1", false)];
        let s2 = occupy("S2", false);
        assert_eq!(route(PrefillHint::ShortOrDecode), "S1", "2 vs 1 is noise");
        s1.push(occupy("S1", false));
        assert_eq!(route(PrefillHint::ShortOrDecode), "S2", "3 vs 1 is a real imbalance");

        drop(s2);
        assert_eq!(route(PrefillHint::LongPrefill), "S2", "idle peer takes the prefill");
        let _prefilling_peer = occupy("S2", true);
        assert_eq!(route(PrefillHint::LongPrefill), "S2", "prefill joins the prefilling peer");
    }

    #[test]
    fn low_priority_headroom_needs_a_serving_backend_below_ceiling_without_long_prefill() {
        let r = Arc::new(
            Router::builder(vec![make_spec("S1", 11311, "studio1"), make_spec("S2", 11312, "studio2")])
                .build(),
        );
        let prefill = {
            assert!(r.acquire_inflight("S2"));
            r.wrap_acquired_inflight_with_phase("S2", true)
        };
        assert_eq!(r.long_prefills(), 1);
        assert!(r.has_low_priority_headroom(&[], None));
        assert!(!r.has_low_priority_headroom(&[], Some("S2")), "long prefill closes S2");
        assert!(!r.has_low_priority_headroom(&["S1".to_string()], None), "barred S1 is no headroom");

        for taken in 1..=4 {
            assert!(r.has_low_priority_headroom(&[], None), "headroom at {}", taken - 1);
            assert!(r.acquire_inflight("S1"));
        }
        assert!(!r.has_low_priority_headroom(&[], None));
        drop(prefill);
        assert!(r.has_low_priority_headroom(&[], None));
    }

    #[test]
    fn short_or_decode_spills_off_long_prefill_home_and_packs_up_to_eight() {
        let r = Arc::new(
            Router::builder(vec![
                make_spec("S1", 11311, "studio1"),
                make_spec("S2", 11312, "studio2"),
            ])
            .build(),
        );
        let noop_cluster = NoopCluster;
        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let fetch_cluster = FetchCluster;
        let skip = HashSet::new();

        // S1 is running a long prefill (inflight=1, prefilling_long=1); S2 has 1 active decode
        // (inflight=1, decoding=1, prefilling_long=0).
        assert!(r.acquire_inflight("S1"));
        let g_long = r.wrap_acquired_inflight_with_phase("S1", true);
        assert!(r.acquire_inflight("S2"));
        let g_dec = r.wrap_acquired_inflight_with_phase("S2", false);
        g_dec.phase_handle().mark_decoding();

        {
            let mut core = r.core.lock().unwrap();
            core.set_home("short-on-prefiller", "S1");
        }

        // Without KV fetch enabled, homed ShortOrDecode stays on S1 to avoid discarding KV.
        let (b_nofetch, _, _) = r.pick_route_for_request_with_hint(
            Some("short-on-prefiller"),
            &skip,
            false,
            None,
            &noop_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(b_nofetch.unwrap().name, "S1");
        r.release_inflight("S1");

        // With KV fetch enabled, ShortOrDecode spills off long-prefilling S1 onto decoding S2,
        // even when S2 already has more inflight decodes than S1's single long prefill (up to cap 8).
        let (b_spill, _, _) = r.pick_route_for_request_with_hint(
            Some("short-on-prefiller"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(b_spill.unwrap().name, "S2");
        r.release_inflight("S2");

        // Verify ShortOrDecode still spills off S1 (home_inf=1, home_long=1) onto S2 when S2 has
        // 2..=7 active decodes (`other_inf > home_inf` yet `< SHORT_DECODE_PACK_CAP`), and ranks 1.
        let mut s2_extra = Vec::new();
        for _ in 0..6 {
            assert!(r.acquire_inflight("S2"));
            let g = r.wrap_acquired_inflight_with_phase("S2", false);
            g.phase_handle().mark_decoding();
            s2_extra.push(g);
        }
        {
            let core = r.core.lock().unwrap();
            let s2 = core.backend("S2").unwrap();
            assert_eq!(s2.inflight, 7);
            assert_eq!(RouterCore::backend_phase_rank(s2, PrefillHint::ShortOrDecode), 1);
        }
        let (b_spill_busy, _, _) = r.pick_route_for_request_with_hint(
            Some("short-on-prefiller"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(
            b_spill_busy.unwrap().name,
            "S2",
            "ShortOrDecode must still spill off LongPrefill S1 onto decoding S2 at inflight=7"
        );
        r.release_inflight("S2");

        // Once S2 reaches SHORT_DECODE_PACK_CAP (8), rank becomes 2 and spill stops overloading S2.
        assert!(r.acquire_inflight("S2"));
        let g8 = r.wrap_acquired_inflight_with_phase("S2", false);
        g8.phase_handle().mark_decoding();
        {
            let core = r.core.lock().unwrap();
            let s2 = core.backend("S2").unwrap();
            assert_eq!(s2.inflight, 8);
            assert_eq!(RouterCore::backend_phase_rank(s2, PrefillHint::ShortOrDecode), 2);
        }
        let (b_at_cap, _, _) = r.pick_route_for_request_with_hint(
            Some("short-on-prefiller"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(b_at_cap.unwrap().name, "S1");
        r.release_inflight("S1");
        drop(g8);
        drop(s2_extra);
        drop(g_dec);
        drop(g_long);

        // Phase-aware cost tie-break: when both backends are opposite-phase (rank 3)
        // with equal or higher total inflight on S2, ShortOrDecode prefers S2 (1 long prefill +
        // 2 decodes -> cost 11) over S1 (2 long prefills -> cost 18).
        assert!(r.acquire_inflight("S1"));
        let s1_l1 = r.wrap_acquired_inflight_with_phase("S1", true);
        assert!(r.acquire_inflight("S1"));
        let s1_l2 = r.wrap_acquired_inflight_with_phase("S1", true);
        assert!(r.acquire_inflight("S2"));
        let s2_l1 = r.wrap_acquired_inflight_with_phase("S2", true);
        assert!(r.acquire_inflight("S2"));
        let s2_d1 = r.wrap_acquired_inflight_with_phase("S2", false);
        s2_d1.phase_handle().mark_decoding();
        assert!(r.acquire_inflight("S2"));
        let s2_d2 = r.wrap_acquired_inflight_with_phase("S2", false);
        s2_d2.phase_handle().mark_decoding();
        let (b_phase, _, _) = r.pick_route_for_request_with_hint(
            Some("fresh-decode-mixed"),
            &skip,
            false,
            None,
            &fetch_cluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
        );
        assert_eq!(
            b_phase.unwrap().name,
            "S2",
            "ShortOrDecode must prefer fewer long prefills (phase-aware cost) over lower raw inflight"
        );
        r.release_inflight("S2");
        drop((s1_l1, s1_l2, s2_l1, s2_d1, s2_d2));
    }

    #[test]
    fn revert_route_claim_restores_sticky_table_home_without_confirmed_session() {
        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
        ])
        .build();
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k-persisted", "S1");
            assert!(!core.sessions.contains_key("k-persisted"));
        }
        assert!(r.acquire_inflight("S1"));
        let _busy_s1 = r.wrap_acquired_inflight_with_phase("S1", false);

        let (chosen, prev, claim, is_spill) = r.pick_route_for_request_with_spill(
            Some("k-persisted"),
            &HashSet::new(),
            false,
            None,
            &FetchCluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
            true,
        );
        assert!(is_spill, "busy S1 with idle S2 should attempt voluntary spill");
        assert_eq!(chosen.as_ref().map(|b| b.name.as_str()), Some("S2"));
        assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S1"));
        assert!(claim.is_none(), "voluntary spill must defer committing home until peer_fetch lands");
        {
            let core = r.core.lock().unwrap();
            assert_eq!(
                core.table.get("k-persisted").map(String::as_str),
                Some("S1"),
                "sticky home must stay on warm S1 while peer_fetch is pending"
            );
        }

        // Once committed after peer_fetch, reverting must still restore persisted S1, not erase it.
        let committed = r.commit_spill_claim("k-persisted", "S2", true);
        r.revert_route_claim(Some("k-persisted"), Some(committed));
        r.release_inflight("S2");

        let core = r.core.lock().unwrap();
        assert_eq!(
            core.table.get("k-persisted").map(String::as_str),
            Some("S1"),
            "reverting a provisional spill on a persisted sticky key must restore S1, not erase it"
        );
        assert!(!core.sessions.contains_key("k-persisted"));
        drop(core);

        // Unconfirmed brand-new provisional pick must NOT be promoted into prev_home when another
        // provisional pick supersedes it and both later revert.
        let (c_a, _, claim_a, _) = r.pick_route_for_request_with_spill(
            Some("k-unconfirmed"),
            &HashSet::new(),
            false,
            Some("S1"),
            &FetchCluster,
            &|| Vec::new(),
            false,
            PrefillHint::ShortOrDecode,
            false,
        );
        assert_eq!(c_a.as_ref().map(|b| b.name.as_str()), Some("S1"));
        let claim_b = r.commit_spill_claim("k-unconfirmed", "S2", false);
        r.revert_route_claim(Some("k-unconfirmed"), Some(claim_b));
        r.revert_route_claim(Some("k-unconfirmed"), claim_a);
        r.release_inflight("S1");
        let core = r.core.lock().unwrap();
        assert!(
            core.table.get("k-unconfirmed").is_none(),
            "reverting unconfirmed provisional picks must not leave a stale table entry"
        );
        assert!(!core.sessions.contains_key("k-unconfirmed"));
    }

    #[test]
    fn spill_cooldown_suppresses_repeat_voluntary_spill_until_home_changes() {
        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S2", 11312, "studio2"),
        ])
        .build();
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k-cool", "S1");
        }
        assert!(r.acquire_inflight("S1"));
        let busy_s1 = r.wrap_acquired_inflight_with_phase("S1", false);

        r.note_spill_failed("k-cool", "S1");
        let (chosen, _, claim, is_spill) = r.pick_route_for_request_with_spill(
            Some("k-cool"),
            &HashSet::new(),
            false,
            None,
            &FetchCluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
            true,
        );
        assert!(!is_spill, "cooled-down key must not re-attempt voluntary spill off S1");
        assert_eq!(chosen.as_ref().map(|b| b.name.as_str()), Some("S1"));
        r.revert_route_claim(Some("k-cool"), claim);
        r.release_inflight("S1");
        drop(busy_s1);

        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k-cool", "S2");
        }
        assert!(r.acquire_inflight("S2"));
        let _busy_s2 = r.wrap_acquired_inflight_with_phase("S2", false);
        let (chosen2, _, claim2, is_spill2) = r.pick_route_for_request_with_spill(
            Some("k-cool"),
            &HashSet::new(),
            false,
            None,
            &FetchCluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
            true,
        );
        assert!(is_spill2, "cooldown for S1 must not block spilling off new home S2");
        assert_eq!(chosen2.as_ref().map(|b| b.name.as_str()), Some("S1"));
        r.revert_route_claim(Some("k-cool"), claim2);
        r.release_inflight("S1");
    }

    #[test]
    fn voluntary_spill_moves_off_busy_home_to_idle_peer_with_one_idle_session() {
        use serde_json::json;
        struct FetchCluster;
        impl ClusterApi for FetchCluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
        }
        let r = Router::builder(vec![
            make_spec("S3", 11313, "studio3"),
            make_spec("S4", 11314, "studio4"),
        ])
        .build();
        let m1 = vec![json!({"role": "user", "content": "session on S3"})];
        let m2 = vec![json!({"role": "user", "content": "session A on S4"})];
        let m3 = vec![json!({"role": "user", "content": "session B on S4"})];
        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k-s3", "S3");
            core.set_home("k-s4-a", "S4");
            core.set_home("k-s4-b", "S4");
        }
        r.commit_session_branch("k-s3", "k-s3", &m1, None, "S3");
        r.commit_session_branch("k-s4-a", "k-s4-a", &m2, None, "S4");
        r.commit_session_branch("k-s4-b", "k-s4-b", &m3, None, "S4");
        assert!(r.acquire_inflight("S4"));
        let _busy_s4 = r.wrap_acquired_inflight_with_phase("S4", false);

        // S4 has inflight=1, active=2; S3 has inflight=0, active=1 -> spill k-s4-b to idle S3.
        let (chosen, prev, claim, is_spill) = r.pick_route_for_request_with_spill(
            Some("k-s4-b"),
            &HashSet::new(),
            false,
            None,
            &FetchCluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
            true,
        );
        assert!(is_spill, "busy S4 (act=2) must spill onto idle S3 (act=1)");
        assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S4"));
        assert_eq!(chosen.as_ref().map(|b| b.name.as_str()), Some("S3"));
        r.revert_route_claim(Some("k-s4-b"), claim);
        r.release_inflight("S3");

        // Equal session counts (S4 act=1, S3 act=1) must not ping-pong.
        let r2 = Router::builder(vec![
            make_spec("S3", 11313, "studio3"),
            make_spec("S4", 11314, "studio4"),
        ])
        .build();
        {
            let mut core = r2.core.lock().unwrap();
            core.set_home("k-s3", "S3");
            core.set_home("k-s4-a", "S4");
        }
        r2.commit_session_branch("k-s3", "k-s3", &m1, None, "S3");
        r2.commit_session_branch("k-s4-a", "k-s4-a", &m2, None, "S4");
        assert!(r2.acquire_inflight("S4"));
        let _busy_s4_2 = r2.wrap_acquired_inflight_with_phase("S4", false);
        let (chosen2, _, claim2, is_spill2) = r2.pick_route_for_request_with_spill(
            Some("k-s4-a"),
            &HashSet::new(),
            false,
            None,
            &FetchCluster,
            &|| Vec::new(),
            true,
            PrefillHint::ShortOrDecode,
            true,
        );
        assert!(!is_spill2, "equal act=1 vs act=1 must stay warm on home");
        assert_eq!(chosen2.as_ref().map(|b| b.name.as_str()), Some("S4"));
        r2.revert_route_claim(Some("k-s4-a"), claim2);
        r2.release_inflight("S4");
    }

    #[test]
    fn cold_compacted_prompt_on_busy_home_spills_to_idle_tp2_bypassing_transfer_open() {
        use serde_json::json;
        struct Tp2Cluster;
        impl ClusterApi for Tp2Cluster {
            fn fetch_enabled(&self) -> bool {
                true
            }
            fn serving_width(&self, name: &str) -> u32 {
                if name == "S1" { 2 } else { 1 }
            }
            fn transfer_open(&self, name: &str) -> bool {
                name != "S1"
            }
        }
        let r = Router::builder(vec![
            make_spec("S1", 11311, "studio1"),
            make_spec("S3", 11313, "studio3"),
            make_spec("S4", 11314, "studio4"),
        ])
        .build();
        let old_msgs = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "turn 1"}),
            json!({"role": "assistant", "content": "reply 1"}),
            json!({"role": "user", "content": "turn 2"}),
        ];
        let compacted_msgs = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "compacted summary"}),
        ];
        let compacted_chain = message_chain(&compacted_msgs, None);

        // Before any committed history (e.g. post-restart), is_cold_on_home stays false.
        assert!(!r.is_cold_on_home("k-gifts", Some(&compacted_chain), 105_000, 105_000));

        {
            let mut core = r.core.lock().unwrap();
            core.set_home("k-gifts", "S4");
        }
        r.commit_session_branch("k-gifts", "k-gifts", &old_msgs, None, "S4");
        assert!(r.is_cold_on_home("k-gifts", Some(&compacted_chain), 105_000, 105_000));

        // When home S4 is idle, stay on S4 even if compacted.
        let (idle_pick, _, idle_claim, idle_spill) = r.pick_route_for_request_with_options(
            Some("k-gifts"),
            &HashSet::new(),
            false,
            None,
            &Tp2Cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
            true,
            true,
        );
        assert!(!idle_spill);
        assert_eq!(idle_pick.as_ref().map(|b| b.name.as_str()), Some("S4"));
        r.revert_route_claim(Some("k-gifts"), idle_claim);
        r.release_inflight("S4");

        // When S4 and S3 are busy and TP2 S1 (transfer_open=false) is idle, route straight to S1.
        assert!(r.acquire_inflight("S4"));
        let _busy_s4 = r.wrap_acquired_inflight_with_phase("S4", false);
        assert!(r.acquire_inflight("S3"));
        let _busy_s3 = r.wrap_acquired_inflight_with_phase("S3", false);

        let (chosen, prev, claim, is_spill) = r.pick_route_for_request_with_options(
            Some("k-gifts"),
            &HashSet::new(),
            false,
            None,
            &Tp2Cluster,
            &|| Vec::new(),
            true,
            PrefillHint::LongPrefill,
            true,
            true,
        );
        assert!(!is_spill, "cold compacted move must not require peer_fetch");
        assert_eq!(prev.as_ref().map(|b| b.name.as_str()), Some("S4"));
        assert_eq!(chosen.as_ref().map(|b| b.name.as_str()), Some("S1"));
        r.revert_route_claim(Some("k-gifts"), claim);
        r.release_inflight("S1");
    }
}
