//! Sticky conversation routing, backend health probing, refusal re-homing, and traffic windows.

pub mod sticky;
pub mod windows;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use crate::util::{any_true, emit_structured_log, error_chain, join_all};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::body::Bytes;
use hyper::header;
use hyper::Request;
use hyper_util::rt::TokioIo;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;

use crate::types::{unix_now_s, BackendSpec, ClusterApi, NoopCluster, PromptCredit};
use sticky::StickyStore;
use windows::{Series1h, TrafficRecord, HISTORY_MAX};

pub const CONNECT_S: f64 = 5.0;
pub const DOWN_S: f64 = 30.0;
pub const PROBE_TIMEOUT_S: f64 = 0.5;
pub const PROBE_TTL_S: f64 = 3.0;
pub const SESSION_S: f64 = 600.0;
pub const ACTIVE_S: f64 = 120.0;
pub const PROMPT_CREDIT_S: f64 = 300.0;
pub const CONV_PER_KEY: usize = 8;

pub const MEMORY_REFUSAL_REASONS: &[&str] = &["memory_refused", "no_memory", "import_no_room"];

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

/// Live state and counters for a single configured backend.
#[derive(Debug, Clone)]
pub struct BackendState {
    pub spec: BackendSpec,
    pub inflight: u64,
    pub routed: u64,
    pub failed: u64,
    pub cut: u64,
    pub refused: u64,
    pub s2xx: u64,
    pub s4xx: u64,
    pub s5xx: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub down_until: f64,
    pub probe_until: Option<f64>,
    pub probe_ok: bool,
    pub unready_count: u64,
    pub cooldown_count: u64,
    pub last_error: Option<String>,
}

impl BackendState {
    pub fn new(spec: BackendSpec) -> Self {
        Self {
            spec,
            inflight: 0,
            routed: 0,
            failed: 0,
            cut: 0,
            refused: 0,
            s2xx: 0,
            s4xx: 0,
            s5xx: 0,
            bytes_in: 0,
            bytes_out: 0,
            down_until: 0.0,
            probe_until: None,
            probe_ok: true,
            unready_count: 0,
            cooldown_count: 0,
            last_error: None,
        }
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
    pub parent_tip: String,
    pub tips: Vec<String>,
    pub committed_at: Option<f64>,
    pub backend: Option<String>,
}

/// Sticky-session record tracked in `RouterCore.sessions`.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub ts: f64,
    pub backend: String,
    /// True for non-chat sticky keys counted directly as 1 session; false for chat keys
    /// whose demand is accounted per-branch via `convs` + `inflight_branches`.
    pub count_as_single: bool,
    pub confirmed: bool,
    pub gen: u64,
}

/// Generation-checked rollback token for a provisional route claim in `table`/`sessions`.
#[derive(Debug, Clone)]
pub struct RouteClaim {
    prev_confirmed_session: Option<SessionRecord>,
    gen: u64,
}

impl RouteClaim {
    /// Combine an earlier attempt's claim with a retry's claim while preserving any
    /// intervening concurrent request's write, and keeping the earlier claim when the final
    /// retry finds no candidate backend (`next == None`).
    pub fn chain(earlier: Option<Self>, next: Option<Self>, before_gen: Option<u64>) -> Option<Self> {
        let Some(next) = next else {
            return earlier;
        };
        match earlier {
            Some(old) if before_gen == Some(old.gen) => Some(Self {
                prev_confirmed_session: old.prev_confirmed_session,
                gen: next.gen,
            }),
            _ => Some(next),
        }
    }
}

#[derive(Debug, Clone)]
struct InflightBranchEntry {
    count: usize,
    tip: Option<String>,
    backend: String,
}

/// RAII guard tracking an in-flight admitted branch under `(key, sid)`.
/// Automatically decrements/removes the entry on Drop across retries, refusals, errors, and EOF.
pub struct InflightBranchGuard {
    router: Arc<Router>,
    key: String,
    sid: String,
}

impl Drop for InflightBranchGuard {
    fn drop(&mut self) {
        let mut core = self.router.core.lock().expect("router core poisoned");
        if let Some(branches) = core.inflight_branches.get_mut(&self.key) {
            if let Some(entry) = branches.get_mut(&self.sid) {
                entry.count = entry.count.saturating_sub(1);
                if entry.count == 0 {
                    branches.remove(&self.sid);
                }
            }
            if branches.is_empty() {
                core.inflight_branches.remove(&self.key);
            }
        }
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
    tagged: IndexMap<String, ()>,
    prompts: HashMap<String, HashMap<String, PromptCreditEntry>>,
}

/// Metadata persisted in `<sticky.file>.meta`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KeyMeta {
    pub last: f64,
    pub tokens: Option<u64>,
    pub group: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
}

/// All mutable routing state protected by a single non-reentrant `Mutex<RouterCore>`.
pub struct RouterCore {
    pub backends: Vec<BackendState>,
    pub table: IndexMap<String, String>,
    pub sessions: IndexMap<String, SessionRecord>,
    session_gen: u64,
    pub key_meta: IndexMap<String, KeyMeta>,
    pub key_meta_generation: u64,
    pub key_refusals: IndexMap<String, HashSet<String>>,
    convs: IndexMap<String, ConvEntry>,
    inflight_branches: HashMap<String, HashMap<String, InflightBranchEntry>>,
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
            table: IndexMap::new(),
            sessions: IndexMap::new(),
            session_gen: 1,
            key_meta: IndexMap::new(),
            key_meta_generation: 0,
            key_refusals: IndexMap::new(),
            convs: IndexMap::new(),
            inflight_branches: HashMap::new(),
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
        self.inflight_branches
            .get(key)
            .is_some_and(|m| m.values().any(|e| e.count > 0))
    }

    pub fn active_sessions_locked(&self, now: f64) -> HashMap<String, usize> {
        let mut counts: HashMap<String, usize> =
            self.backends.iter().map(|b| (b.spec.name.clone(), 0)).collect();

        // 1. Non-chat sticky keys counted directly as 1 active session each.
        for (k, rec) in self.sessions.iter() {
            if rec.count_as_single
                && now - rec.ts <= ACTIVE_S
                && self.convs.get(k).is_none_or(|c| c.sids.is_empty())
                && !self.has_inflight_branch_locked(k)
            {
                if let Some(c) = counts.get_mut(&rec.backend) {
                    *c += 1;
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
        for (k, m) in &self.inflight_branches {
            if m.values().any(|e| e.count > 0) {
                chat_keys.insert(k.as_str());
            }
        }
        for k in chat_keys {
            let mut active_by_sid: HashMap<&str, &str> = HashMap::new();
            if let Some(conv) = self.convs.get(k) {
                for (sid, entry) in &conv.sids {
                    if entry.committed_at.is_some_and(|ts| now - ts <= ACTIVE_S) {
                        let bname = entry
                            .backend
                            .as_deref()
                            .or_else(|| self.sessions.get(k).map(|r| r.backend.as_str()))
                            .or_else(|| self.table.get(k).map(String::as_str));
                        if let Some(b) = bname {
                            active_by_sid.insert(sid.as_str(), b);
                        }
                    }
                }
            }
            if let Some(inflight) = self.inflight_branches.get(k) {
                for (sid, entry) in inflight {
                    if entry.count > 0 {
                        active_by_sid.insert(sid.as_str(), entry.backend.as_str());
                    }
                }
            }
            for backend in active_by_sid.values() {
                if let Some(c) = counts.get_mut(*backend) {
                    *c += 1;
                }
            }
        }
        counts
    }

    /// Active sessions weighted for placement/spillover: excludes committed, non-inflight
    /// tiny single-turn one-shots (`count <= 1` and `tokens < 2048`, e.g. title/classifier calls)
    /// so brief utility calls do not make an idle backend look busier than one holding a 200K session.
    pub fn substantial_active_sessions_locked(&self, now: f64) -> HashMap<String, usize> {
        const TINY_ONESHOT_TOKENS: u64 = 2048;
        let mut counts: HashMap<String, usize> =
            self.backends.iter().map(|b| (b.spec.name.clone(), 0)).collect();

        for (k, rec) in self.sessions.iter() {
            if rec.count_as_single
                && now - rec.ts <= ACTIVE_S
                && self.convs.get(k).is_none_or(|c| c.sids.is_empty())
                && !self.has_inflight_branch_locked(k)
            {
                let tiny = self
                    .key_meta
                    .get(k)
                    .and_then(|m| m.tokens)
                    .is_some_and(|t| t < TINY_ONESHOT_TOKENS);
                if !tiny {
                    if let Some(c) = counts.get_mut(&rec.backend) {
                        *c += 1;
                    }
                }
            }
        }

        let mut chat_keys: HashSet<&str> = HashSet::new();
        for (k, conv) in &self.convs {
            if !conv.sids.is_empty() {
                chat_keys.insert(k.as_str());
            }
        }
        for (k, m) in &self.inflight_branches {
            if m.values().any(|e| e.count > 0) {
                chat_keys.insert(k.as_str());
            }
        }
        for k in chat_keys {
            let mut active_by_sid: HashMap<&str, &str> = HashMap::new();
            let tiny_meta = self
                .key_meta
                .get(k)
                .and_then(|m| m.tokens)
                .is_some_and(|t| t < TINY_ONESHOT_TOKENS);
            if let Some(conv) = self.convs.get(k) {
                for (sid, entry) in &conv.sids {
                    if entry.committed_at.is_some_and(|ts| now - ts <= ACTIVE_S) {
                        if entry.count <= 1 && tiny_meta {
                            continue;
                        }
                        let bname = entry
                            .backend
                            .as_deref()
                            .or_else(|| self.sessions.get(k).map(|r| r.backend.as_str()))
                            .or_else(|| self.table.get(k).map(String::as_str));
                        if let Some(b) = bname {
                            active_by_sid.insert(sid.as_str(), b);
                        }
                    }
                }
            }
            if let Some(inflight) = self.inflight_branches.get(k) {
                for (sid, entry) in inflight {
                    if entry.count > 0 {
                        active_by_sid.insert(sid.as_str(), entry.backend.as_str());
                    }
                }
            }
            for backend in active_by_sid.values() {
                if let Some(c) = counts.get_mut(*backend) {
                    *c += 1;
                }
            }
        }
        counts
    }

    pub fn active_session_total_locked(&self, now: f64) -> u64 {
        self.active_sessions_locked(now).values().sum::<usize>() as u64
    }

    pub fn lightest_locked(
        &self,
        candidate_indices: &[usize],
        now: f64,
    ) -> Option<usize> {
        self.lightest_with_widths_locked(candidate_indices, &[], now)
    }

    fn lightest_with_widths_locked(
        &self,
        candidate_indices: &[usize],
        serving_widths: &[u32],
        now: f64,
    ) -> Option<usize> {
        let active = self.active_sessions_locked(now);
        let substantial = self.substantial_active_sessions_locked(now);
        candidate_indices
            .iter()
            .copied()
            .min_by_key(|&idx| {
                let b = &self.backends[idx];
                let sub = substantial.get(&b.spec.name).copied().unwrap_or(0);
                let act = active.get(&b.spec.name).copied().unwrap_or(0);
                let width = serving_widths.get(idx).copied().unwrap_or(1).max(1);
                (b.inflight, sub, act, std::cmp::Reverse(width), b.routed)
            })
    }

    pub fn candidates_locked(
        &self,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        drained: &HashSet<String>,
        now: f64,
    ) -> Vec<usize> {
        self.candidates_with_admits_locked(
            skip,
            strict_live,
            pin_group,
            drained,
            &HashSet::new(),
            now,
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
            .filter(|&i| self.backends[i].down_until <= now)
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

    pub fn pick_locked(
        &mut self,
        key: Option<&str>,
        live_indices: &[usize],
        now: f64,
    ) -> (Option<BackendSpec>, Option<BackendSpec>) {
        let (chosen, prev, _, _) =
            self.pick_locked_with_claim(key, live_indices, &[], now, true, false);
        if chosen.is_some() {
            if let Some(k) = key {
                if let Some(rec) = self.sessions.get_mut(k) {
                    rec.confirmed = true;
                }
            }
        }
        (chosen, prev)
    }

    fn pick_locked_with_claim(
        &mut self,
        key: Option<&str>,
        live_indices: &[usize],
        serving_widths: &[u32],
        now: f64,
        count_as_single: bool,
        allow_rebalance_spill: bool,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>, Option<u64>) {
        let prev_name = key.and_then(|k| self.table.get(k).cloned());
        let prev = prev_name
            .as_deref()
            .and_then(|pn| self.backend(pn))
            .map(|b| b.spec.clone());

        if live_indices.is_empty() {
            return (None, prev, None, None);
        }

        let prev_live_idx = prev_name.as_deref().and_then(|pn| {
            live_indices
                .iter()
                .copied()
                .find(|&i| self.backends[i].spec.name == pn)
        });

        let chosen_idx = match prev_live_idx {
            Some(home_idx) if allow_rebalance_spill && live_indices.len() > 1 => {
                let active = self.active_sessions_locked(now);
                let substantial = self.substantial_active_sessions_locked(now);
                let home_inf = self.backends[home_idx].inflight;
                let home_act = substantial
                    .get(&self.backends[home_idx].spec.name)
                    .copied()
                    .unwrap_or(0);
                let best_other = live_indices
                    .iter()
                    .copied()
                    .filter(|&i| i != home_idx)
                    .min_by_key(|&i| {
                        let b = &self.backends[i];
                        let width = serving_widths.get(i).copied().unwrap_or(1).max(1);
                        (
                            b.inflight,
                            substantial.get(&b.spec.name).copied().unwrap_or(0),
                            active.get(&b.spec.name).copied().unwrap_or(0),
                            std::cmp::Reverse(width),
                            b.routed,
                        )
                    });
                let spill = best_other.filter(|&other_idx| {
                    let other_inf = self.backends[other_idx].inflight;
                    let other_act = substantial
                        .get(&self.backends[other_idx].spec.name)
                        .copied()
                        .unwrap_or(0);
                    (home_inf >= 2 && home_inf > other_inf)
                        || (home_inf >= 1 && other_inf == 0 && other_act == 0)
                        || (home_inf >= 1
                            && home_inf >= other_inf
                            && home_act >= other_act + 2)
                });
                Some(spill.unwrap_or(home_idx))
            }
            Some(home_idx) => Some(home_idx),
            None => {
                if key.is_some() {
                    self.lightest_with_widths_locked(live_indices, serving_widths, now)
                } else {
                    live_indices.iter().copied().min_by_key(|&i| {
                        let width = serving_widths.get(i).copied().unwrap_or(1).max(1);
                        (
                            self.backends[i].inflight,
                            std::cmp::Reverse(width),
                            self.backends[i].routed,
                        )
                    })
                }
            }
        };

        let Some(idx) = chosen_idx else {
            return (None, prev, None, None);
        };

        let chosen_name = self.backends[idx].spec.name.clone();
        let mut claim = None;
        let mut before_gen = None;
        if let Some(k) = key {
            self.table.shift_remove(k);
            self.table.insert(k.to_string(), chosen_name.clone());
            while self.table.len() > self.sticky_size {
                self.table.shift_remove_index(0);
            }
            let existing = self.sessions.shift_remove(k);
            before_gen = existing.as_ref().map(|r| r.gen);
            let prev_confirmed = existing.filter(|r| r.confirmed);
            let gen = self.next_session_gen();
            let rec = SessionRecord {
                ts: now,
                backend: chosen_name,
                count_as_single: count_as_single
                    || prev_confirmed.as_ref().is_some_and(|r| r.count_as_single),
                confirmed: prev_confirmed.is_some(),
                gen,
            };
            self.sessions.insert(k.to_string(), rec);
            self.prune_sessions_locked(now);
            claim = Some(RouteClaim {
                prev_confirmed_session: prev_confirmed,
                gen,
            });
        }
        self.backends[idx].inflight += 1;
        (Some(self.backends[idx].spec.clone()), prev, claim, before_gen)
    }

    pub fn mark_down_locked(&mut self, name: &str, now: f64) -> bool {
        let Some(b) = self.backend_mut(name) else {
            return false;
        };
        let deadline = now + DOWN_S;
        if deadline <= now.max(b.down_until) {
            return false;
        }
        if b.down_until <= now {
            b.unready_count += 1;
            b.cooldown_count += 1;
        }
        b.down_until = deadline;
        b.probe_until = None;
        b.probe_ok = false;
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
        if !self.convs.contains_key(key) {
            self.convs.insert(key.to_string(), ConvEntry::default());
        } else {
            let entry = self.convs.shift_remove(key).unwrap();
            self.convs.insert(key.to_string(), entry);
        }
        while self.convs.len() > self.sticky_size.max(1) {
            self.convs.shift_remove_index(0);
        }
        self.convs.get_mut(key).unwrap()
    }
}

/// RAII inflight slot guard for `PeerFetch` / `Mover` / proxy requests.
pub struct InflightGuard {
    router: Arc<Router>,
    backend_name: String,
    active: bool,
}

impl InflightGuard {
    /// Disarm without decrementing (only if caller manually released).
    pub fn disarm(&mut self) {
        self.active = false;
    }

    pub fn backend_name(&self) -> &str {
        &self.backend_name
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.active {
            self.router.release_inflight(&self.backend_name);
        }
    }
}

/// RAII guard tracking concurrent active generation requests for TP4 step-down peak detection.
pub struct GenerationGuard {
    router: Arc<Router>,
    active: bool,
}

impl GenerationGuard {
    /// Disarm without decrementing (only if caller manually ended).
    pub fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for GenerationGuard {
    fn drop(&mut self) {
        if self.active {
            self.router.end_generation();
        }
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
    sticky_store: Mutex<Option<Arc<StickyStore>>>,
    request_log_stats_fn: Mutex<Option<RequestLogStatsFn>>,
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
            start_time: round3_val(unix_now_s()),
            start_mono,
            sticky_store: Mutex::new(None),
            request_log_stats_fn: Mutex::new(None),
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

    /// Attach a `StickyStore` so `/stats.json` includes `"sticky"`.
    pub fn set_sticky_store(&self, store: Arc<StickyStore>) {
        *self.sticky_store.lock().expect("sticky_store mutex poisoned") = Some(store);
    }

    /// Attach an optional request log stats callback for `/stats.json["request_log"]`.
    pub fn set_request_log_stats_fn(&self, f: Arc<dyn Fn() -> Option<Value> + Send + Sync>) {
        *self
            .request_log_stats_fn
            .lock()
            .expect("request_log_stats_fn mutex poisoned") = Some(f);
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

    /// Acquire an inflight slot on backend `name` (used by `PeerFetch`/`Mover`).
    pub fn acquire_inflight(&self, name: &str) -> bool {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.inflight += 1;
            true
        } else {
            false
        }
    }

    /// Release an inflight slot on backend `name`.
    pub fn release_inflight(&self, name: &str) -> bool {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.inflight = b.inflight.saturating_sub(1);
            true
        } else {
            false
        }
    }

    /// RAII inflight guard for `PeerFetch` / `Mover` / cluster tasks.
    pub fn inflight_guard(self: &Arc<Self>, name: &str) -> Option<InflightGuard> {
        if self.acquire_inflight(name) {
            Some(InflightGuard {
                router: Arc::clone(self),
                backend_name: name.to_string(),
                active: true,
            })
        } else {
            None
        }
    }

    /// Wrap an inflight slot already acquired by `pick_route` into an RAII `InflightGuard`.
    pub fn wrap_acquired_inflight(self: &Arc<Self>, name: &str) -> InflightGuard {
        InflightGuard {
            router: Arc::clone(self),
            backend_name: name.to_string(),
            active: true,
        }
    }

    /// Alias matching v1 `router.done(b)`.
    pub fn done(&self, name: &str) {
        let _ = self.release_inflight(name);
    }

    /// Increment active generation counter and update peak concurrency since last `take_generation_peak`.
    pub fn begin_generation(&self) {
        let mut core = self.core.lock().expect("router core poisoned");
        core.generating = core.generating.saturating_add(1);
        core.generating_peak = core.generating_peak.max(core.generating);
    }

    /// Decrement active generation counter.
    pub fn end_generation(&self) {
        let mut core = self.core.lock().expect("router core poisoned");
        core.generating = core.generating.saturating_sub(1);
    }

    /// RAII guard for active generation concurrency tracking.
    pub fn generation_guard(self: &Arc<Self>) -> GenerationGuard {
        self.begin_generation();
        GenerationGuard {
            router: Arc::clone(self),
            active: true,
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
        core.backend(name).is_some_and(|b| b.down_until > now)
    }

    /// Atomically flip sticky ownership of `key` from `src` to `dst` under `Mutex<RouterCore>`.
    /// Updates `table`, `sessions`, and `key_meta[key].group` iff `table.get(key) == Some(src)`.
    pub fn flip_sticky_key(&self, key: &str, src: &str, dst: &str) -> bool {
        let mut core = self.core.lock().expect("router core poisoned");
        if core.table.get(key).map(String::as_str) != Some(src) {
            return false;
        }
        if let Some(entry) = core.table.get_mut(key) {
            *entry = dst.to_string();
        }
        if core.sessions.contains_key(key) {
            let gen = core.next_session_gen();
            if let Some(rec) = core.sessions.get_mut(key) {
                rec.backend = dst.to_string();
                rec.gen = gen;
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
            b.note_error(reason.to_string());
        }
        core.mark_down_locked(name, now)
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
            b.note_error(error.into());
        }
        let established = core.mark_down_locked(name, now);
        let unready = core.backend(name).map(|b| b.unready_count).unwrap_or(0);
        (unready, established)
    }

    pub fn proxied(&self, name: &str) {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.routed += 1;
        }
    }

    pub fn status(&self, name: &str, code: u16) {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            if (200..300).contains(&code) {
                b.s2xx += 1;
            } else if (400..500).contains(&code) {
                b.s4xx += 1;
            } else if (500..600).contains(&code) {
                b.s5xx += 1;
            }
        }
    }

    pub fn cut(&self, name: &str) {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.cut += 1;
        }
    }

    pub fn refused(&self, name: &str) {
        let mut core = self.core.lock().expect("router core poisoned");
        if let Some(b) = core.backend_mut(name) {
            b.refused += 1;
        }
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
        let live = core.candidates_locked(skip, strict_live, pin_group, &drained, now);
        core.pick_locked(key, &live, now)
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
        let (chosen, prev, _, _) =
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
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>, Option<u64>) {
        let mut prev = None;
        for _ in 0..=self.backend_specs().len() {
            let avoid: HashSet<String> = skip.iter().cloned().chain(barred()).collect();
            let (chosen, before, claim, before_gen) =
                self.pick_from_snapshot(key, &avoid, strict_live, pin_group, cluster, !is_chat);
            prev = before;
            let lost = chosen
                .as_ref()
                .filter(|b| !cluster.admits(&b.name) || barred().contains(&b.name));
            let Some(backend) = lost else {
                return (chosen, prev, claim, before_gen);
            };
            self.release_inflight(&backend.name);
            self.revert_route_claim(key, claim);
        }
        (None, prev, None, None)
    }

    fn pick_from_snapshot(
        &self,
        key: Option<&str>,
        skip: &HashSet<String>,
        strict_live: bool,
        pin_group: Option<&str>,
        cluster: &dyn ClusterApi,
        count_as_single: bool,
    ) -> (Option<BackendSpec>, Option<BackendSpec>, Option<RouteClaim>, Option<u64>) {
        let drained: HashSet<String> = self.collect_drained_from(cluster).into_iter().collect();
        let non_admitting = self.collect_non_admitting_from(cluster);
        let serving_widths = self.collect_serving_widths_from(cluster);
        let strict = strict_live || cluster.switcher_active();
        let allow_rebalance_spill =
            !count_as_single && pin_group.is_none() && cluster.fetch_enabled();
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
            now,
            count_as_single,
            allow_rebalance_spill,
        )
    }

    /// Collect formed TP serving widths per backend index from `ClusterApi` without holding `RouterCore`.
    fn collect_serving_widths_from(&self, cluster: &dyn ClusterApi) -> Vec<u32> {
        let names: Vec<String> = {
            let core = self.core.lock().expect("router core poisoned");
            core.backends.iter().map(|b| b.spec.name.clone()).collect()
        };
        names
            .into_iter()
            .map(|n| cluster.serving_width(&n).max(1))
            .collect()
    }

    /// Snapshot of per-backend routing load and admission state for diagnostic `route_move` logs.
    pub fn route_debug_snapshot(&self, cluster: &dyn ClusterApi) -> Value {
        let non_admitting = self.collect_non_admitting_from(cluster);
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let active = core.active_sessions_locked(now);
        let substantial = core.substantial_active_sessions_locked(now);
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
        let names: Vec<String> = {
            let core = self.core.lock().expect("router core poisoned");
            core.backends.iter().map(|b| b.spec.name.clone()).collect()
        };
        names
            .into_iter()
            .filter(|n| !cluster.admits(n))
            .collect()
    }

    /// Collect drained backend names from `ClusterApi` without holding `RouterCore`.
    pub fn collect_drained_from(&self, cluster: &dyn ClusterApi) -> Vec<String> {
        let names: Vec<String> = {
            let core = self.core.lock().expect("router core poisoned");
            core.backends.iter().map(|b| b.spec.name.clone()).collect()
        };
        names
            .into_iter()
            .filter(|n| cluster.is_drained(n))
            .collect()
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
        let chain = message_chain(messages, variant);
        let tip = chain[chain.len() - 1].as_str();
        let core = self.core.lock().expect("router core poisoned");
        let matched = core
            .convs
            .get(key)
            .and_then(|entry| continued_session(&entry.sids, &chain))?;
        let divergent_inflight = core
            .inflight_branches
            .get(key)
            .and_then(|m| m.get(&matched))
            .is_some_and(|e| e.count > 0 && e.tip.as_deref() != Some(tip));
        if divergent_inflight {
            None
        } else {
            Some(matched)
        }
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
        let chain = message_chain(messages, variant);
        let tip = chain[chain.len() - 1].clone();
        let mut core = self.core.lock().expect("router core poisoned");

        // 1. Exact in-flight tip match -> reuse the same sid for concurrent identical requests.
        let same_inflight_sid = core.inflight_branches.get(key).and_then(|m| {
            m.iter()
                .find(|(_, e)| e.count > 0 && e.tip.as_deref() == Some(tip.as_str()))
                .map(|(sid, _)| sid.clone())
        });

        // 2. Committed ancestor match -> reuse ONLY if not currently in-flight with a different tip.
        let reusable_committed_sid = if same_inflight_sid.is_none() {
            core.convs
                .get(key)
                .and_then(|entry| continued_session(&entry.sids, &chain))
                .filter(|matched| {
                    !core
                        .inflight_branches
                        .get(key)
                        .and_then(|m| m.get(matched))
                        .is_some_and(|e| e.count > 0 && e.tip.as_deref() != Some(tip.as_str()))
                })
        } else {
            None
        };

        let sid = match same_inflight_sid.or(reusable_committed_sid) {
            Some(s) => s,
            None => {
                let conv_empty = core.convs.get(key).is_none_or(|e| e.sids.is_empty());
                let inflight_empty = core.inflight_branches.get(key).is_none_or(|m| m.is_empty());
                if conv_empty && inflight_empty {
                    key.to_string()
                } else {
                    let prefix = &tip[..8.min(tip.len())];
                    let det = format!("{key}.{prefix}");
                    let taken = core.convs.get(key).is_some_and(|e| e.sids.contains_key(&det))
                        || core
                            .inflight_branches
                            .get(key)
                            .is_some_and(|m| m.contains_key(&det));
                    if !taken {
                        det
                    } else {
                        format!("{key}.{}", uuid_hex_8())
                    }
                }
            }
        };

        let entry = core
            .inflight_branches
            .entry(key.to_string())
            .or_default()
            .entry(sid.clone())
            .or_insert_with(|| InflightBranchEntry {
                count: 0,
                tip: Some(tip.clone()),
                backend: backend_name.to_string(),
            });
        entry.count += 1;
        entry.backend = backend_name.to_string();
        if entry.tip.is_none() {
            entry.tip = Some(tip);
        }
        (
            sid.clone(),
            InflightBranchGuard {
                router: Arc::clone(self),
                key: key.to_string(),
                sid,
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
        let entry = core
            .inflight_branches
            .entry(key.to_string())
            .or_default()
            .entry(sid.to_string())
            .or_insert_with(|| InflightBranchEntry {
                count: 0,
                tip: None,
                backend: backend_name.to_string(),
            });
        entry.count += 1;
        entry.backend = backend_name.to_string();
        InflightBranchGuard {
            router: Arc::clone(self),
            key: key.to_string(),
            sid: sid.to_string(),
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
        let count = chain.len() - 1;
        let tip = chain[count].clone();
        let parent_tip = chain[count.saturating_sub(1)].clone();
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        let active_inflight: HashSet<String> = core
            .inflight_branches
            .get(key)
            .map(|m| {
                m.iter()
                    .filter(|(_, e)| e.count > 0)
                    .map(|(s, _)| s.clone())
                    .collect()
            })
            .unwrap_or_default();

        let canonical_sid = {
            let entry = core.touch_conv_locked(key);
            // Commit under `candidate_sid` (the exact SID sent upstream) rather than rematching
            // an ancestor that another concurrent branch may still be running under.
            let canonical_sid = if !candidate_sid.is_empty() {
                if let Some(existing) = entry.sids.get(candidate_sid).cloned() {
                    let extends_existing = existing.count <= count
                        && chain.get(existing.count).is_some_and(|h| h == &existing.tip);
                    if extends_existing {
                        entry.sids.shift_remove(candidate_sid);
                        entry.sids.insert(
                            candidate_sid.to_string(),
                            SessionEntry {
                                count,
                                tip,
                                parent_tip,
                                tips: chain,
                                committed_at: Some(now),
                                backend: Some(backend_name.to_string()),
                            },
                        );
                        candidate_sid.to_string()
                    } else if existing.tips.get(count).is_some_and(|t| t == &tip) {
                        // Slow earlier turn of the exact same branch: refresh without regressing.
                        entry.sids.shift_remove(candidate_sid);
                        entry.sids.insert(
                            candidate_sid.to_string(),
                            SessionEntry {
                                committed_at: Some(now),
                                backend: Some(backend_name.to_string()),
                                ..existing
                            },
                        );
                        candidate_sid.to_string()
                    } else {
                        let prefix = &tip[..8.min(tip.len())];
                        let det = format!("{key}.{prefix}");
                        let sid = if !entry.sids.contains_key(&det) {
                            det
                        } else {
                            format!("{key}.{}", uuid_hex_8())
                        };
                        entry.sids.insert(
                            sid.clone(),
                            SessionEntry {
                                count,
                                tip,
                                parent_tip,
                                tips: chain,
                                committed_at: Some(now),
                                backend: Some(backend_name.to_string()),
                            },
                        );
                        sid
                    }
                } else {
                    entry.sids.insert(
                        candidate_sid.to_string(),
                        SessionEntry {
                            count,
                            tip,
                            parent_tip,
                            tips: chain,
                            committed_at: Some(now),
                            backend: Some(backend_name.to_string()),
                        },
                    );
                    candidate_sid.to_string()
                }
            } else {
                let matched = continued_session(&entry.sids, &chain)
                    .filter(|s| !active_inflight.contains(s));
                let sid = match matched {
                    Some(s) => {
                        entry.sids.shift_remove(&s);
                        s
                    }
                    None if entry.sids.is_empty() => key.to_string(),
                    None => {
                        let prefix = &tip[..8.min(tip.len())];
                        let det = format!("{key}.{prefix}");
                        if !entry.sids.contains_key(&det) {
                            det
                        } else {
                            format!("{key}.{}", uuid_hex_8())
                        }
                    }
                };
                entry.sids.insert(
                    sid.clone(),
                    SessionEntry {
                        count,
                        tip,
                        parent_tip,
                        tips: chain,
                        committed_at: Some(now),
                        backend: Some(backend_name.to_string()),
                    },
                );
                sid
            };

            // Retain all currently active branches (within ACTIVE_S or in-flight); only evict
            // expired checkpoints once above CONV_PER_KEY.
            loop {
                if entry.sids.len() <= CONV_PER_KEY {
                    break;
                }
                let inactive_idx = entry.sids.iter().position(|(s, se)| {
                    !active_inflight.contains(s)
                        && se.committed_at.is_none_or(|ts| now - ts > ACTIVE_S)
                });
                match inactive_idx {
                    Some(idx) => {
                        if let Some((evicted, _)) = entry.sids.shift_remove_index(idx) {
                            entry.prompts.remove(&evicted);
                        }
                    }
                    None => break,
                }
            }

            entry.sent = Some(canonical_sid.clone());
            entry.tagged.shift_remove(&canonical_sid);
            entry.tagged.insert(canonical_sid.clone(), ());
            let tagged_cap = entry.sids.len().max(CONV_PER_KEY);
            while entry.tagged.len() > tagged_cap {
                entry.tagged.shift_remove_index(0);
            }
            canonical_sid
        };

        // Ensure sticky table and confirmed session record stay current even if `sessions[key]`
        // was pruned while a long stream ran.
        core.table.shift_remove(key);
        core.table.insert(key.to_string(), backend_name.to_string());
        while core.table.len() > core.sticky_size {
            core.table.shift_remove_index(0);
        }
        let gen = core.next_session_gen();
        let existing_single = core
            .sessions
            .shift_remove(key)
            .is_some_and(|r| r.count_as_single && r.confirmed);
        core.sessions.insert(
            key.to_string(),
            SessionRecord {
                ts: now,
                backend: backend_name.to_string(),
                count_as_single: existing_single,
                confirmed: true,
                gen,
            },
        );
        canonical_sid
    }

    /// Record sent/tagged metadata on a successful 2xx chat request that had no `messages` array.
    pub fn commit_non_msg_chat_tag(&self, key: &str, sid: &str, backend_name: &str) {
        let now = self.now();
        let mut core = self.core.lock().expect("router core poisoned");
        {
            let entry = core.touch_conv_locked(key);
            entry.sent = Some(sid.to_string());
            entry.tagged.shift_remove(sid);
            entry.tagged.insert(sid.to_string(), ());
            while entry.tagged.len() > CONV_PER_KEY {
                entry.tagged.shift_remove_index(0);
            }
        }
        let gen = core.next_session_gen();
        core.sessions.shift_remove(key);
        core.sessions.insert(
            key.to_string(),
            SessionRecord {
                ts: now,
                backend: backend_name.to_string(),
                count_as_single: true,
                confirmed: true,
                gen,
            },
        );
    }

    pub fn fetch_sid(&self, key: &str, sid: Option<&str>) -> String {
        self.fetch_sid_for_messages(key, sid, None, None, None)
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
        let req_chain = messages.map(|msgs| message_chain(msgs, variant));
        let now = self.now();
        let core = self.core.lock().expect("router core poisoned");
        let src_box = src_backend
            .and_then(|name| core.backend(name))
            .map(|b| b.spec.box_name.as_str());
        if let Some(entry) = core.convs.get(key) {
            let is_on_src = |candidate: &str, se: &SessionEntry| -> bool {
                src_backend.is_some_and(|name| se.backend.as_deref() == Some(name))
                    || src_box.is_some_and(|b| {
                        entry
                            .prompts
                            .get(candidate)
                            .and_then(|p| p.get(b))
                            .is_some_and(|e| (0.0..PROMPT_CREDIT_S).contains(&(now - e.ts)))
                    })
            };
            let exact_tagged = sid.filter(|s| entry.tagged.contains_key(*s));
            if let Some(s) = exact_tagged {
                if src_backend.is_none() || entry.sids.get(s).is_none_or(|se| is_on_src(s, se)) {
                    return s.to_string();
                }
            }
            if let Some(ref chain) = req_chain {
                let mut best_on_src: Option<(usize, &str)> = None;
                let mut best_any: Option<(usize, &str)> = None;
                for tagged_sid in entry.tagged.keys().rev() {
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
        let existing = prompts
            .get(box_name)
            .filter(|e| (0.0..PROMPT_CREDIT_S).contains(&(now - e.ts)))
            .map(|e| e.credit.tokens)
            .unwrap_or(0);
        if tokens >= existing {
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
        let dst_existing = prompts
            .get(dst_box)
            .filter(|e| (0.0..PROMPT_CREDIT_S).contains(&(now - e.ts)))
            .map(|e| e.credit.tokens)
            .unwrap_or(0);
        if expected.tokens > dst_existing {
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
        let tokens = if let Some(Value::Object(u)) = usage {
            let mut sum = 0u64;
            let mut any = false;
            let in_tok = u
                .get("prompt_tokens")
                .or_else(|| u.get("input_tokens"))
                .and_then(|v| v.as_u64());
            let out_tok = u
                .get("completion_tokens")
                .or_else(|| u.get("output_tokens"))
                .and_then(|v| v.as_u64());
            for tok in [in_tok, out_tok].into_iter().flatten() {
                sum = sum.saturating_add(tok);
                any = true;
            }
            if any {
                Some(sum)
            } else {
                prior_tokens
            }
        } else {
            prior_tokens
        };
        let sid = core.export_sid_locked(key);
        let meta = KeyMeta {
            last: unix_now_s(),
            tokens,
            group: group.to_string(),
            sid,
        };
        core.key_meta.shift_remove(key);
        core.key_meta.insert(key.to_string(), meta);
        while core.key_meta.len() > core.sticky_size {
            core.key_meta.shift_remove_index(0);
        }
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
        core.key_refusals.insert(key.to_string(), refused.clone());
        while core.key_refusals.len() > core.sticky_size {
            core.key_refusals.shift_remove_index(0);
        }

        let live = core.candidates_locked(&refused, true, None, &drained, now);
        let chosen_idx = core.lightest_locked(&live, now)?;
        let chosen_spec = core.backends[chosen_idx].spec.clone();

        core.table.shift_remove(key);
        core.table.insert(key.to_string(), chosen_spec.name.clone());
        while core.table.len() > core.sticky_size {
            core.table.shift_remove_index(0);
        }
        if let Some(mut rec) = core.sessions.shift_remove(key) {
            rec.backend = chosen_spec.name.clone();
            rec.gen = core.next_session_gen();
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
        core.table.shift_remove(k);
        core.table.insert(k.to_string(), backend_name.to_string());
        while core.table.len() > core.sticky_size {
            core.table.shift_remove_index(0);
        }
        let gen = core.next_session_gen();
        let count_as_single = core
            .sessions
            .shift_remove(k)
            .is_none_or(|r| r.count_as_single);
        core.sessions.insert(
            k.to_string(),
            SessionRecord {
                ts: now,
                backend: backend_name.to_string(),
                count_as_single,
                confirmed: true,
                gen,
            },
        );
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
        if core.sessions.get(k).map(|r| r.gen) != Some(claim.gen) {
            return;
        }
        if let Some(prev) = claim.prev_confirmed_session {
            core.table.shift_remove(k);
            core.table.insert(k.to_string(), prev.backend.clone());
            while core.table.len() > core.sticky_size {
                core.table.shift_remove_index(0);
            }
            core.sessions.shift_remove(k);
            core.sessions.insert(k.to_string(), prev);
        } else if !core.has_inflight_branch_locked(k) {
            core.table.shift_remove(k);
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
            if b.down_until > now {
                b.probe_until = None;
                b.probe_ok = false;
                return false;
            }
            b.probe_ok = ok;
            b.probe_until = Some(now + self.probe_ttl);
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
        if b.down_until > now {
            return Some(false);
        }
        if let Some(until) = b.probe_until {
            if now < until {
                return Some(b.probe_ok);
            }
        }
        None
    }

    /// Probe `/health` across all backends concurrently (returns `true` as soon as any responds 200).
    pub async fn any_healthy(&self) -> bool {
        let specs = self.backend_specs();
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
                g.insert("inflight".into(), Value::from(b.inflight));
                g.insert("routed".into(), Value::from(b.routed));
                g.insert("failed".into(), Value::from(b.failed));
                g.insert("cut".into(), Value::from(b.cut));
                g.insert("refused".into(), Value::from(b.refused));
                g.insert("s2xx".into(), Value::from(b.s2xx));
                g.insert("s4xx".into(), Value::from(b.s4xx));
                g.insert("s5xx".into(), Value::from(b.s5xx));
                g.insert(
                    "drained".into(),
                    Value::from(drained_set.contains(&b.spec.name)),
                );
                g.insert("down".into(), Value::from(b.down_until > now));
                g.insert("last_error".into(), Value::from(b.last_error.clone()));
                g.insert("at".into(), Value::from(b.spec.addr()));
                g.insert("box".into(), Value::from(b.spec.box_name.clone()));
                gm.insert(b.spec.name.clone(), Value::Object(g));
            }
            (core.table.len(), gm)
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

        struct BackendSnap {
            name: String,
            at: String,
            box_name: String,
            inflight: u64,
            routed: u64,
            failed: u64,
            cut: u64,
            refused: u64,
            s2xx: u64,
            s4xx: u64,
            s5xx: u64,
            down: bool,
            bytes_in: u64,
            bytes_out: u64,
            sessions: usize,
        }

        let (now, keys_n, sess_total, tot_in, tot_out, recs, snaps) = {
            let now = self.now();
            let mut core = self.core.lock().expect("router core poisoned");
            core.prune_records_locked(now);
            core.prune_sessions_locked(now);

            let recs: Vec<TrafficRecord> = core.records.iter().cloned().collect();
            let keys_n = core.table.len();
            let sess_total = core.sessions.len();
            let mut sess_by_group: HashMap<String, usize> =
                core.backends.iter().map(|b| (b.spec.name.clone(), 0)).collect();
            for rec in core.sessions.values() {
                if let Some(c) = sess_by_group.get_mut(&rec.backend) {
                    *c += 1;
                }
            }

            let snaps: Vec<BackendSnap> = core
                .backends
                .iter()
                .map(|b| BackendSnap {
                    name: b.spec.name.clone(),
                    at: b.spec.addr(),
                    box_name: b.spec.box_name.clone(),
                    inflight: b.inflight,
                    routed: b.routed,
                    failed: b.failed,
                    cut: b.cut,
                    refused: b.refused,
                    s2xx: b.s2xx,
                    s4xx: b.s4xx,
                    s5xx: b.s5xx,
                    down: b.down_until > now,
                    bytes_in: b.bytes_in,
                    bytes_out: b.bytes_out,
                    sessions: sess_by_group.get(&b.spec.name).copied().unwrap_or(0),
                })
                .collect();

            (
                now,
                keys_n,
                sess_total,
                core.total_bytes_in,
                core.total_bytes_out,
                recs,
                snaps,
            )
        };

        let reach_results = join_all(snaps.iter().map(|s| async move {
            let ok = if s.down {
                false
            } else {
                self.reachable(&s.name).await
            };
            (s.name.clone(), ok)
        }))
        .await;
        let reach_map: HashMap<String, bool> = reach_results.into_iter().collect();

        let mut by_group: HashMap<&str, Vec<TrafficRecord>> = snaps
            .iter()
            .map(|s| (s.name.as_str(), Vec::new()))
            .collect();
        for r in &recs {
            if let Some(bname) = r.backend.as_deref() {
                if let Some(vec) = by_group.get_mut(bname) {
                    vec.push(r.clone());
                }
            }
        }

        let mut groups = Map::new();
        for s in &snaps {
            let down = s.down || !reach_map.get(&s.name).copied().unwrap_or(false);
            let is_drained = drained.contains(&s.name);
            let is_borrowed = layout_stats
                .get(&s.name)
                .and_then(|v| v.get("borrowed"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let state = if is_borrowed {
                "borrowed"
            } else if is_drained {
                "drained"
            } else if down {
                "down"
            } else {
                "serving"
            };
            let grecs = by_group.get(s.name.as_str()).map(Vec::as_slice).unwrap_or(&[]);
            let g_windows = windows_for_export(grecs, now);
            let g_series = windows::summarize_series(grecs, now);

            let mut g = Map::new();
            g.insert("inflight".into(), Value::from(s.inflight));
            g.insert("routed".into(), Value::from(s.routed));
            g.insert("failed".into(), Value::from(s.failed));
            g.insert("cut".into(), Value::from(s.cut));
            g.insert("refused".into(), Value::from(s.refused));
            g.insert("s2xx".into(), Value::from(s.s2xx));
            g.insert("s4xx".into(), Value::from(s.s4xx));
            g.insert("s5xx".into(), Value::from(s.s5xx));
            g.insert("down".into(), Value::from(down));
            g.insert("state".into(), Value::from(state));
            g.insert("last_error".into(), Value::from(self.last_error(&s.name)));
            g.insert("at".into(), Value::from(s.at.clone()));
            g.insert("box".into(), Value::from(s.box_name.clone()));
            g.insert("sessions".into(), Value::from(s.sessions));
            g.insert("bytes_in".into(), Value::from(s.bytes_in));
            g.insert("bytes_out".into(), Value::from(s.bytes_out));
            g.insert("windows".into(), g_windows);
            g.insert("series_1h".into(), serde_json::to_value(g_series).unwrap_or(Value::Null));
            groups.insert(s.name.clone(), Value::Object(g));
        }

        let tot_windows = windows_for_export(&recs, now);
        let tot_series: Series1h = windows::summarize_series(&recs, now);
        let mut total = Map::new();
        total.insert(
            "inflight".into(),
            Value::from(snaps.iter().map(|s| s.inflight).sum::<u64>()),
        );
        total.insert(
            "routed".into(),
            Value::from(snaps.iter().map(|s| s.routed).sum::<u64>()),
        );
        total.insert(
            "failed".into(),
            Value::from(snaps.iter().map(|s| s.failed).sum::<u64>()),
        );
        total.insert(
            "cut".into(),
            Value::from(snaps.iter().map(|s| s.cut).sum::<u64>()),
        );
        total.insert(
            "refused".into(),
            Value::from(snaps.iter().map(|s| s.refused).sum::<u64>()),
        );
        total.insert(
            "s2xx".into(),
            Value::from(snaps.iter().map(|s| s.s2xx).sum::<u64>()),
        );
        total.insert(
            "s4xx".into(),
            Value::from(snaps.iter().map(|s| s.s4xx).sum::<u64>()),
        );
        total.insert(
            "s5xx".into(),
            Value::from(snaps.iter().map(|s| s.s5xx).sum::<u64>()),
        );
        total.insert("bytes_in".into(), Value::from(tot_in));
        total.insert("bytes_out".into(), Value::from(tot_out));
        total.insert("windows".into(), tot_windows);
        total.insert(
            "series_1h".into(),
            serde_json::to_value(tot_series).unwrap_or(Value::Null),
        );

        let mut out = Map::new();
        out.insert("title".into(), Value::from(self.title.clone()));
        out.insert("keys".into(), Value::from(keys_n));
        out.insert("sessions".into(), Value::from(sess_total));
        out.insert("start_time".into(), Value::from(self.start_time));
        out.insert(
            "uptime_s".into(),
            Value::from(round3_val((now - self.start_mono).max(0.0))),
        );
        out.insert("total".into(), Value::Object(total));
        out.insert("groups".into(), Value::Object(groups));
        out.insert("layout".into(), layout_stats);
        if !cluster_stats.is_null() {
            out.insert("cluster".into(), cluster_stats);
        }

        let sticky_snap = self
            .sticky_store
            .lock()
            .expect("sticky_store mutex poisoned")
            .as_ref()
            .map(|s| s.stats());
        if let Some(st) = sticky_snap {
            out.insert("sticky".into(), serde_json::to_value(st).unwrap_or(Value::Null));
        }

        let req_log_snap = self
            .request_log_stats_fn
            .lock()
            .expect("request_log_stats_fn mutex poisoned")
            .as_ref()
            .and_then(|f| f());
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
        let core = self.core.lock().expect("router core poisoned");
        core.table
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub(crate) fn replace_sticky_table(&self, table: IndexMap<String, String>) {
        let mut core = self.core.lock().expect("router core poisoned");
        core.table = table;
    }

    pub(crate) fn key_meta_snapshot(&self) -> (u64, IndexMap<String, KeyMeta>) {
        let core = self.core.lock().expect("router core poisoned");
        (core.key_meta_generation, core.key_meta.clone())
    }

    pub(crate) fn replace_key_meta(&self, meta: IndexMap<String, KeyMeta>) {
        let mut core = self.core.lock().expect("router core poisoned");
        core.key_meta = meta;
        core.key_meta_generation = 0;
    }
}

// Re-export tiny helper for windows JSON formatting without breaking `windows.rs` cleanliness.
mod windows_ext {
    use serde_json::Value;
    use super::windows::{windows_for, TrafficRecord, WindowSummary};
    use indexmap::IndexMap;

    pub fn round3_val(v: f64) -> f64 {
        (v * 1000.0).round() / 1000.0
    }

    pub fn windows_for_export(recs: &[TrafficRecord], now: f64) -> Value {
        let map: IndexMap<String, WindowSummary> = windows_for(recs, now);
        serde_json::to_value(map).unwrap_or(Value::Null)
    }
}
use windows_ext::{round3_val, windows_for_export};

// --- HTTP Health & Metrics Helpers ---

/// Probe `GET /health` on `backend` with `timeout`. `Ok` iff status == 200; `Err` says what failed.
pub async fn probe_health(backend: &BackendSpec, timeout: Duration) -> Result<(), String> {
    if backend.scheme != "http" {
        return Err(format!("unsupported scheme: {}", backend.scheme));
    }
    let addr = backend.addr();
    let attempt = async {
        let stream = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| format!("health: {}", error_chain(&e)))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method("GET")
            .uri("/health")
            .header(header::HOST, &addr)
            .header(header::CONNECTION, "close")
            .body(Empty::<Bytes>::new())
            .map_err(|e| format!("health: {e}"))?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| format!("health: {}", error_chain(&e)))?;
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
    if backend.scheme != "http" {
        return (502, Vec::new(), "application/json".to_string());
    }
    let addr = backend.addr();
    let res = tokio::time::timeout(timeout, async {
        let stream = TcpStream::connect(&addr).await.ok()?;
        let (mut sender, conn) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .ok()?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut builder = Request::builder()
            .method("GET")
            .uri("/metrics.json")
            .header(header::HOST, &addr)
            .header(header::CONNECTION, "close");
        if let Some(key) = api_key {
            if !key.is_empty() {
                builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
            }
        }
        let req = builder.body(Empty::<Bytes>::new()).ok()?;
        let resp = sender.send_request(req).await.ok()?;
        let status = resp.status().as_u16();
        let ctype = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/json")
            .to_string();
        let collected = Limited::new(resp.into_body(), 16 * 1024 * 1024)
            .collect()
            .await
            .ok()?
            .to_bytes()
            .to_vec();
        Some((status, collected, ctype))
    })
    .await;

    match res {
        Ok(Some(tuple)) => tuple,
        _ => (502, Vec::new(), "application/json".to_string()),
    }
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
            Some(Value::Bool(b)) => {
                if *b {
                    "True".to_string()
                } else {
                    "False".to_string()
                }
            }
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
        b'{' => {
            let mut pos = skip_json_ws(bytes, start + 1);
            if pos < bytes.len() && bytes[pos] == b'}' {
                return Ok(pos + 1);
            }
            loop {
                pos = skip_json_ws(bytes, pos);
                pos = scan_json_string(bytes, pos)?;
                pos = skip_json_ws(bytes, pos);
                if pos >= bytes.len() || bytes[pos] != b':' {
                    return Err("expected ':'".into());
                }
                pos = skip_json_ws(bytes, pos + 1);
                pos = scan_json_value(s, pos, depth + 1)?;
                pos = skip_json_ws(bytes, pos);
                if pos >= bytes.len() {
                    return Err("unterminated object".into());
                }
                match bytes[pos] {
                    b',' => pos += 1,
                    b'}' => return Ok(pos + 1),
                    _ => return Err("expected ',' or '}'".into()),
                }
            }
        }
        b'[' => {
            let mut pos = skip_json_ws(bytes, start + 1);
            if pos < bytes.len() && bytes[pos] == b']' {
                return Ok(pos + 1);
            }
            loop {
                pos = skip_json_ws(bytes, pos);
                pos = scan_json_value(s, pos, depth + 1)?;
                pos = skip_json_ws(bytes, pos);
                if pos >= bytes.len() {
                    return Err("unterminated array".into());
                }
                match bytes[pos] {
                    b',' => pos += 1,
                    b']' => return Ok(pos + 1),
                    _ => return Err("expected ',' or ']'".into()),
                }
            }
        }
        b't' => {
            if bytes[start..].starts_with(b"true") {
                Ok(start + 4)
            } else {
                Err("invalid literal".into())
            }
        }
        b'f' => {
            if bytes[start..].starts_with(b"false") {
                Ok(start + 5)
            } else {
                Err("invalid literal".into())
            }
        }
        b'n' => {
            if bytes[start..].starts_with(b"null") {
                Ok(start + 4)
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

/// Exact byte scanner preserving raw JSON text & schema key order for `CHAT_CACHE_FIELDS`.
pub fn raw_cache_variant(body: &[u8]) -> Result<IndexMap<String, String>, String> {
    let text = std::str::from_utf8(body).map_err(|e| e.to_string())?;
    let text = text.strip_prefix('\u{FEFF}').unwrap_or(text);
    let bytes = text.as_bytes();
    let mut pos = skip_json_ws(bytes, 0);
    if pos >= bytes.len() || bytes[pos] != b'{' {
        return Err("expected '{'".into());
    }
    pos += 1;

    let mut fields: HashMap<String, String> = HashMap::new();
    loop {
        pos = skip_json_ws(bytes, pos);
        if pos >= bytes.len() {
            return Err("unexpected EOF".into());
        }
        if bytes[pos] == b'}' {
            break;
        }
        let key_end = scan_json_string(bytes, pos)?;
        let field_name: String = serde_json::from_str(&text[pos..key_end])
            .map_err(|e| format!("invalid key string: {e}"))?;
        pos = skip_json_ws(bytes, key_end);
        if pos >= bytes.len() || bytes[pos] != b':' {
            return Err("expected ':'".into());
        }
        let val_start = skip_json_ws(bytes, pos + 1);
        let val_end = scan_json_value(text, val_start, 0)?;
        if CHAT_CACHE_FIELDS.contains(&field_name.as_str()) {
            fields.insert(field_name, text[val_start..val_end].to_string());
        }
        pos = skip_json_ws(bytes, val_end);
        if pos >= bytes.len() {
            return Err("unexpected EOF after value".into());
        }
        if bytes[pos] == b',' {
            pos += 1;
        } else if bytes[pos] == b'}' {
            break;
        } else {
            return Err("expected ',' or '}'".into());
        }
    }

    let mut out = IndexMap::new();
    for &field in CHAT_CACHE_FIELDS {
        if let Some(v) = fields.remove(field) {
            out.insert(field.to_string(), v);
        }
    }
    Ok(out)
}

/// Replace top-level JSON string `"model"` values in-place while preserving every other byte
/// (whitespace, key order, and nested objects like `tools` / `messages` for KV prefix caching).
pub fn rewrite_top_level_model(body: &[u8], replacement: &str) -> Option<Vec<u8>> {
    let raw_text = std::str::from_utf8(body).ok()?;
    let bom_len = if raw_text.starts_with('\u{FEFF}') { 3 } else { 0 };
    let text = &raw_text[bom_len..];
    let bytes = text.as_bytes();
    let mut pos = skip_json_ws(bytes, 0);
    if pos >= bytes.len() || bytes[pos] != b'{' {
        return None;
    }
    pos += 1;

    let mut spans: Vec<(usize, usize)> = Vec::new();
    loop {
        pos = skip_json_ws(bytes, pos);
        if pos >= bytes.len() {
            return None;
        }
        if bytes[pos] == b'}' {
            break;
        }
        let key_end = scan_json_string(bytes, pos).ok()?;
        let field_name: String = serde_json::from_str(&text[pos..key_end]).ok()?;
        pos = skip_json_ws(bytes, key_end);
        if pos >= bytes.len() || bytes[pos] != b':' {
            return None;
        }
        let val_start = skip_json_ws(bytes, pos + 1);
        let val_end = scan_json_value(text, val_start, 0).ok()?;
        if field_name == "model" && bytes.get(val_start) == Some(&b'"') {
            spans.push((bom_len + val_start, bom_len + val_end));
        }
        pos = skip_json_ws(bytes, val_end);
        if pos >= bytes.len() {
            return None;
        }
        if bytes[pos] == b',' {
            pos += 1;
        } else if bytes[pos] == b'}' {
            break;
        } else {
            return None;
        }
    }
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

fn sort_json_keys(v: &Value) -> Value {
    match v {
        Value::Object(map) => {
            let mut sorted: BTreeMap<&str, Value> = BTreeMap::new();
            for (k, val) in map {
                sorted.insert(k.as_str(), sort_json_keys(val));
            }
            let mut out = Map::with_capacity(sorted.len());
            for (k, val) in sorted {
                out.insert(k.to_string(), val);
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sort_json_keys).collect()),
        other => other.clone(),
    }
}

/// Compute cumulative SHA-256 hash chain matching `ds41-router.py:3792-3799`:
/// insertion-order `variant` seed + sorted-key message JSON blobs.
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
    for m in messages {
        let sorted = sort_json_keys(m);
        let blob = serde_json::to_string(&sorted).unwrap_or_default();
        let prev = chain.last().expect("chain non-empty");
        let combined = format!("{prev}{blob}");
        chain.push(sha256_hex(combined.as_bytes()));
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

fn text_is_memory_refusal(text: &str) -> bool {
    text.contains("does not fit in GPU memory")
        || (text.contains("requires ~") && text.contains("GPU memory but only"))
}

fn obj_is_memory_refusal(v: &Value) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };
    let err = obj.get("error");
    if let Some(Value::String(s)) = err {
        return text_is_memory_refusal(s);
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
        .map(text_is_memory_refusal)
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
        text.contains("\"reason\":\"memory_refused\"") || text_is_memory_refusal(&text)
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
        let (nc1, _, nc_claim1, nc_gen1) = r.pick_route_for_request(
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
        let chained_after_none = RouteClaim::chain(RouteClaim::chain(None, nc_claim1, nc_gen1), None, None);
        assert!(chained_after_none.is_some(), "final None pick must preserve earlier claim");
        r.revert_route_claim(Some(nc_key), chained_after_none);
        assert_eq!(r.sticky_home(nc_key), None);
        assert_eq!(r.active_session_total(), 1, "reverted non-chat key leaves 0 demand");

        // Post-slot rejected pick for a key with earlier committed checkpoints still restores its previous home.
        assert_eq!(r.sticky_home(key).as_deref(), Some("S1"));
        let mut skip_s1 = HashSet::new();
        skip_s1.insert("S1".to_string());
        let (c_s2, _, claim_s2, _) = r.pick_route_for_request(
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
        let (c_a, _, claim_a, _) = r.pick_route_for_request(
            Some(conc_key),
            &Default::default(),
            false,
            None,
            &NoopCluster,
            &Vec::new,
            true,
        );
        let b_a = c_a.unwrap().name;
        let (c_b, _, _claim_b, _) = r.pick_route_for_request(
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
        let (c_sse, _, _, _) = r.pick_route_for_request(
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
        let (chosen, _, _, _) = r.pick_route_for_request(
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
            let (chosen, _, _, _) = r.pick_route_for_request(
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
            let (chosen, prev, _, _) = r.pick_route_for_request(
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
        let (c1, _, _, _) = r.pick_route_for_request(
            Some(&s1_keys[0]),
            &skip,
            false,
            None,
            &cluster,
            &no_barred,
            true,
        );
        assert_eq!(c1.unwrap().name, "S1");
        let (c2, _, _, _) = r.pick_route_for_request(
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
        let (k3_c, _, _, _) = r.pick_route_for_request(Some("s4-extra"), &skip, false, Some("S4"), &cluster, &no_barred, true);
        assert_eq!(k3_c.unwrap().name, "S4");
        r.confirm_route_claim(Some("s4-extra"), "S4");
        r.release_inflight("S4");
        for k in [&s1_keys[0], &s1_keys[1], &s3_keys[0], &s3_keys[1], &s2_keys[0], &s4_keys[0], &s4_keys[1]] {
            let (c, _, _, _) = r.pick_route_for_request(Some(k), &skip, false, None, &cluster, &no_barred, true);
            assert!(c.is_some());
        }
        let (c3, prev3, _, _) = r.pick_route_for_request(Some("s4-extra"), &skip, false, None, &cluster, &no_barred, true);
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
        let (c1, _, _, _) = r.pick_route_for_request(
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
        let (c2, _, _, _) = r.pick_route_for_request(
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
        let (c3, _, _, _) = r.pick_route_for_request(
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

        // Commit two tiny 1-turn 461-token title-generator calls on S1.
        for key in ["title-1", "title-2"] {
            let msgs = vec![serde_json::json!({"role": "user", "content": format!("title {key}")})];
            let (chosen, _) = r.pick_route(Some(key), &skip, false, Some("S1"), &[]);
            assert_eq!(chosen.unwrap().name, "S1");
            let (sid, bg) = r.claim_branch_for_backend(key, &msgs, None, "S1");
            r.commit_session_branch(key, &sid, &msgs, None, "S1");
            r.record_key_usage(key, "S1", Some(&serde_json::json!({"prompt_tokens": 461})));
            drop(bg);
            r.done("S1");
        }

        // Commit one real 278K multi-turn coding session on S3.
        let coding_msgs = vec![
            serde_json::json!({"role": "user", "content": "turn 1"}),
            serde_json::json!({"role": "assistant", "content": "reply 1"}),
            serde_json::json!({"role": "user", "content": "turn 2"}),
        ];
        let (chosen, _) = r.pick_route(Some("coding-a"), &skip, false, Some("S3"), &[]);
        assert_eq!(chosen.unwrap().name, "S3");
        let (sid, bg) = r.claim_branch_for_backend("coding-a", &coding_msgs, None, "S3");
        r.commit_session_branch("coding-a", &sid, &coding_msgs, None, "S3");
        r.record_key_usage(
            "coding-a",
            "S3",
            Some(&serde_json::json!({"prompt_tokens": 278_000})),
        );
        drop(bg);
        r.done("S3");

        // A second coding session arriving with no home must land on idle S1 (substantial_active=0),
        // NOT pile onto S3 (substantial_active=1), despite S1 having 2 tiny one-shot title sessions.
        let (picked, _) = r.pick_route(Some("coding-b"), &skip, false, None, &[]);
        assert_eq!(
            picked.unwrap().name,
            "S1",
            "two 461-token title calls on S1 must not make S1 look busier than S3's 278K session"
        );
        r.done("S1");
    }
}
