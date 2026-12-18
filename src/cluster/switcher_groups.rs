//! 3-state layout (`4xTP1 <-> 2xTP2 <-> TP4`) for `SwitchController`: fixed groups, member-scoped
//! holds, independent adoption and the demand policy. Active only when `switcher.groups` is set.

use super::*;
use crate::cluster::layout::{group_device_matrix, read_width_floor_mib, read_width_max_prompt_tokens};
use tokio::sync::oneshot;

/// How often a held request re-checks its hold when no wake-up arrives.
const MEMBER_WAIT_POLL_S: f64 = 0.05;
const PROMPT_CAP_MISSING: &str = "prompt_cap_missing";

/// Host facts about one group, gathered before `inner` is locked.
struct GroupFacts {
    cap_ok: bool,
    blocked: bool,
    busy: bool,
    prompt: bool,
}

/// A group demand would pick that cannot form: `(group, reason, detail)`.
type Unfit = (SwitchGroup, String, Value);

/// Whether a group found at router start can be adopted.
enum Adoption {
    /// Every member reports it on a current poll, at this attempt.
    Ready(u64),
    /// No member contradicts it, and at least one has not answered yet.
    Waiting,
    Never,
}

/// What a stalled backend takes down, captured when the stall is observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StallScope {
    /// The single 2-state leader.
    Leader,
    /// One formed group, at the attempt it was formed on.
    Group { name: String, n: u64 },
    /// A box that leads nothing, plain TP1 or a follower, for as long as its role is unchanged.
    Member { tenure: u64 },
}

/// Which groups the waiting TP1-only requests need released.
struct PromptScope {
    everyone: bool,
    homes: Vec<String>,
}

impl PromptScope {
    fn holds(&self, g: &SwitchGroup) -> bool {
        self.everyone || self.homes.iter().any(|home| g.contains(home))
    }
}

/// Sentinel reservation attempt for pre-held plain members during an atomic wider step-up.
/// Disjoint from `0` (used by `form_drain`) and `1..=i64::MAX` (used by `next_wire_n()`).
const PREHOLD_PLAIN_N: u64 = u64::MAX;

/// Members held for one transition. Dropping it reopens them, also when the tick is cancelled.
/// When `restore` is non-empty (handed off from an outer `HeldMembers`), dropping without `commit()`
/// puts those outer reservations back atomically without waking waiters.
struct HeldMembers<'a> {
    ctl: &'a SwitchController,
    group: String,
    n: u64,
    restore: Vec<(String, Reservation)>,
}

impl HeldMembers<'_> {
    fn commit(&mut self) {
        self.restore.clear();
    }
}

/// Progress of a manual-mode formation drain on a busy target group.
enum FormDrainState<'a> {
    Ready(HeldMembers<'a>),
    Draining,
    NotNeeded,
}

/// Options controlling how a group release coordinates with manual epochs and same-tick handoffs.
struct ReleaseOpts<'a> {
    expected_epoch: Option<u64>,
    keep_held: bool,
    wait_idle: &'a [String],
    pre_held: Option<HeldMembers<'a>>,
}

impl Drop for HeldMembers<'_> {
    fn drop(&mut self) {
        let should_wake = {
            let mut inner = self.ctl.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut removed = 0usize;
            inner.reserved.retain(|_, r| {
                let drop_it = r.group == self.group && r.n == self.n;
                if drop_it {
                    removed += 1;
                }
                !drop_it
            });
            let restored = self.restore.len();
            for (member, prev) in self.restore.drain(..) {
                inner.reserved.insert(member, prev);
            }
            inner.phase_state = "idle".to_string();
            inner.phase_since = None;
            restored == 0 || restored < removed
        };
        if should_wake {
            self.ctl.wake();
        }
    }
}

/// One request counted as waiting, for exactly as long as this value lives.
/// A TP1-only request is recorded by its home; any other request only as a member waiter.
struct WaiterCount<'a> {
    inner: &'a Mutex<SwitchInner>,
    prompt_home: Option<Option<String>>,
}

impl<'a> WaiterCount<'a> {
    fn new(inner: &'a Mutex<SwitchInner>, prompt_home: Option<Option<String>>) -> Self {
        {
            let mut guard = inner.lock().unwrap_or_else(|e| e.into_inner());
            match &prompt_home {
                Some(home) => guard.prompt_homes.push(home.clone()),
                None => guard.member_waiters = guard.member_waiters.saturating_add(1),
            }
        }
        Self { inner, prompt_home }
    }
}

impl Drop for WaiterCount<'_> {
    fn drop(&mut self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(home) = &self.prompt_home else {
            guard.member_waiters = guard.member_waiters.saturating_sub(1);
            return;
        };
        if let Some(at) = guard.prompt_homes.iter().position(|waiting| waiting == home) {
            guard.prompt_homes.swap_remove(at);
        }
    }
}

async fn cancelled(rx: &mut Option<oneshot::Receiver<()>>) {
    match rx.as_mut() {
        Some(rx) => {
            let _ = rx.await;
        }
        None => std::future::pending::<()>().await,
    }
}

fn client_gone(rx: &mut Option<oneshot::Receiver<()>>) -> bool {
    rx.as_mut()
        .is_some_and(|rx| !matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)))
}

/// Widest group the live concurrency table allows:
/// 0-1 concurrent generations prefer TP4, 2-4 fall back to 2xTP2, 5+ fall back to 4xTP1.
fn widest_for(concurrent: u64) -> u32 {
    match concurrent {
        0..=1 => u32::MAX,
        2..=4 => 2,
        _ => 0,
    }
}

fn round_ms(seconds: f64) -> u64 {
    (seconds.max(0.0) * 1000.0) as u64
}

impl SwitchController {
    pub fn grouped(&self) -> bool {
        !self.groups.is_empty()
    }

    fn group(&self, name: &str) -> Option<&SwitchGroup> {
        self.groups.iter().find(|g| g.name == name)
    }

    fn spec(&self, backend_name: &str) -> Option<&BackendSpec> {
        self.backends.iter().find(|b| b.name == backend_name)
    }

    fn box_name(&self, backend_name: &str) -> String {
        self.spec(backend_name)
            .map_or_else(|| backend_name.to_string(), |b| self.box_of(b))
    }

    /// Backends one transition touches: a group's members in rank order, or every backend.
    pub(super) fn targets(&self, group: Option<&SwitchGroup>) -> Vec<BackendSpec> {
        match group {
            Some(g) => g.members.iter().filter_map(|m| self.spec(m).cloned()).collect(),
            None => self.backends.clone(),
        }
    }

    pub(super) async fn poll_targets(&self, group: Option<&SwitchGroup>) {
        if group.is_none() {
            return self.poll_all().await;
        }
        self.load_switch_n();
        let targets = self.targets(group);
        join_all(targets.iter().map(|b| self.poll_one(b))).await;
    }

    pub(super) fn formed_group_of<'a>(
        &'a self,
        inner: &SwitchInner,
        backend_name: &str,
    ) -> Option<(&'a SwitchGroup, u64)> {
        self.groups.iter().find_map(|g| {
            let n = *inner.formed.get(&g.name)?;
            g.contains(backend_name).then_some((g, n))
        })
    }

    pub(super) fn in_transition_or_group(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        inner.reserved.contains_key(backend_name)
            || self.formed_group_of(inner, backend_name).is_some()
            || self.unresolved(inner, backend_name)
    }

    /// Attempt a TP1 box must have seen. Group members and boxes in a transition are not fenced.
    pub(super) fn fence_floor(&self, inner: &SwitchInner, backend_name: &str) -> Option<u64> {
        if !self.grouped() {
            return Some(inner.floor());
        }
        if self.in_transition_or_group(inner, backend_name) {
            return None;
        }
        Some(inner.sent_n.get(backend_name).copied().unwrap_or(0))
    }

    pub(super) fn note_sent(&self, backend_name: &str, payload: Option<&Value>) {
        let Some(n) = payload.and_then(|p| p.get("n")).and_then(Value::as_u64) else {
            return;
        };
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let sent = inner.sent_n.entry(backend_name.to_string()).or_insert(0);
        *sent = (*sent).max(n);
    }

    fn reports_group(rep: &ModeReport, g: &SwitchGroup, n: u64, backend_name: &str) -> bool {
        rep.mode == format!("tp{}", g.size())
            && rep.group.as_deref() == Some(g.name.as_str())
            && rep.size == Some(g.size())
            && rep.n == n
            && rep.state == "formed"
            && rep.role == g.role_of(backend_name)
    }

    /// A group leader opens only on its committed attempt; any other box only as verified TP1.
    pub(super) fn member_open(&self, inner: &SwitchInner, b: &BackendSpec) -> bool {
        let Some(rep) = inner.reports.get(&b.name) else {
            return false;
        };
        let misses = inner.misses.get(&b.name).copied().unwrap_or(0);
        if misses >= self.tuning.miss_limit || rep.quarantined || !rep.admitting {
            return false;
        }
        match self.formed_group_of(inner, &b.name) {
            Some((g, n)) => g.leader() == b.name && Self::reports_group(rep, g, n, &b.name),
            None => {
                rep.mode == "tp1"
                    && OK_STATES.contains(&rep.state.as_str())
                    && rep.high_water >= inner.sent_n.get(&b.name).copied().unwrap_or(0)
            }
        }
    }

    /// Why `g` is not a complete group at attempt `n`, judged on its own members only.
    pub(super) fn group_fault(&self, inner: &SwitchInner, g: &SwitchGroup, n: u64) -> Option<String> {
        for name in &g.members {
            let box_name = self.box_name(name);
            let misses = inner.misses.get(name).copied().unwrap_or(0);
            let Some(rep) = inner.reports.get(name).filter(|_| misses < self.tuning.miss_limit) else {
                return Some(format!("mixed: {box_name} missing"));
            };
            if rep.quarantined {
                return Some(format!("mixed: {box_name} quarantined"));
            }
            if !Self::reports_group(rep, g, n, name) {
                return Some(format!(
                    "mixed: {box_name} reports {}/{} N={}",
                    rep.mode, rep.state, rep.n
                ));
            }
        }
        None
    }

    pub(super) fn form_payload(&self, g: &SwitchGroup, n: u64, rank: usize, deadline_ms: u64) -> Value {
        let boxes: Vec<String> = g.members.iter().map(|m| self.box_name(m)).collect();
        let links = self.rdma_topology.links();
        json!({
            "n": n,
            "group": g.name,
            "size": g.size(),
            "rank": rank,
            "coordinator": g.coordinator,
            "ibv_devices": group_device_matrix(&boxes, &links),
            "deadline_ms": deadline_ms,
        })
    }

    /// `layout_dir/tp<size>.floor_mib`, else the configured floor for that width.
    pub(super) fn width_floor_mib(&self, size: u32) -> Result<u64, String> {
        let configured = if size >= 4 {
            self.config.tp4_floor_mib
        } else {
            self.config.tp2_floor_mib
        };
        let fallback = if configured > 0 {
            configured
        } else {
            TP4_DEFAULT_FLOOR_MIB
        };
        Ok(read_width_floor_mib(&self.layout_dir, size)?.unwrap_or(fallback))
    }

    /// Prompt cap for a width. A missing or malformed file is no cap, which closes that width.
    fn width_cap(&self, size: u32) -> Option<usize> {
        read_width_max_prompt_tokens(&self.layout_dir, size).ok().flatten()
    }

    fn wake(&self) {
        if self.any_admitted_healthy() {
            self.admission.release_recovery();
        }
        self.admission.notify_all();
        self.member_wake.notify_waiters();
    }

    fn refresh_summary(&self, inner: &mut SwitchInner) {
        let widest = self
            .groups
            .iter()
            .filter(|g| inner.formed.contains_key(&g.name))
            .map(|g| g.size())
            .max();
        inner.mode = widest.map_or_else(|| "tp1".to_string(), |size| format!("tp{size}"));
        if let Some(n) = inner.formed.values().copied().max() {
            inner.n = n;
        }
        inner.since = unix_now_s();
        inner.generation = inner.generation.saturating_add(1);
    }

    /// Committed groups as `(name, attempt)`, in name order.
    pub fn formed_groups(&self) -> Vec<(String, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.formed.iter().map(|(name, n)| (name.clone(), *n)).collect()
    }

    fn formed_snapshot(&self) -> Vec<(SwitchGroup, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.groups
            .iter()
            .filter_map(|g| inner.formed.get(&g.name).map(|n| (g.clone(), *n)))
            .collect()
    }

    /// Leader whose cache a request homed on `home` would run against.
    pub fn candidate_leader(&self, home: Option<&str>) -> String {
        let Some(home) = home.filter(|_| self.grouped()) else {
            return self.leader_name.clone();
        };
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((g, _)) = self.formed_group_of(&inner, home) {
            return g.leader().to_string();
        }
        let desired = inner
            .desired
            .iter()
            .filter_map(|name| self.group(name))
            .find(|g| g.contains(home));
        let smallest = || {
            self.groups
                .iter()
                .filter(|g| g.contains(home))
                .min_by_key(|g| g.size())
        };
        desired
            .or_else(smallest)
            .map_or_else(|| self.leader_name.clone(), |g| g.leader().to_string())
    }

    /// Prompt cap for a request homed on `home`. `Err` when a formed group the request could
    /// reach has no valid cap: there is nothing to judge the prompt against.
    pub fn prompt_limit_for(&self, home: Option<&str>) -> Result<Option<usize>, &'static str> {
        if !self.grouped() {
            return Ok(self.prompt_limit());
        }
        let formed = self.formed_snapshot();
        let reachable: Vec<&SwitchGroup> = match home.and_then(|h| formed.iter().find(|(g, _)| g.contains(h))) {
            Some((g, _)) => vec![g],
            None => formed.iter().map(|(g, _)| g).collect(),
        };
        if reachable.is_empty() {
            return Ok(self.groups.iter().filter_map(|g| self.width_cap(g.size())).min());
        }
        let caps: Option<Vec<usize>> = reachable.iter().map(|g| self.width_cap(g.size())).collect();
        caps.map(|caps| caps.into_iter().min()).ok_or(PROMPT_CAP_MISSING)
    }

    /// Why a request homed on `home` must run as TP1. A formed group without a valid cap
    /// refuses even a fully cached prompt.
    pub fn prompt_reason_for(&self, home: Option<&str>, uncached_tokens: usize) -> Option<String> {
        match self.prompt_limit_for(home) {
            Ok(limit) => self.tp1_only_reason(uncached_tokens, limit),
            Err(missing) => Some(missing.to_string()),
        }
    }

    /// Leaders of formed groups that must not take this request. The group holding `home`
    /// is judged on the uncached estimate, every other group on the full prompt.
    pub fn barred_leaders(
        &self,
        home: Option<&str>,
        prompt_tokens: usize,
        uncached_tokens: usize,
        tp1_only: bool,
    ) -> Vec<String> {
        if !self.grouped() {
            if self.layout_mode_n().0 != "tp4" {
                return Vec::new();
            }
            let cold = if home.is_some_and(|h| self.spec(h).is_some()) {
                uncached_tokens
            } else {
                prompt_tokens
            };
            let barred = tp1_only || self.prompt_limit().is_some_and(|cap| cold > cap);
            return if barred {
                vec![self.leader_name.clone()]
            } else {
                Vec::new()
            };
        }
        let over_cap = |g: &SwitchGroup| {
            let cold = if home.is_some_and(|h| g.contains(h)) {
                uncached_tokens
            } else {
                prompt_tokens
            };
            tp1_only || self.width_cap(g.size()).is_none_or(|cap| cold > cap)
        };
        let formed = self.formed_snapshot();
        formed
            .iter()
            .filter(|(g, _)| over_cap(g))
            .map(|(g, _)| g.leader().to_string())
            .collect()
    }

    /// Wait until `home` can take the request. Only the members of a transition hold their traffic.
    pub async fn wait_admission_for(
        &self,
        home: Option<&str>,
        prompt_reason: Option<String>,
        mut cancel_rx: Option<oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        self.wait_admission_for_ref(home, prompt_reason, &mut cancel_rx)
            .await
    }

    /// Wait for admission and recompute `prompt_reason_for` if startup adoption resolves while
    /// waiting (e.g. a newly adopted group lacks a prompt cap and must release to TP1).
    pub async fn wait_admission_for_uncached(
        &self,
        home: Option<&str>,
        uncached_tokens: usize,
        tp1_only: Option<&str>,
        mut cancel_rx: Option<oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        let mut was_adopted = self.is_adopted();
        let mut prompt_reason = tp1_only
            .map(String::from)
            .or_else(|| self.prompt_reason_for(home, uncached_tokens));
        let mut total_ms: u64 = 0;
        loop {
            let waited = self
                .wait_admission_for_ref(home, prompt_reason.clone(), &mut cancel_rx)
                .await?;
            total_ms = total_ms.saturating_add(waited);
            if !self.grouped() || prompt_reason.is_some() || was_adopted {
                return Ok(total_ms);
            }
            was_adopted = self.is_adopted();
            match self.prompt_reason_for(home, uncached_tokens) {
                Some(reason) => prompt_reason = Some(reason),
                None => return Ok(total_ms),
            }
        }
    }

    async fn wait_admission_for_ref(
        &self,
        home: Option<&str>,
        prompt_reason: Option<String>,
        cancel_rx: &mut Option<oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        if !self.grouped() {
            return self.wait_admission(prompt_reason, cancel_rx.take()).await;
        }
        if client_gone(cancel_rx) {
            return Err("client_gone".to_string());
        }
        let prompt = prompt_reason.is_some();
        if prompt {
            self.stay_tp1();
        }
        if self.member_wait_budget(home, prompt).is_none() {
            return Ok(0);
        }
        let _counted = WaiterCount::new(&self.inner, prompt.then(|| home.map(String::from)));
        let arrival = Instant::now();
        loop {
            let waited_ms = arrival.elapsed().as_millis() as u64;
            let Some(budget_s) = self.member_wait_budget(home, prompt) else {
                return Ok(waited_ms);
            };
            let left_s = budget_s - arrival.elapsed().as_secs_f64();
            if left_s <= 0.0 {
                return if prompt {
                    Err("hold_timeout".to_string())
                } else {
                    Ok(waited_ms)
                };
            }
            tokio::select! {
                _ = self.member_wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs_f64(left_s.min(MEMBER_WAIT_POLL_S))) => {}
                _ = cancelled(cancel_rx) => return Err("client_gone".to_string()),
            }
        }
    }

    /// A home that takes the request as plain TP1, so sticky routing lands it there.
    fn home_serves_tp1(&self, home: &str) -> bool {
        self.admits(home) && !self.host.is_backend_down(home)
    }

    /// True while a TP1-only request has no safe box: its home is in a group, or the home
    /// cannot serve and the router could send it to another group's leader.
    fn prompt_must_wait(&self, home: Option<&str>) -> bool {
        let (any_formed, home_grouped) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (
                !inner.formed.is_empty(),
                home.is_some_and(|h| self.formed_group_of(&inner, h).is_some()),
            )
        };
        any_formed && (home_grouped || !home.is_some_and(|h| self.home_serves_tp1(h)))
    }

    /// Groups the waiting TP1-only requests need released: the home's group, or every group
    /// when a request has no home that can serve it.
    fn prompt_scope(&self) -> PromptScope {
        let (waiting, grouped): (Vec<Option<String>>, Vec<bool>) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner
                .prompt_homes
                .iter()
                .map(|home| {
                    let grouped = home.as_deref().is_some_and(|h| self.formed_group_of(&inner, h).is_some());
                    (home.clone(), grouped)
                })
                .unzip()
        };
        let mut scope = PromptScope {
            everyone: self.admission.active_prompt_reason().is_some(),
            homes: Vec::new(),
        };
        for (home, grouped) in waiting.into_iter().zip(grouped) {
            let usable = home.as_deref().is_some_and(|h| {
                !self.host.is_backend_down(h) && (grouped || self.admits(h))
            });
            match home.filter(|_| usable) {
                Some(home) => scope.homes.push(home),
                None => scope.everyone = true,
            }
        }
        scope
    }

    /// Seconds a request may keep waiting, or `None` when nothing holds it. Only a drain the
    /// request itself waits on earns the long drain budget.
    pub(super) fn member_wait_budget(&self, home: Option<&str>, prompt: bool) -> Option<f64> {
        let (home_held, waits_on_drain, any_reserved, adopting) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let draining = |name: &String| inner.reserved.get(name).is_some_and(|r| r.draining_since.is_some());
            let home_res = home.and_then(|h| inner.reserved.get(h));
            let home_held = home_res.is_some_and(|r| r.draining_since.is_none() || r.for_form);
            let waits_on_drain = match home.and_then(|h| self.formed_group_of(&inner, h)) {
                _ if home_res.is_some_and(|r| r.draining_since.is_some()) => true,
                _ if home_held => false,
                Some((g, _)) => g.members.iter().any(draining),
                None => inner.reserved.keys().any(draining),
            };
            let home_unresolved = home.is_some_and(|h| self.unresolved(&inner, h));
            let none_open = !self
                .backends
                .iter()
                .any(|b| self.mode_open_locked(&inner, &b.name));
            let adopting = !inner.adopted && (home_unresolved || none_open);
            (home_held, waits_on_drain, !inner.reserved.is_empty(), adopting)
        };
        let held = home_held || adopting || (prompt && self.prompt_must_wait(home));
        let stranded = any_reserved && !self.backends.iter().any(|b| self.admits(&b.name));
        if !held && !stranded {
            return None;
        }
        Some(if waits_on_drain {
            self.admission.down_drain_wait_s()
        } else {
            self.config.hold_max_s
        })
    }

    /// Tear `group` down, but only for the caller that still owns its attempt `n`.
    pub async fn fall_group_owned(&self, group: &str, n: u64, reason: &str) -> bool {
        let _guard = self.tick_lock.lock().await;
        match self.group(group) {
            Some(g) => self.fall_group(g, n, reason).await,
            None => false,
        }
    }

    async fn fall_group(&self, g: &SwitchGroup, n: u64, reason: &str) -> bool {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.formed.get(&g.name) != Some(&n) {
                return false;
            }
            inner.formed.remove(&g.name);
            inner.new_tenure(&g.members);
            inner.reserved.retain(|_, r| r.group != g.name);
            inner.recovery_needed.extend(g.members.iter().cloned());
            inner.mixed_falls = inner.mixed_falls.saturating_add(1);
            self.refresh_summary(&mut inner);
        }
        self.host.invalidate_prompt_credits(&g.members);
        self.fail_group(g, reason);
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "switch_failed",
            "level": "warn",
            "N": n,
            "group": g.name,
            "reason": reason,
        }));
        self.abort_boxes(&self.targets(Some(g)), n, false).await;
        self.poll_targets(Some(g)).await;
        self.wake();
        true
    }

    /// Count a failure and back off every group that shares a member with `g`.
    fn fail_group(&self, g: &SwitchGroup, reason: &str) {
        self.count_group_failure(g, reason, true);
    }

    /// Count one failure against every group that shares a member with `g`, and pin off the
    /// ones that reach the limit. Groups on other boxes keep switching.
    fn count_group_failure(&self, g: &SwitchGroup, reason: &str, back_off: bool) {
        let now = (self.clock)();
        let retry_at = now + self.config.backoff_s;
        let tripped: Vec<String> = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.failed_count = inner.failed_count.saturating_add(1);
            let mut tripped = Vec::new();
            for other in self.groups.iter().filter(|other| other.overlaps(g)) {
                let seen = inner.group_failures.entry(other.name.clone()).or_default();
                seen.retain(|&t| now - t <= self.tuning.pin_window_s);
                seen.push(now);
                if seen.len() >= self.tuning.pin_fails {
                    tripped.push(other.name.clone());
                }
                if back_off {
                    inner.group_backoff.insert(other.name.clone(), retry_at);
                }
            }
            tripped
        };
        for name in tripped {
            self.pin_group(&name, reason);
        }
    }

    fn group_pin_path(&self, group: &str) -> std::path::PathBuf {
        self.path(&format!("switch.pinned.{group}"))
    }

    /// Pin `group` off until an operator removes `switch.pinned.<group>`.
    fn pin_group(&self, group: &str, reason: &str) {
        let why = format!(
            "{} failures in {} s: {reason}",
            self.tuning.pin_fails, self.tuning.pin_window_s as u64
        );
        let pin = json!({"since": unix_now_s(), "group": group, "reason": why});
        let written = write_atomic_with_mode(&self.group_pin_path(group), &pin.to_string(), 0o600);
        if written.is_err() {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.unwritten_group_pins.insert(group.to_string());
        }
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "switch_group_pinned",
            "level": "error",
            "group": group,
            "reason": why,
            "persisted": written.is_ok(),
        }));
    }

    fn group_pinned(&self, inner: &SwitchInner, group: &str) -> bool {
        inner.unwritten_group_pins.contains(group) || self.group_pin_path(group).exists()
    }

    /// Forget the failures of a group whose pin file an operator removed.
    fn sync_group_pins(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cleared: Vec<String> = inner
            .group_failures
            .iter()
            .filter(|(name, seen)| seen.len() >= self.tuning.pin_fails && !self.group_pinned(&inner, name))
            .map(|(name, _)| name.clone())
            .collect();
        for name in cleared {
            inner.group_failures.remove(&name);
            inner.group_backoff.remove(&name);
        }
    }

    /// True when cache may move in or out of `backend_name`: its current poll reports plain
    /// TP1, and it is neither held for a transition nor a member of a formed group.
    /// A box that only routes through the legacy fallback is not verified and takes no transfer.
    pub fn transfer_open(&self, backend_name: &str) -> bool {
        if !self.grouped() {
            return true;
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.member_ready_allowing(&inner, backend_name, |_| false)
    }

    /// Like `transfer_open`, but also permits `MoveKind::Preimport` onto/from a box held in a
    /// settled `for_form` reservation (`draining_since == None`) ahead of same-tick formation.
    pub fn preimport_open(&self, backend_name: &str) -> bool {
        if !self.grouped() {
            return true;
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.member_ready_allowing(&inner, backend_name, |r| {
            r.for_form && r.draining_since.is_none()
        })
    }

    /// Notify the controller that `backend_name` stopped making progress (`ProgressWatchdog`).
    /// `scope` is what the caller saw the stall take down, read before it waited on anything.
    /// Returns false when the layout changed while the report waited, so the evidence is stale.
    /// `on_owned` runs once the stall is known to belong to the layout that still stands, before
    /// anything is torn down: the caller's own side effects go there.
    pub async fn member_stalled_async(
        &self,
        backend_name: &str,
        scope: StallScope,
        reason: &str,
        on_owned: impl FnOnce() + Send,
    ) -> bool {
        match scope {
            StallScope::Leader => {
                on_owned();
                self.leader_stalled_async(reason).await;
                true
            }
            StallScope::Group { name, n } => self.group_stalled(backend_name, &name, n, reason, on_owned).await,
            StallScope::Member { tenure } => self.member_stalled(backend_name, tenure, on_owned).await,
        }
    }

    /// A stall seen on a box that leads nothing. No transition runs while the tick lock is
    /// held, so `on_owned` acts on the role the stall was seen in, or not at all.
    async fn member_stalled(&self, backend_name: &str, tenure: u64, on_owned: impl FnOnce() + Send) -> bool {
        let _guard = self.tick_lock.lock().await;
        if self.tenure_of(backend_name) != tenure {
            return false;
        }
        on_owned();
        true
    }

    fn tenure_of(&self, backend_name: &str) -> u64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.tenure.get(backend_name).copied().unwrap_or(0)
    }

    /// Restart the stalled leader and tear its group down, but only while the group still
    /// stands at the attempt the stall was observed on.
    pub(super) async fn group_stalled(
        &self,
        backend_name: &str,
        group: &str,
        n: u64,
        reason: &str,
        on_owned: impl FnOnce() + Send,
    ) -> bool {
        let _guard = self.tick_lock.lock().await;
        let Some(g) = self.group(group).filter(|g| g.leader() == backend_name) else {
            return false;
        };
        let owned = self.inner.lock().unwrap_or_else(|e| e.into_inner()).formed.get(group) == Some(&n);
        if !owned {
            return false;
        }
        on_owned();
        if let Some(leader) = self.spec(backend_name) {
            self.order_restart(leader, &format!("leader_stall: {reason}"), n);
        }
        self.fall_group(g, n, &format!("mixed: leader stall: {reason}")).await
    }

    /// What a stall of `backend_name` belongs to right now. `None` only in 2-state mode, for a
    /// box that is not the leader.
    pub fn stall_scope(&self, backend_name: &str) -> Option<StallScope> {
        if !self.grouped() {
            return (backend_name == self.leader_name).then_some(StallScope::Leader);
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let led = self
            .formed_group_of(&inner, backend_name)
            .filter(|(g, _)| g.leader() == backend_name)
            .map(|(g, n)| StallScope::Group {
                name: g.name.clone(),
                n,
            });
        let tenure = inner.tenure.get(backend_name).copied().unwrap_or(0);
        Some(led.unwrap_or(StallScope::Member { tenure }))
    }

    /// `group_fault`, judged only on reports from each member's latest poll.
    pub(super) fn fresh_group_fault(&self, inner: &SwitchInner, g: &SwitchGroup, n: u64) -> Option<String> {
        let unpolled = g
            .members
            .iter()
            .find(|m| !inner.last_poll_ok.get(*m).copied().unwrap_or(false));
        match unpolled {
            Some(name) => Some(format!("mixed: {} unpolled", self.box_name(name))),
            None => self.group_fault(inner, g, n),
        }
    }

    /// A box the router has not placed since it started: it may still belong to a group
    /// that is waiting on another member's first report.
    fn unresolved(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        !inner.adopted && !inner.resolved.contains(backend_name)
    }

    /// Where `g` stands for a router that just started, judged on its own members only.
    fn adoption_of(&self, inner: &SwitchInner, g: &SwitchGroup, any_formed: bool) -> Adoption {
        if g.members.iter().any(|m| inner.resolved.contains(m)) {
            return Adoption::Never;
        }
        let polled = |m: &String| inner.last_poll_ok.get(m).copied().unwrap_or(false);
        if g.members.iter().all(polled) {
            let n = inner.reports.get(g.leader()).map_or(0, |r| r.n);
            return match self.group_fault(inner, g, n) {
                None => Adoption::Ready(n),
                Some(_) => Adoption::Never,
            };
        }
        let claims = |m: &String| {
            inner
                .reports
                .get(m)
                .is_some_and(|r| r.mode != "tp1" && r.group.as_deref() == Some(g.name.as_str()))
        };
        let gone = |m: &String| {
            inner.misses.get(m).copied().unwrap_or(0) >= self.tuning.miss_limit
                || (!any_formed && inner.supported.get(m).copied().flatten() == Some(false))
        };
        let still_possible = g.members.iter().all(|m| if polled(m) { claims(m) } else { !gone(m) });
        if still_possible {
            Adoption::Waiting
        } else {
            Adoption::Never
        }
    }

    /// Adopt each group as soon as all of its own members report it on a current poll, each
    /// at its own attempt. A box stays unresolved only while a group it could belong to is
    /// still waiting on another member, so an unreachable box delays nobody else.
    pub(super) fn adopt_groups(&self) {
        let (adopted, changed) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.adopted {
                return;
            }
            let prev_resolved = inner.resolved.len();
            let any_formed = inner.reports.values().any(|r| r.mode != "tp1");
            let mut found = Vec::new();
            let mut waiting: HashSet<&str> = HashSet::new();
            for g in &self.groups {
                match self.adoption_of(&inner, g, any_formed) {
                    Adoption::Ready(n) => found.push((g.name.clone(), g.size(), n)),
                    Adoption::Waiting => waiting.extend(g.members.iter().map(String::as_str)),
                    Adoption::Never => {}
                }
            }
            for (name, _, n) in &found {
                inner.formed.insert(name.clone(), *n);
                if let Some(g) = self.group(name) {
                    inner.new_tenure(&g.members);
                }
            }
            let placed = self
                .backends
                .iter()
                .filter(|b| !waiting.contains(b.name.as_str()))
                .map(|b| b.name.clone());
            inner.resolved.extend(placed);
            inner.adopted = inner.resolved.len() >= self.backends.len();
            if !found.is_empty() {
                self.refresh_summary(&mut inner);
            }
            let changed = !found.is_empty()
                || inner.resolved.len() != prev_resolved
                || inner.adopted;
            (found, changed)
        };
        if changed {
            self.wake();
        }
        for (group, size, n) in adopted {
            self.host.log_event(json!({
                "ts": unix_now_s(),
                "event": "layout_adopted",
                "mode": format!("tp{size}"),
                "group": group,
                "N": n,
            }));
        }
    }

    /// One tick of the 3-state layout, after `poll_all`:
    /// `adopt -> per-group fault -> chase -> fence -> policy`.
    pub(super) async fn tick_groups(&self) {
        self.adopt_groups();
        for (g, n) in self.formed_snapshot() {
            let fault = {
                let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                self.group_fault(&inner, &g, n)
            };
            if let Some(reason) = fault {
                self.fall_group(&g, n, &reason).await;
            }
        }
        self.chase().await;
        self.fence().await;
        self.policy_groups().await;
    }

    fn parked(&self, backend_name: &str, borrows: &HashSet<String>) -> bool {
        self.host.is_borrowed_or_drained(backend_name)
            || self.path(&format!("drain.{backend_name}")).exists()
            || borrows.contains(backend_name)
    }

    fn member_healthy(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        inner.supported.get(backend_name).copied().flatten() == Some(true)
            && inner.misses.get(backend_name).copied().unwrap_or(0) < self.tuning.miss_limit
            && inner.reports.get(backend_name).is_some_and(|r| !r.quarantined)
    }

    /// Groups the demand table wants now: the widest healthy, disjoint groups live concurrency allows.
    fn demand_target(&self, borrows: &HashSet<String>) -> Vec<String> {
        self.demand_plan_with_epoch(borrows).0
    }

    fn live_concurrency_locked(inner: &SwitchInner, active_generations: u64) -> u64 {
        active_generations
            .saturating_add(inner.member_waiters as u64)
            .saturating_add(inner.prompt_homes.len() as u64)
    }

    /// The demand target, each group demand would pick that cannot form on its members'
    /// latest reports, and the `manual_epoch` observed atomically with `manual_width`.
    fn demand_plan_with_epoch(&self, borrows: &HashSet<String>) -> (Vec<String>, Vec<Unfit>, u64) {
        let active_generations = self.host.active_generations();
        let now = (self.clock)();
        let mut unfit: Vec<Unfit> = Vec::new();
        let (mut eligible, plan_epoch): (Vec<&SwitchGroup>, u64) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.demand_step_down.is_some_and(|(_, until)| now >= until) {
                inner.demand_step_down = None;
            }
            let live_concurrency = Self::live_concurrency_locked(&inner, active_generations);
            let base_widest = widest_for(live_concurrency);
            let effective_widest = match inner.demand_step_down {
                Some((cap, until)) if now < until => base_widest.min(cap),
                _ => base_widest,
            };
            let widest = inner.manual_width.unwrap_or(effective_widest);
            let epoch = inner.manual_epoch;
            let healthy = self
                .groups
                .iter()
                .filter(|g| g.size() <= widest)
                .filter(|g| !self.group_pinned(&inner, &g.name))
                .filter(|g| g.members.iter().all(|m| self.member_healthy(&inner, m)));
            let mut fit = Vec::new();
            for g in healthy {
                let verdict = if inner.formed.contains_key(&g.name) {
                    Ok(())
                } else {
                    self.fit_to_form(&inner, Some(g), false)
                };
                match verdict {
                    Ok(()) => fit.push(g),
                    Err((reason, extra)) => unfit.push((g.clone(), reason, extra)),
                }
            }
            (fit, epoch)
        };
        eligible.retain(|g| {
            self.width_cap(g.size()).is_some()
                && !self.targets(Some(g)).iter().any(|b| self.box_blocked(b, borrows))
        });
        eligible.sort_by(|a, b| b.size().cmp(&a.size()).then_with(|| a.name.cmp(&b.name)));
        let mut picked: Vec<&SwitchGroup> = Vec::new();
        for g in eligible {
            if !picked.iter().any(|p| p.overlaps(g)) {
                picked.push(g);
            }
        }
        let mut names: Vec<String> = picked.iter().map(|g| g.name.clone()).collect();
        names.sort();
        (names, unfit, plan_epoch)
    }

    /// Log each unfit group once per backoff window, as a skipped formation.
    fn report_unfit(&self, unfit: Vec<Unfit>) {
        let now = (self.clock)();
        for (g, reason, extra) in unfit {
            let backing_off = {
                let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                now < inner.group_backoff.get(&g.name).copied().unwrap_or(0.0)
            };
            if !backing_off {
                self.skip_form(&g, &reason, extra);
            }
        }
    }

    /// Safety and operator reasons that release a group without waiting for the hold.
    fn forced_release(
        &self,
        g: &SwitchGroup,
        switch_on: bool,
        prompt: bool,
        borrows: &HashSet<String>,
    ) -> Option<&'static str> {
        if !switch_on {
            return Some("switch.on removed");
        }
        if prompt {
            return Some("prompt");
        }
        if g.members.iter().any(|m| self.parked(m, borrows)) {
            return Some("borrow");
        }
        if self.width_cap(g.size()).is_none() {
            return Some("cap");
        }
        None
    }

    /// True if releasing formed group `g` to step up into a strictly wider overlapping target
    /// group `wider` can actually proceed without stranding the cluster in a narrower layout.
    /// In auto mode (`!manual`), every sibling group and plain member of `wider` must already be
    /// idle; in manual mode (`manual`), formed subgroups may enter coordinated `down_drain` against
    /// `wider.members` once `wider` has no non-member blockers and all plain members are ready.
    fn wider_target_ready_for_step_up(
        &self,
        g: &SwitchGroup,
        target: &[String],
        borrows: &HashSet<String>,
        manual: bool,
    ) -> bool {
        let Some(wider) = target
            .iter()
            .filter_map(|name| self.group(name))
            .find(|tg| tg.size() > g.size() && tg.overlaps(g))
        else {
            return true;
        };
        let facts = self.group_facts(wider, borrows);
        let now = (self.clock)();
        let (sibling_groups, backed_off_subgroups, plain_members) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if self.non_member_blocker_with(&inner, wider, &facts).is_some() {
                return false;
            }
            let mut sibling_groups: Vec<Vec<String>> = Vec::new();
            let mut backed_off_subgroups: Vec<Vec<String>> = Vec::new();
            let mut seen_groups: HashSet<String> = HashSet::new();
            let mut plain_members: Vec<String> = Vec::new();
            for m in &wider.members {
                if let Some((og, _)) = self.formed_group_of(&inner, m) {
                    let poll_ok = inner.supported.get(m).copied().flatten() == Some(true)
                        && inner.last_poll_ok.get(m).copied().unwrap_or(false)
                        && !self.unresolved(&inner, m);
                    if !poll_ok {
                        return false;
                    }
                    if seen_groups.insert(og.name.clone()) {
                        if og.name != g.name {
                            sibling_groups.push(og.members.clone());
                        }
                        let retry_at = inner
                            .release_retry_at
                            .get(&og.name)
                            .copied()
                            .unwrap_or(0.0);
                        if now < retry_at {
                            backed_off_subgroups.push(og.members.clone());
                        }
                    }
                    continue;
                }
                let ready = self.member_ready_allowing(&inner, m, |r| {
                    r.for_form && r.group == wider.name
                });
                if !ready {
                    return false;
                }
                plain_members.push(m.clone());
            }
            (sibling_groups, backed_off_subgroups, plain_members)
        };
        for members in &backed_off_subgroups {
            if self.host.inflight_of(members) > 0 {
                return false;
            }
        }
        if manual {
            return true;
        }
        // Auto mode never drains a sibling group or plain box to step up: every other member of
        // `wider` must already be idle before dissolving `g`.
        for members in &sibling_groups {
            if self.host.inflight_of(members) > 0 {
                return false;
            }
        }
        if !plain_members.is_empty() && self.host.inflight_of(&plain_members) > 0 {
            return false;
        }
        true
    }

    fn log_policy_state(&self, target: &[String], due: bool, borrows: &HashSet<String>) {
        let active_generations = self.host.active_generations();
        let active_sessions = self.host.active_sessions();
        let mut inflight = serde_json::Map::new();
        for b in &self.backends {
            inflight.insert(
                b.name.clone(),
                json!(self.host.inflight_of(std::slice::from_ref(&b.name))),
            );
        }
        let facts: Vec<GroupFacts> = self
            .groups
            .iter()
            .map(|g| self.group_facts(g, borrows))
            .collect();
        let event = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let formed: Vec<String> = inner.formed.keys().cloned().collect();
            let mut blockers = BTreeMap::new();
            for (g, gf) in self.groups.iter().zip(&facts) {
                if target.contains(&g.name) && !inner.formed.contains_key(&g.name) {
                    if let Some(b) = self.blocker_with_handoff(&inner, g, gf, &[]) {
                        blockers.insert(g.name.clone(), b);
                    }
                }
            }
            let manual_mode = Self::manual_mode_label(inner.manual_width);
            let live_concurrency = Self::live_concurrency_locked(&inner, active_generations);
            let sig = format!(
                "{manual_mode}|{formed:?}|{target:?}|{due}|{blockers:?}"
            );
            if inner.last_policy_sig.as_deref() == Some(sig.as_str()) {
                return;
            }
            inner.last_policy_sig = Some(sig);
            json!({
                "ts": unix_now_s(),
                "event": "policy_state",
                "manual_mode": manual_mode,
                "live_concurrency": live_concurrency,
                "active_generations": active_generations,
                "member_waiters": inner.member_waiters,
                "prompt_waiters": inner.prompt_homes.len(),
                "active_sessions": active_sessions,
                "formed": formed,
                "desired": target,
                "due": due,
                "blockers": blockers,
                "inflight": inflight,
            })
        };
        self.host.log_event(event);
    }

    async fn policy_groups(&self) {
        self.sync_pin_state();
        self.sync_group_pins();
        let switch_on = self.switch_on();
        let borrows = read_all_borrows(&self.layout_dir);
        let (target, unfit, plan_epoch) = self.demand_plan_with_epoch(&borrows);
        self.report_unfit(unfit);
        let target_width = target
            .iter()
            .filter_map(|name| self.group(name).map(|g| g.size()))
            .max()
            .unwrap_or(0);
        let now = (self.clock)();
        let (due, counter_ok, release_reason, manual_active) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.applied_manual_epoch != plan_epoch {
                inner.applied_manual_epoch = plan_epoch;
                inner.desired = target.clone();
                inner.desired_due_at = Some(now);
            } else if inner.desired != target {
                let escalating_step_down = inner
                    .demand_step_down
                    .is_some_and(|(cap, until)| now < until && target_width <= cap);
                inner.desired = target.clone();
                inner.desired_due_at = Some(if escalating_step_down {
                    now
                } else {
                    now + self.config.hold_s
                });
            }
            let due_at = *inner
                .desired_due_at
                .get_or_insert(now + self.config.hold_s);
            let manual = inner.manual_width.is_some();
            let reason = if manual { "manual" } else { "demand" };
            (now >= due_at, inner.switch_n.is_some(), reason, manual)
        };
        let prompt = self.prompt_scope();

        let mut releases: Vec<(SwitchGroup, u64, &'static str)> = Vec::new();
        for (g, n) in self.formed_snapshot() {
            let forced = self.forced_release(&g, switch_on, prompt.holds(&g), &borrows);
            let demand = (due
                && counter_ok
                && !target.contains(&g.name)
                && self.wider_target_ready_for_step_up(&g, &target, &borrows, manual_active))
            .then_some(release_reason);
            if let Some(reason) = forced.or(demand) {
                releases.push((g, n, reason));
            }
        }
        if releases
            .iter()
            .any(|(g, _, reason)| *reason == "demand" && target_width < g.size())
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.manual_width.is_none() {
                let until = now + self.config.down_drain_s + self.config.hold_s;
                inner.demand_step_down = Some(match inner.demand_step_down {
                    Some((prev, prev_until)) if now < prev_until => (prev.min(target_width), until.max(prev_until)),
                    _ => (target_width, until),
                });
            }
        }
        let wanted_form_drains: HashSet<String> = if due && manual_active {
            target.iter().cloned().collect()
        } else {
            HashSet::new()
        };
        self.cancel_unwanted_drains(&releases, &wanted_form_drains);

        let mut held_legs: Vec<(&SwitchGroup, HoldBudget)> = Vec::new();
        let mut handoff_holds: Vec<HeldMembers<'_>> = Vec::new();
        let mut pre_held_releases: HashMap<String, HeldMembers<'_>> = HashMap::new();
        if due {
            self.pre_hold_wider_step_ups(
                &target,
                &releases,
                plan_epoch,
                &mut pre_held_releases,
                &mut handoff_holds,
            );
        }
        for (g, n, reason) in &releases {
            let expected_epoch = (*reason == "demand" || *reason == "manual").then_some(plan_epoch);
            let keep_held = due
                && target
                    .iter()
                    .any(|name| self.group(name).is_some_and(|tg| tg.overlaps(g)));
            let wait_idle: &[String] = if *reason == "manual" && due {
                target
                    .iter()
                    .filter_map(|name| self.group(name))
                    .find(|tg| tg.size() > g.size() && tg.overlaps(g))
                    .map_or(&g.members, |w| &w.members)
            } else {
                &g.members
            };
            let budget = self.hold_budget();
            let opts = ReleaseOpts {
                expected_epoch,
                keep_held,
                wait_idle,
                pre_held: pre_held_releases.remove(&g.name),
            };
            let (outcome, maybe_held) = self
                .release_group_for(g, *n, reason, &budget, opts)
                .await;
            if outcome != "superseded:manual" {
                held_legs.push((g, budget));
            }
            if let Some(held) = maybe_held {
                handoff_holds.push(held);
            }
        }
        drop(pre_held_releases);
        if !due {
            self.log_policy_state(&target, due, &borrows);
            return;
        }
        for name in &target {
            if self
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .manual_epoch
                != plan_epoch
            {
                return;
            }
            let Some(g) = self.group(name) else {
                continue;
            };
            // In manual mode, advance or initiate a formation drain if the target group is busy
            // (so clicking TP2/TP4 forms as soon as the current generation finishes).
            let mut active_handoffs: Vec<(String, u64)> = handoff_holds
                .iter()
                .map(|h| (h.group.clone(), h.n))
                .collect();
            let mut form_drain_hold: Option<HeldMembers<'_>> = None;
            if manual_active {
                match self.poll_or_start_form_drain(g, &borrows, plan_epoch, &active_handoffs) {
                    FormDrainState::Ready(held) => {
                        form_drain_hold = Some(held);
                    }
                    FormDrainState::Draining => continue,
                    FormDrainState::NotNeeded => {}
                }
            }
            if let Some(ref h) = form_drain_hold {
                active_handoffs.push((h.group.clone(), h.n));
            }
            if self.form_blocker_with_handoff(g, &active_handoffs).is_some() {
                continue;
            }
            let shared = held_legs
                .iter()
                .filter(|(released, _)| released.overlaps(g))
                .map(|(_, budget)| *budget)
                .min_by_key(HoldBudget::work_until);
            self.run_form_for(g, shared, Some(plan_epoch), &active_handoffs, release_reason)
                .await;
            drop(form_drain_hold);
        }
        drop(handoff_holds);
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.demand_step_down.is_some() {
                let settled = inner.formed.len() == target.len()
                    && target.iter().all(|name| inner.formed.contains_key(name));
                if settled {
                    inner.demand_step_down = None;
                    inner.desired = target.clone();
                    inner.desired_due_at = Some((self.clock)() + self.config.hold_s);
                }
            }
        }
        self.log_policy_state(&target, due, &borrows);
    }

    /// Atomically reserve all members of any wider step-up target (`wider.members`) under a single
    /// lock BEFORE awaiting the first subgroup release HTTP call, so sibling subgroups and plain
    /// boxes cannot accept new traffic during the `.await` window.
    fn pre_hold_wider_step_ups<'a>(
        &'a self,
        target: &[String],
        releases: &[(SwitchGroup, u64, &'static str)],
        plan_epoch: u64,
        pre_held_releases: &mut HashMap<String, HeldMembers<'a>>,
        handoff_holds: &mut Vec<HeldMembers<'a>>,
    ) {
        let now_hold = (self.clock)();
        for name in target {
            let Some(wider) = self.group(name) else {
                continue;
            };
            let overlapping: Vec<(SwitchGroup, u64, &'static str)> = releases
                .iter()
                .filter(|(g, _, reason)| {
                    (*reason == "demand" || *reason == "manual")
                        && wider.size() > g.size()
                        && wider.overlaps(g)
                })
                .cloned()
                .collect();
            if overlapping.is_empty() || self.host.inflight_of(&wider.members) > 0 {
                continue;
            }
            let (plain, mut group_holds, mut plain_hold, ended_drains) = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if inner.manual_epoch != plan_epoch {
                    return;
                }
                let plain: Vec<String> = wider
                    .members
                    .iter()
                    .filter(|m| self.formed_group_of(&inner, m).is_none())
                    .cloned()
                    .collect();
                let all_reservable = wider.members.iter().all(|m| {
                    inner.reserved.get(m).is_none_or(|r| {
                        (r.for_form && r.group == wider.name)
                            || overlapping
                                .iter()
                                .any(|(og, on, _)| r.group == og.name && r.n == *on)
                    })
                });
                if !all_reservable {
                    continue;
                }
                let mut ended_drains: Vec<(&'static str, String, &'static str, f64)> = Vec::new();
                let mut group_holds: Vec<(String, HeldMembers<'a>)> = Vec::new();
                for (og, on, oreason) in &overlapping {
                    let restore: Vec<(String, Reservation)> = og
                        .members
                        .iter()
                        .filter_map(|m| inner.reserved.get(m).cloned().map(|r| (m.clone(), r)))
                        .collect();
                    if let Some(since) = inner
                        .reserved
                        .get(og.leader())
                        .filter(|r| r.group == og.name && r.n == *on)
                        .and_then(|r| r.draining_since)
                    {
                        ended_drains.push(("down_drain", og.name.clone(), *oreason, since));
                    }
                    Self::insert_reservation(&mut inner, &og.name, &og.members, *on, None, false);
                    group_holds.push((
                        og.name.clone(),
                        HeldMembers {
                            ctl: self,
                            group: og.name.clone(),
                            n: *on,
                            restore,
                        },
                    ));
                }
                let plain_hold = if !plain.is_empty() {
                    let restore: Vec<(String, Reservation)> = plain
                        .iter()
                        .filter_map(|m| inner.reserved.get(m).cloned().map(|r| (m.clone(), r)))
                        .collect();
                    if let Some(since) = plain
                        .iter()
                        .filter_map(|m| inner.reserved.get(m))
                        .find(|r| r.for_form && r.group == wider.name)
                        .and_then(|r| r.draining_since)
                    {
                        ended_drains.push(("form_drain", wider.name.clone(), "manual", since));
                    }
                    for member in &plain {
                        inner.reserved.insert(
                            member.clone(),
                            Reservation {
                                group: wider.name.clone(),
                                n: PREHOLD_PLAIN_N,
                                draining_since: None,
                                for_form: true,
                            },
                        );
                    }
                    Some(HeldMembers {
                        ctl: self,
                        group: wider.name.clone(),
                        n: PREHOLD_PLAIN_N,
                        restore,
                    })
                } else {
                    None
                };
                (plain, group_holds, plain_hold, ended_drains)
            };
            // Race-free re-check: if any request entered while we took the lock, dropping the holds
            // automatically restores any prior draining reservations via `HeldMembers::restore`.
            if self.host.inflight_of(&wider.members) > 0 {
                drop(plain_hold);
                drop(group_holds);
                continue;
            }
            for (_, h) in &mut group_holds {
                h.commit();
            }
            if let Some(ref mut ph) = plain_hold {
                ph.commit();
            }
            for (ev, grp, rsn, since) in ended_drains {
                self.log_drain(
                    ev,
                    &grp,
                    "end",
                    Some("idle"),
                    Some(rsn),
                    Some(round_ms(now_hold - since)),
                );
            }
            if let Some(ph) = plain_hold {
                handoff_holds.push(ph);
            }
            let _ = plain;
            for (gn, h) in group_holds {
                pre_held_releases.insert(gn, h);
            }
        }
    }

    /// Time set aside inside every hold for a rollback: the abort and the poll that confirms it.
    fn cleanup_reserve(&self) -> Duration {
        self.abort_timeout() + POLL_TIMEOUT
    }

    /// A hold that starts now. A formation that follows a release of the same members in one
    /// tick works to the release's budget, so the two legs share one request hold.
    fn hold_budget(&self) -> HoldBudget {
        const MAX_HOLD_BUDGET_S: f64 = 86_400.0 * 365.0;
        let hold = if self.config.hold_max_s.is_finite() && self.config.hold_max_s > 0.0 {
            Duration::from_secs_f64(self.config.hold_max_s.min(MAX_HOLD_BUDGET_S))
        } else {
            Duration::ZERO
        };
        HoldBudget::starting_now(hold, self.cleanup_reserve())
    }

    /// False when the configured hold cannot contain one drain, one formation and its rollback.
    fn hold_fits_a_formation(&self) -> bool {
        let least = DRAIN_RESPONSE_MARGIN + self.formation_need() + self.cleanup_reserve();
        self.config.hold_max_s > least.as_secs_f64()
    }

    fn defer_form(&self, g: &SwitchGroup) {
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "switch_deferred",
            "group": g.name,
            "reason": "budget",
        }));
    }

    fn group_facts(&self, g: &SwitchGroup, borrows: &HashSet<String>) -> GroupFacts {
        GroupFacts {
            cap_ok: self.width_cap(g.size()).is_some(),
            blocked: self.targets(Some(g)).iter().any(|b| self.box_blocked(b, borrows)),
            busy: self.host.inflight_of(&g.members) > 0,
            prompt: self.prompt_scope().holds(g),
        }
    }

    fn is_handoff_owned(r: &Reservation, handoffs: &[(String, u64)]) -> bool {
        r.draining_since.is_none() && handoffs.iter().any(|(grp, n)| r.group == *grp && r.n == *n)
    }

    fn member_ready_allowing(
        &self,
        inner: &SwitchInner,
        backend_name: &str,
        allow_reserved: impl FnOnce(&Reservation) -> bool,
    ) -> bool {
        let Some(b) = self.spec(backend_name) else {
            return false;
        };
        let blocked = inner
            .reserved
            .get(backend_name)
            .is_some_and(|r| !allow_reserved(r))
            || self.formed_group_of(inner, backend_name).is_some()
            || self.unresolved(inner, backend_name);
        inner.supported.get(backend_name).copied().flatten() == Some(true)
            && inner.last_poll_ok.get(backend_name).copied().unwrap_or(false)
            && !blocked
            && self.member_open(inner, b)
    }

    fn non_member_blocker_with(
        &self,
        inner: &SwitchInner,
        g: &SwitchGroup,
        facts: &GroupFacts,
    ) -> Option<&'static str> {
        if facts.prompt {
            return Some("prompt");
        }
        if inner.switch_n.is_none() || !self.switch_on_with_inner(inner) {
            return Some("off");
        }
        if inner.next_wire_n().is_none() {
            return Some("counter");
        }
        if self.group_pinned(inner, &g.name) {
            return Some("pinned");
        }
        if !self.hold_fits_a_formation() {
            return Some("budget");
        }
        let now = (self.clock)();
        if now < inner.group_backoff.get(&g.name).copied().unwrap_or(0.0) {
            return Some("backoff");
        }
        if inner.manual_width.is_none() && now < inner.calm_until {
            return Some("calm");
        }
        if !facts.cap_ok {
            return Some("cap");
        }
        if facts.blocked {
            return Some("box");
        }
        None
    }

    fn blocker_with_handoff(
        &self,
        inner: &SwitchInner,
        g: &SwitchGroup,
        facts: &GroupFacts,
        handoffs: &[(String, u64)],
    ) -> Option<&'static str> {
        if let Some(reason) = self.non_member_blocker_with(inner, g, facts) {
            return Some(reason);
        }
        if g.members
            .iter()
            .any(|m| !self.member_ready_allowing(inner, m, |r| Self::is_handoff_owned(r, handoffs)))
        {
            return Some("state");
        }
        if facts.busy {
            return Some("busy");
        }
        None
    }

    /// What stops `g` from forming now, judged on its own members only.
    fn form_blocker_with_handoff(
        &self,
        g: &SwitchGroup,
        handoffs: &[(String, u64)],
    ) -> Option<&'static str> {
        let facts = self.group_facts(g, &read_all_borrows(&self.layout_dir));
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.blocker_with_handoff(&inner, g, &facts, handoffs)
    }

    fn insert_reservation(
        inner: &mut SwitchInner,
        group: &str,
        members: &[String],
        n: u64,
        draining_since: Option<f64>,
        for_form: bool,
    ) {
        inner.new_tenure(members);
        for member in members {
            inner.reserved.insert(
                member.clone(),
                Reservation {
                    group: group.to_string(),
                    n,
                    draining_since,
                    for_form,
                },
            );
        }
    }

    /// Take `g`'s members out of routing if none is reserved (outside `handoffs`),
    /// `manual_epoch` matches (if given), and none has work in flight.
    fn reserve_for(
        &self,
        g: &SwitchGroup,
        n: u64,
        expected_epoch: Option<u64>,
        handoffs: &[(String, u64)],
    ) -> Result<Option<HeldMembers<'_>>, &'static str> {
        let saved = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if expected_epoch.is_some_and(|e| inner.manual_epoch != e) {
                return Err("superseded:manual");
            }
            if g.members.iter().any(|m| {
                inner
                    .reserved
                    .get(m)
                    .is_some_and(|r| !Self::is_handoff_owned(r, handoffs))
            }) {
                return Ok(None);
            }
            let saved: Vec<(String, Reservation)> = g
                .members
                .iter()
                .filter_map(|m| {
                    inner
                        .reserved
                        .get(m)
                        .filter(|r| Self::is_handoff_owned(r, handoffs))
                        .cloned()
                        .map(|r| (m.clone(), r))
                })
                .collect();
            Self::insert_reservation(&mut inner, &g.name, &g.members, n, None, false);
            saved
        };
        let held = HeldMembers {
            ctl: self,
            group: g.name.clone(),
            n,
            restore: saved,
        };
        Ok((self.host.inflight_of(&g.members) == 0).then_some(held))
    }

    /// In manual mode, drain busy plain-TP1 members of `g` so `g` forms right after their current turn.
    fn poll_or_start_form_drain(
        &self,
        g: &SwitchGroup,
        borrows: &HashSet<String>,
        expected_epoch: u64,
        handoff_keys: &[(String, u64)],
    ) -> FormDrainState<'_> {
        let now = (self.clock)();
        let facts = self.group_facts(g, borrows);
        let (existing_since, can_drain, plain_members, sibling_draining_active) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.manual_epoch != expected_epoch || inner.formed.contains_key(&g.name) {
                return FormDrainState::NotNeeded;
            }
            let since = g
                .members
                .iter()
                .filter_map(|m| inner.reserved.get(m))
                .find(|r| r.for_form && r.group == g.name)
                .and_then(|r| r.draining_since);
            let sibling_draining = g.members.iter().any(|m| {
                self.formed_group_of(&inner, m).is_some()
                    && inner.reserved.get(m).is_some_and(|r| {
                        !r.for_form
                            && r.draining_since
                                .is_some_and(|s| now - s < self.config.down_drain_s)
                    })
            });
            if self.non_member_blocker_with(&inner, g, &facts).is_some() {
                (since, false, Vec::new(), sibling_draining)
            } else {
                let plain: Vec<String> = g
                    .members
                    .iter()
                    .filter(|m| self.formed_group_of(&inner, m).is_none())
                    .cloned()
                    .collect();
                let all_plain_ready = !plain.is_empty()
                    && plain.iter().all(|m| {
                        self.member_ready_allowing(&inner, m, |r| {
                            (r.for_form && r.group == g.name)
                                || Self::is_handoff_owned(r, handoff_keys)
                        })
                    });
                (since, all_plain_ready, plain, sibling_draining)
            }
        };

        let reserve_plain = |inner: &mut SwitchInner, draining_since: Option<f64>| -> bool {
            let to_reserve: Vec<String> = plain_members
                .iter()
                .filter(|m| {
                    inner
                        .reserved
                        .get(*m)
                        .is_none_or(|r| Self::is_handoff_owned(r, handoff_keys))
                })
                .cloned()
                .collect();
            if to_reserve.is_empty() {
                return false;
            }
            Self::insert_reservation(inner, &g.name, &to_reserve, 0, draining_since, true);
            true
        };

        if let Some(since) = existing_since {
            if !can_drain {
                self.end_drain(&g.name, "cleared", Some("manual"), 0.0);
                return FormDrainState::NotNeeded;
            }
            if self.host.inflight_of(&plain_members) == 0 && plain_members.len() == g.members.len()
            {
                {
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if inner.manual_epoch != expected_epoch {
                        return FormDrainState::NotNeeded;
                    }
                    let unreserved: Vec<String> = plain_members
                        .iter()
                        .filter(|m| !inner.reserved.contains_key(*m))
                        .cloned()
                        .collect();
                    if !unreserved.is_empty() {
                        Self::insert_reservation(&mut inner, &g.name, &unreserved, 0, None, true);
                    }
                    for r in inner
                        .reserved
                        .values_mut()
                        .filter(|r| r.for_form && r.group == g.name)
                    {
                        r.draining_since = None;
                    }
                }
                self.log_drain(
                    "form_drain",
                    &g.name,
                    "end",
                    Some("idle"),
                    Some("manual"),
                    Some(round_ms(now - since)),
                );
                return FormDrainState::Ready(HeldMembers {
                    ctl: self,
                    group: g.name.clone(),
                    n: 0,
                    restore: Vec::new(),
                });
            }
            if now - since >= self.config.down_drain_s && !sibling_draining_active {
                self.end_drain(&g.name, "timeout", Some("manual"), self.config.calm_s);
                return FormDrainState::Draining;
            }
            {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if inner.manual_epoch == expected_epoch {
                    reserve_plain(&mut inner, Some(since));
                }
            }
            return FormDrainState::Draining;
        }

        if !can_drain || self.host.inflight_of(&g.members) == 0 {
            return FormDrainState::NotNeeded;
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.manual_epoch != expected_epoch {
                return FormDrainState::NotNeeded;
            }
            let retry_at = inner
                .form_drain_retry_at
                .get(&g.name)
                .copied()
                .unwrap_or(0.0);
            let other_reserved = plain_members.iter().any(|m| {
                inner
                    .reserved
                    .get(m)
                    .is_some_and(|r| !Self::is_handoff_owned(r, handoff_keys))
            });
            if now < retry_at || other_reserved || !reserve_plain(&mut inner, Some(now)) {
                return FormDrainState::NotNeeded;
            }
        }
        self.log_drain("form_drain", &g.name, "start", None, Some("manual"), None);
        self.wake();
        FormDrainState::Draining
    }

    fn log_drain(
        &self,
        event: &str,
        group: &str,
        phase: &str,
        outcome: Option<&str>,
        reason: Option<&str>,
        ms: Option<u64>,
    ) {
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": event,
            "phase": phase,
            "group": group,
            "outcome": outcome,
            "reason": reason,
            "ms": ms,
        }));
    }

    /// Hold `g`'s members for a release once `wait_idle` are all idle. `Err` says why the release waits.
    fn hold_for_release(
        &self,
        g: &SwitchGroup,
        n: u64,
        reason: &str,
        expected_epoch: Option<u64>,
        wait_idle: &[String],
    ) -> Result<HeldMembers<'_>, &'static str> {
        let now = (self.clock)();
        let draining_since = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if expected_epoch.is_some_and(|e| inner.manual_epoch != e) {
                return Err("superseded:manual");
            }
            inner
                .reserved
                .get(g.leader())
                .filter(|r| r.group == g.name && r.n == n)
                .and_then(|r| r.draining_since)
        };
        let Some(since) = draining_since else {
            return self.begin_release_hold(g, n, reason, now, expected_epoch, wait_idle);
        };
        if self.host.inflight_of(wait_idle) == 0 {
            {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if expected_epoch.is_some_and(|e| inner.manual_epoch != e) {
                    return Err("superseded:manual");
                }
                for r in inner.reserved.values_mut().filter(|r| r.group == g.name) {
                    r.draining_since = None;
                }
            }
            self.log_drain("down_drain", &g.name, "end", Some("idle"), Some(reason), Some(round_ms(now - since)));
            return Ok(HeldMembers {
                ctl: self,
                group: g.name.clone(),
                n,
                restore: Vec::new(),
            });
        }
        if now - since < self.config.down_drain_s {
            return Err("draining");
        }
        self.end_drain(&g.name, "timeout", Some(reason), self.config.calm_s);
        Err("drain_timeout")
    }

    /// Hold an idle group at once when `wait_idle` is clear; otherwise stop taking work and drain.
    fn begin_release_hold(
        &self,
        g: &SwitchGroup,
        n: u64,
        reason: &str,
        now: f64,
        expected_epoch: Option<u64>,
        wait_idle: &[String],
    ) -> Result<HeldMembers<'_>, &'static str> {
        if self.host.inflight_of(wait_idle) == 0 {
            if let Some(held) = self.reserve_for(g, n, expected_epoch, &[])? {
                return Ok(held);
            }
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if expected_epoch.is_some_and(|e| inner.manual_epoch != e) {
                return Err("superseded:manual");
            }
            let taken = g.members.iter().any(|m| inner.reserved.contains_key(m));
            let retry_at = inner.release_retry_at.get(&g.name).copied().unwrap_or(0.0);
            if taken || now < retry_at {
                return Err("busy");
            }
            Self::insert_reservation(&mut inner, &g.name, &g.members, n, Some(now), false);
        }
        self.log_drain("down_drain", &g.name, "start", None, Some(reason), None);
        self.wake();
        Err("draining")
    }

    fn end_drain(&self, group: &str, outcome: &str, reason: Option<&str>, retry_after: f64) {
        let now = (self.clock)();
        let found = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let found = inner
                .reserved
                .values()
                .find(|r| r.group == group)
                .and_then(|r| r.draining_since.map(|s| (s, r.for_form)));
            if let Some((_, ff)) = found {
                inner.reserved.retain(|_, r| r.group != group);
                if ff {
                    inner
                        .form_drain_retry_at
                        .insert(group.to_string(), now + retry_after);
                } else {
                    inner
                        .release_retry_at
                        .insert(group.to_string(), now + retry_after);
                    if !inner
                        .reserved
                        .values()
                        .any(|r| r.draining_since.is_some() && !r.for_form)
                    {
                        inner.demand_step_down = None;
                    }
                }
            }
            found
        };
        if let Some((since, for_form)) = found {
            let event = if for_form { "form_drain" } else { "down_drain" };
            self.log_drain(event, group, "end", Some(outcome), reason, Some(round_ms(now - since)));
            self.wake();
        }
    }

    fn cancel_unwanted_drains(
        &self,
        releases: &[(SwitchGroup, u64, &'static str)],
        wanted_form_drains: &HashSet<String>,
    ) {
        let draining: Vec<(String, bool)> = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut seen: HashMap<String, bool> = HashMap::new();
            for r in inner.reserved.values().filter(|r| r.draining_since.is_some()) {
                seen.insert(r.group.clone(), r.for_form);
            }
            seen.into_iter().collect()
        };
        for (group, for_form) in draining {
            let keep = if for_form {
                wanted_form_drains.contains(&group)
            } else {
                releases.iter().any(|(g, _, _)| g.name == group)
            };
            if !keep {
                self.end_drain(&group, "cleared", None, 0.0);
            }
        }
    }

    /// Drop `g` from the committed layout and discard the credit of `stale` members.
    fn forget_group(&self, g: &SwitchGroup, stale: &[String]) {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.formed.remove(&g.name);
            inner.new_tenure(&g.members);
            self.refresh_summary(&mut inner);
        }
        self.host.invalidate_prompt_credits(stale);
    }

    /// Release `g` back to verified TP1 at its own attempt `n`, aborting if `expected_epoch` was superseded before holding.
    /// When `keep_held` is true and release succeeds cleanly, returns `Some(held)` so same-tick sub-group
    /// formations can inherit the reservation atomically without waking waiters into a half-formed layout.
    async fn release_group_for<'a>(
        &'a self,
        g: &SwitchGroup,
        n: u64,
        reason: &str,
        budget: &HoldBudget,
        opts: ReleaseOpts<'a>,
    ) -> (String, Option<HeldMembers<'a>>) {
        let ReleaseOpts {
            expected_epoch,
            keep_held,
            wait_idle,
            pre_held,
        } = opts;
        let held = match pre_held {
            Some(held) => {
                if expected_epoch.is_some_and(|e| {
                    self.inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .manual_epoch
                        != e
                }) {
                    drop(held);
                    return ("superseded:manual".to_string(), None);
                }
                held
            }
            None => match self.hold_for_release(g, n, reason, expected_epoch, wait_idle) {
                Ok(held) => held,
                Err(waiting) => return (waiting.to_string(), None),
            },
        };
        self.set_phase("down");
        let t0 = unix_now_s();
        let targets = self.targets(Some(g));
        let Some((leader, followers)) = targets.split_first() else {
            return ("skipped:empty".to_string(), None);
        };
        let from = format!("tp{}", g.size());
        let down = || Duration::from_secs_f64(self.tuning.down_s.max(0.1)).min(budget.left());

        let (status, _) = self.command(leader, "tp1", Some(json!({"n": n})), down()).await;
        if status != 200 {
            self.forget_group(g, &g.members);
            self.abort_boxes(&targets, n, false).await;
            self.poll_targets(Some(g)).await;
            drop(held);
            let why = format!("tp1_refused:{status}");
            self.finish_record(n, &from, "tp1", reason, false, &why, t0, Some(t0), unix_now_s(), json!({}), None, Some(&g.name));
            self.fail_group(g, "tp1 refused");
            return (format!("failed:tp1:{status}"), None);
        }

        let release = json!({"n": n});
        let follower_down = down();
        join_all(followers.iter().map(|b| self.command(b, "tp1", Some(release.clone()), follower_down))).await;
        let missing = self.await_released_of(Some(g), n, Some(budget)).await;
        let stragglers: Vec<&BackendSpec> = missing.iter().filter_map(|name| self.spec(name)).collect();
        for b in &stragglers {
            self.host.mark_backend_down(&b.name);
        }
        let abort = json!({"n": n});
        join_all(stragglers.iter().map(|b| self.command(b, "abort", Some(abort.clone()), STRAGGLER_ABORT_TIMEOUT))).await;
        for b in &stragglers {
            self.order_restart(b, &format!("no released {n} report"), n);
        }
        let stale: Vec<String> = g
            .members
            .iter()
            .filter(|m| m.as_str() != g.leader() || missing.contains(m))
            .cloned()
            .collect();
        self.forget_group(g, &stale);

        let ok = missing.is_empty();
        let kept_hold = if ok && keep_held {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for r in inner
                .reserved
                .values_mut()
                .filter(|r| r.group == g.name && r.n == n)
            {
                r.for_form = true;
            }
            Some(held)
        } else {
            drop(held);
            None
        };
        let why = if ok {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.switches_down = inner.switches_down.saturating_add(1);
            "ok".to_string()
        } else {
            self.count_group_failure(g, "release", false);
            format!("release:{}", missing.join(","))
        };
        self.finish_record(n, &from, "tp1", reason, ok, &why, t0, Some(t0), unix_now_s(), json!({}), None, Some(&g.name));
        if ok {
            ("ok".to_string(), kept_hold)
        } else {
            (format!("partial:{}", missing.join(",")), None)
        }
    }

    /// One formation of `g` from verified TP1, retried once when a member has seen a newer attempt.
    async fn run_form_for(
        &self,
        g: &SwitchGroup,
        shared: Option<HoldBudget>,
        expected_epoch: Option<u64>,
        handoffs: &[(String, u64)],
        reason: &str,
    ) -> String {
        let mut budget = shared;
        let mut out = self
            .form_once(g, &mut budget, expected_epoch, handoffs, reason)
            .await;
        if out == "stale" {
            out = self
                .form_once(g, &mut budget, expected_epoch, handoffs, reason)
                .await;
        }
        if out == "stale" {
            "failed:stale".to_string()
        } else {
            out
        }
    }

    fn skip_form(&self, g: &SwitchGroup, reason: &str, extra: Value) {
        let retry_at = (self.clock)() + self.config.backoff_s;
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.skipped_count = inner.skipped_count.saturating_add(1);
            inner.group_backoff.insert(g.name.clone(), retry_at);
        }
        self.host.log_event(json!({
            "ts": unix_now_s(),
            "event": "switch_skipped",
            "group": g.name,
            "reason": reason,
            "extra": extra,
        }));
    }

    /// Atomically verify operator epoch/width and commit `g` under a single `inner` lock.
    fn try_commit_group(&self, g: &SwitchGroup, n: u64, expected_epoch: Option<u64>) -> bool {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if expected_epoch.is_some_and(|e| inner.manual_epoch != e)
                || inner.manual_width.is_some_and(|w| g.size() > w)
            {
                return false;
            }
            inner.formed.insert(g.name.clone(), n);
            inner.new_tenure(&g.members);
            for member in &g.members {
                inner.recovery_needed.remove(member);
                inner.abort_since.remove(member);
            }
            inner.switches_up = inner.switches_up.saturating_add(1);
            self.refresh_summary(&mut inner);
        }
        let followers: Vec<String> = g.members.iter().skip(1).cloned().collect();
        self.host.invalidate_prompt_credits(&followers);
        true
    }

    async fn form_once(
        &self,
        g: &SwitchGroup,
        shared: &mut Option<HoldBudget>,
        expected_epoch: Option<u64>,
        handoffs: &[(String, u64)],
        reason: &str,
    ) -> String {
        if let Err((reason, extra)) = self.preflight(Some(g)).await {
            self.skip_form(g, &reason, extra);
            return format!("skipped:{reason}");
        }
        let targets = self.targets(Some(g));
        let Some(leader) = targets.first() else {
            return "skipped:empty".to_string();
        };
        let pre = if targets.len() == self.backends.len() {
            self.host.preimport(leader, self.tuning.preimport_s).await
        } else {
            let followers: Vec<String> = g.members.iter().skip(1).cloned().collect();
            self.host.preimport_from(leader, &followers, self.tuning.preimport_s).await
        };

        if let Some(reason) = self.stand_down_reason(g, true) {
            return reason;
        }

        let budget = *shared.get_or_insert_with(|| self.hold_budget());
        let need = self.formation_need();
        if budget.spare(need).is_zero() {
            self.defer_form(g);
            return DEFERRED_BUDGET.to_string();
        }
        let Some(n) = self.inner.lock().unwrap_or_else(|e| e.into_inner()).next_wire_n() else {
            return "skipped:counter".to_string();
        };
        let mut held = match self.reserve_for(g, n, expected_epoch, handoffs) {
            Ok(Some(held)) => held,
            Ok(None) => return "busy".to_string(),
            Err(reason) => return reason.to_string(),
        };
        self.set_phase("up");
        let t0 = unix_now_s();
        if !self.write_switch_n(n) {
            return "failed:switch_n".to_string();
        }
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).last_attempt = n;

        self.quiesce_rdma(&targets, self.quiesce_timeout().min(budget.spare(need))).await;
        let out_of_time = || budget.spare(need).is_zero().then(|| DEFERRED_BUDGET.to_string());
        let mut stood_down = self.stand_down_reason(g, true).or_else(out_of_time);
        let (mut ok, mut why, t1, per_box) = match stood_down {
            Some(_) => (false, String::new(), None, json!({})),
            None => self.form_group(n, Some(g), Some(&budget)).await,
        };
        if ok {
            stood_down = self.stand_down_reason(g, false);
        } else if why == DEFERRED_BUDGET {
            stood_down = Some(why.clone());
        }
        if let Some(reason) = &stood_down {
            ok = false;
            why = reason.clone();
        }
        if ok && !self.try_commit_group(g, n, expected_epoch) {
            ok = false;
            why = "superseded:manual".to_string();
            stood_down = Some(why.clone());
        }
        if !ok {
            self.host.invalidate_prompt_credits(&g.members);
            self.abort_boxes(&targets, n, false).await;
            self.poll_targets(Some(g)).await;
        } else {
            held.commit();
        }
        drop(held);

        let to = format!("tp{}", g.size());
        self.finish_record(n, "tp1", &to, reason, ok, &why, t0, t1, unix_now_s(), per_box, Some(pre), Some(&g.name));
        if ok {
            return "ok".to_string();
        }
        if stood_down.is_some() || why == "stale" {
            return why;
        }
        self.fail_group(g, &why);
        format!("failed:{why}")
    }

    /// Why the owned attempt on `g` must stop before it is published, through no fault of
    /// `g`: work took a slot on a member before quiesce closed it, or the operator, a
    /// borrow, a TP1-only request or the demand table no longer wants the group.
    fn stand_down_reason(&self, g: &SwitchGroup, before_drain: bool) -> Option<String> {
        if before_drain && self.host.inflight_of(&g.members) > 0 {
            return Some("busy".to_string());
        }
        let borrows = read_all_borrows(&self.layout_dir);
        let forced = self.forced_release(g, self.switch_on(), self.prompt_scope().holds(g), &borrows);
        let unwanted = || (!self.demand_target(&borrows).contains(&g.name)).then_some("demand");
        forced.or_else(unwanted).map(|why| format!("superseded:{why}"))
    }

    pub(super) fn add_group_stats(&self, stats: &mut Value) {
        let borrows = read_all_borrows(&self.layout_dir);
        let facts: Vec<GroupFacts> = self.groups.iter().map(|g| self.group_facts(g, &borrows)).collect();
        let active_sessions = self.host.active_sessions();
        let active_generations = self.host.active_generations();
        let now = (self.clock)();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let live_concurrency = Self::live_concurrency_locked(&inner, active_generations);

        let mut groups = serde_json::Map::new();
        let mut formed = Vec::new();
        let mut up_blocker = None;
        for (g, facts) in self.groups.iter().zip(&facts) {
            let n = inner.formed.get(&g.name).copied();
            let blocker = self.blocker_with_handoff(&inner, g, facts, &[]);
            if n.is_some() {
                formed.push(json!({"group": g.name, "members": g.members, "leader": g.leader(), "N": n}));
            } else if up_blocker.is_none() && inner.desired.contains(&g.name) {
                up_blocker = blocker;
            }
            let backoff = inner.group_backoff.get(&g.name).copied().filter(|until| now < *until);
            groups.insert(
                g.name.clone(),
                json!({
                    "members": g.members,
                    "leader": g.leader(),
                    "coordinator": g.coordinator,
                    "size": g.size(),
                    "formed": n.is_some(),
                    "N": n,
                    "blocker": blocker,
                    "backoff_until": backoff,
                    "pinned": self.group_pinned(&inner, &g.name),
                }),
            );
        }
        let mut reserved: Vec<&String> = inner.reserved.keys().collect();
        reserved.sort();

        let Some(obj) = stats.as_object_mut() else {
            return;
        };
        obj.insert("up_blocker".to_string(), json!(up_blocker));
        obj.insert("formed".to_string(), json!(formed));
        obj.insert("desired".to_string(), json!(inner.desired));
        obj.insert("groups".to_string(), Value::Object(groups));
        obj.insert("reserved".to_string(), json!(reserved));
        obj.insert("member_waiters".to_string(), json!(inner.member_waiters));
        obj.insert("prompt_waiters".to_string(), json!(inner.prompt_homes.len()));
        obj.insert("active_sessions".to_string(), json!(active_sessions));
        obj.insert("active_generations".to_string(), json!(active_generations));
        obj.insert("live_concurrency".to_string(), json!(live_concurrency));
        for b in &self.backends {
            let Some(rep) = inner.reports.get(&b.name) else {
                continue;
            };
            if let Some(entry) = obj.get_mut("boxes").and_then(|boxes| boxes.get_mut(self.box_of(b))) {
                entry["group"] = json!(rep.group);
                entry["size"] = json!(rep.size);
            }
        }
    }
}
