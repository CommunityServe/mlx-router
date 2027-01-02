//! 3-state layout (`4xTP1 <-> 2xTP2 <-> TP4`) for `SwitchController`: fixed groups, member-scoped
//! holds, independent adoption and the demand policy. Active only when `switcher.groups` is set.

use super::*;
use crate::cluster::admission::{cancelled, clamp_duration_s, client_gone};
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

/// Result of validating `SwitchInner::active_solver_action`.
type SolverPlanCheck = Result<(u64, Vec<String>), StandDownReason>;

/// A group demand would pick that cannot form: `(group, reason, detail)`.
type Unfit = (SwitchGroup, String, Value);

/// Hard upper bound (seconds) on pre-formation split rebalance inside `FormHold`.
const SPLIT_REBALANCE_MAX_S: f64 = 1.5;
/// Fraction of spare hold time (past `formation_need + DRAIN_RESPONSE_MARGIN`) allowed for split rebalance.
const SPLIT_REBALANCE_BUDGET_FRAC: f64 = 0.25;

/// A formed group to release at its attempt, and why.
type Release = (SwitchGroup, u64, ReleaseReason);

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

/// One member held out of routing while its group forms or releases.
#[derive(Debug, Clone)]
pub(super) enum Reservation {
    /// The formed group takes no new work and finishes what it has ahead of a release.
    ReleaseDrain { group: String, n: u64, since: f64, holds_home: bool },
    /// Held while the group formed at attempt `n` releases.
    ReleaseHold { group: String, n: u64 },
    /// A plain box finishing its turn ahead of a manual formation.
    FormDrain { group: String, since: f64 },
    /// Settled, and waiting for a formation to take it over.
    FormHold { group: String, owner: FormHoldOwner },
    /// Held by the formation of attempt `n`.
    Forming { group: String, n: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FormHoldOwner {
    Drain,
    PreHold,
    /// Kept after the release of attempt `n`.
    Released(u64),
}

/// Which of a group's reservations one hold owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HoldKey {
    Attempt(u64),
    FormDrain,
    PreHold,
}

impl Reservation {
    pub(super) fn group(&self) -> &str {
        match self {
            Self::ReleaseDrain { group, .. }
            | Self::ReleaseHold { group, .. }
            | Self::FormDrain { group, .. }
            | Self::FormHold { group, .. }
            | Self::Forming { group, .. } => group,
        }
    }

    fn key(&self) -> HoldKey {
        match self {
            Self::ReleaseDrain { n, .. }
            | Self::ReleaseHold { n, .. }
            | Self::Forming { n, .. }
            | Self::FormHold { owner: FormHoldOwner::Released(n), .. } => HoldKey::Attempt(*n),
            Self::FormDrain { .. } | Self::FormHold { owner: FormHoldOwner::Drain, .. } => HoldKey::FormDrain,
            Self::FormHold { owner: FormHoldOwner::PreHold, .. } => HoldKey::PreHold,
        }
    }

    /// When the member started draining, while it still is.
    fn draining_since(&self) -> Option<f64> {
        match self {
            Self::ReleaseDrain { since, .. } | Self::FormDrain { since, .. } => Some(*since),
            Self::ReleaseHold { .. } | Self::FormHold { .. } | Self::Forming { .. } => None,
        }
    }

    /// True while a plain member is held for a formation.
    fn for_form(&self) -> bool {
        matches!(self, Self::FormDrain { .. } | Self::FormHold { .. })
    }

    /// True when sticky traffic homed on this member should wait for the reservation to clear
    /// instead of spilling cold onto another backend.
    pub(super) fn holds_home(&self) -> bool {
        !matches!(self, Self::ReleaseDrain { holds_home: false, .. })
    }

    fn is(&self, group: &str, key: HoldKey) -> bool {
        self.group() == group && self.key() == key
    }

    /// The member finished draining.
    pub(super) fn settle(&mut self) {
        let settled = match self {
            Self::ReleaseDrain { group, n, .. } => Self::ReleaseHold {
                group: std::mem::take(group),
                n: *n,
            },
            Self::FormDrain { group, .. } => Self::FormHold {
                group: std::mem::take(group),
                owner: FormHoldOwner::Drain,
            },
            Self::ReleaseHold { .. } | Self::FormHold { .. } | Self::Forming { .. } => return,
        };
        *self = settled;
    }

    /// The release is done and a formation in the same tick takes the member over.
    fn keep_for_form(&mut self) {
        if let Self::ReleaseHold { group, n } = self {
            *self = Self::FormHold {
                group: std::mem::take(group),
                owner: FormHoldOwner::Released(*n),
            };
        }
    }
}

/// `"up"` while a formation holds members, `"down"` while a release does, else `"idle"`.
pub(super) fn reservation_state(inner: &SwitchInner) -> &'static str {
    let mut state = "idle";
    for reservation in inner.reserved.values() {
        match reservation {
            Reservation::Forming { .. } => return "up",
            Reservation::ReleaseHold { .. }
            | Reservation::FormHold { owner: FormHoldOwner::Released(_), .. } => state = "down",
            Reservation::ReleaseDrain { .. } | Reservation::FormDrain { .. } | Reservation::FormHold { .. } => {}
        }
    }
    state
}

/// What became of a stall report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallHandled {
    /// The box changed role since the stall was observed, so nothing was done.
    Stale,
    /// `restarted` is true when the controller ordered the restart itself.
    Handled { restarted: bool },
}

/// Why a formed group is being released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseReason {
    SwitchOff,
    Prompt,
    Borrow,
    Cap,
    Demand,
    Manual,
}

impl ReleaseReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::SwitchOff => "switch.on removed",
            Self::Prompt => "prompt",
            Self::Borrow => "borrow",
            Self::Cap => "cap",
            Self::Demand => "demand",
            Self::Manual => "manual",
        }
    }

    /// True for a release the layout plan asked for, which a newer operator pin supersedes.
    fn is_planned(self) -> bool {
        matches!(self, Self::Demand | Self::Manual)
    }
}

/// Members held for one transition. Dropping it reopens them, also when the tick is cancelled.
/// When `restore` is non-empty (handed off from an outer `HeldMembers`), dropping without `commit()`
/// puts those outer reservations back atomically without waking waiters.
pub(super) struct HeldMembers<'a> {
    ctl: &'a SwitchController,
    group: String,
    key: HoldKey,
    restore: Vec<(String, Reservation)>,
}

impl<'a> HeldMembers<'a> {
    pub(super) fn new(ctl: &'a SwitchController, group: &str, key: HoldKey, restore: Vec<(String, Reservation)>) -> Self {
        Self { ctl, group: group.to_string(), key, restore }
    }

    fn commit(&mut self) {
        self.restore.clear();
    }
}

/// The members' current reservations that pass `keep`, for a hold to put back.
fn saved_reservations(
    inner: &SwitchInner,
    members: &[String],
    keep: impl Fn(&Reservation) -> bool,
) -> Vec<(String, Reservation)> {
    members
        .iter()
        .filter_map(|m| inner.reserved.get(m).filter(|r| keep(r)).map(|r| (m.clone(), r.clone())))
        .collect()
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
    owned_action_id: Option<u64>,
}

impl Drop for HeldMembers<'_> {
    fn drop(&mut self) {
        let should_wake = {
            let mut inner = self.ctl.lock();
            let mut removed = 0usize;
            inner.reserved.retain(|_, r| {
                let drop_it = r.is(&self.group, self.key);
                if drop_it {
                    removed += 1;
                }
                !drop_it
            });
            let restored = self.restore.len();
            for (member, prev) in self.restore.drain(..) {
                inner.reserved.insert(member, prev);
            }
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
    own_action_hold: bool,
}

impl<'a> WaiterCount<'a> {
    fn new(
        inner: &'a Mutex<SwitchInner>,
        prompt_home: Option<Option<String>>,
        own_action_hold: bool,
    ) -> Self {
        {
            let mut guard = lock_unpoisoned(inner);
            match &prompt_home {
                Some(home) => guard.prompt_homes.push(home.clone()),
                None => {
                    guard.member_waiters = guard.member_waiters.saturating_add(1);
                    if own_action_hold {
                        guard.own_action_hold_waiters =
                            guard.own_action_hold_waiters.saturating_add(1);
                    }
                }
            }
        }
        Self {
            inner,
            prompt_home,
            own_action_hold,
        }
    }
}

impl Drop for WaiterCount<'_> {
    fn drop(&mut self) {
        let mut guard = lock_unpoisoned(self.inner);
        let Some(home) = &self.prompt_home else {
            guard.member_waiters = guard.member_waiters.saturating_sub(1);
            if self.own_action_hold {
                guard.own_action_hold_waiters =
                    guard.own_action_hold_waiters.saturating_sub(1);
            }
            return;
        };
        if let Some(at) = guard.prompt_homes.iter().position(|waiting| waiting == home) {
            guard.prompt_homes.swap_remove(at);
        }
    }
}

/// Widest group the live concurrency table allows:
/// 0-1 concurrent generations prefer TP4, 2-4 fall back to 2xTP2, 5+ fall back to 4xTP1
/// (clamped below by `floor`, so a floor of 2 keeps 2+ on 2xTP2).
fn widest_for(concurrent: u64, floor: u32) -> u32 {
    match concurrent {
        0..=1 => u32::MAX,
        2..=4 => 2,
        _ => 0,
    }
    .max(floor)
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

    pub(super) fn box_name(&self, backend_name: &str) -> String {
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
            let n = *inner.formed().get(&g.name)?;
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
        let mut inner = self.lock();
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
        inner.admitting_report(&b.name, self.tuning.miss_limit).is_some_and(|rep| {
            match self.formed_group_of(inner, &b.name) {
                Some((g, n)) => g.leader() == b.name && Self::reports_group(rep, g, n, &b.name),
                None => {
                    rep.mode == "tp1"
                        && OK_STATES.contains(&rep.state.as_str())
                        && rep.high_water >= inner.sent_n.get(&b.name).copied().unwrap_or(0)
                }
            }
        })
    }

    /// Why `g` is not a complete group at attempt `n`, judged on its own members only.
    pub(super) fn group_fault(&self, inner: &SwitchInner, g: &SwitchGroup, n: u64) -> Option<String> {
        for name in &g.members {
            let box_name = self.box_name(name);
            let misses = inner.misses_of(name);
            let Some(rep) = inner.report(name).filter(|_| misses < self.tuning.miss_limit) else {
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

    pub(super) fn form_payload(
        &self,
        g: &SwitchGroup,
        n: u64,
        rank: usize,
        deadline_ms: u64,
        snap: &RdmaTopologySnapshot,
    ) -> Value {
        let boxes: Vec<String> = g.members.iter().map(|m| self.box_name(m)).collect();
        json!({
            "n": n,
            "group": g.name,
            "size": g.size(),
            "rank": rank,
            "coordinator": g.coordinator,
            "ibv_devices": group_device_matrix(&boxes, &snap.links),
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

    /// Record a change of the formed set: `N` follows the newest group and keeps it when none is left.
    fn refresh_summary(inner: &mut SwitchInner) {
        if let Layout::Grouped { formed, last_n } = &mut inner.layout {
            if let Some(n) = formed.values().copied().max() {
                *last_n = n;
            }
        }
        inner.generation = inner.generation.saturating_add(1);
    }

    /// Committed groups as `(name, attempt)`, in name order.
    pub fn formed_groups(&self) -> Vec<(String, u64)> {
        let inner = self.lock();
        inner.formed().iter().map(|(name, n)| (name.clone(), *n)).collect()
    }

    fn formed_snapshot(&self) -> Vec<(SwitchGroup, u64)> {
        let inner = self.lock();
        self.groups
            .iter()
            .filter_map(|g| inner.formed().get(&g.name).map(|n| (g.clone(), *n)))
            .collect()
    }

    /// Leader whose cache a request homed on `home` would run against.
    pub fn candidate_leader(&self, home: Option<&str>) -> String {
        let Some(home) = home.filter(|_| self.grouped()) else {
            return self.leader_name.clone();
        };
        let inner = self.lock();
        if let Some((g, _)) = self.formed_group_of(&inner, home) {
            return g.leader().to_string();
        }
        let desired = inner
            .desired
            .iter()
            .flat_map(|d| &d.groups)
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
        let own_action_hold = !prompt && self.is_waiter_held_by_solver_action(home);
        let _counted = WaiterCount::new(
            &self.inner,
            prompt.then(|| home.map(String::from)),
            own_action_hold,
        );
        let arrival = Instant::now();
        let mut saw_drain = false;
        let mut post_drain_deadline: Option<f64> = None;
        loop {
            let elapsed = arrival.elapsed();
            let elapsed_s = elapsed.as_secs_f64();
            let waited_ms = elapsed.as_millis() as u64;
            let Some((budget_s, waits_on_drain)) = self.member_wait_budget_inner(home, prompt) else {
                return Ok(waited_ms);
            };
            let effective_budget_s = if waits_on_drain {
                saw_drain = true;
                post_drain_deadline = None;
                budget_s
            } else if saw_drain {
                let dl = *post_drain_deadline.get_or_insert_with(|| {
                    (elapsed_s + self.config.hold_max_s).min(self.admission.down_drain_wait_s())
                });
                budget_s.max(dl)
            } else {
                budget_s
            };
            let left_s = effective_budget_s - elapsed_s;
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
            let inner = self.lock();
            (
                !inner.formed().is_empty(),
                home.is_some_and(|h| self.formed_group_of(&inner, h).is_some()),
            )
        };
        any_formed && (home_grouped || !home.is_some_and(|h| self.home_serves_tp1(h)))
    }

    /// Groups the waiting TP1-only requests need released: the home's group, or every group
    /// when a request has no home that can serve it.
    fn prompt_scope(&self) -> PromptScope {
        let (waiting, grouped): (Vec<Option<String>>, Vec<bool>) = {
            let inner = self.lock();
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
        self.member_wait_budget_inner(home, prompt).map(|(b, _)| b)
    }

    fn member_wait_budget_inner(&self, home: Option<&str>, prompt: bool) -> Option<(f64, bool)> {
        let (home_held, waits_on_drain, any_reserved, adopting) = {
            let inner = self.lock();
            let draining = |name: &String| inner.reserved.get(name).is_some_and(|r| r.draining_since().is_some());
            let home_res = home.and_then(|h| inner.reserved.get(h));
            let home_held = home_res.is_some_and(Reservation::holds_home);
            let waits_on_drain = match home.and_then(|h| self.formed_group_of(&inner, h)) {
                _ if home_res.is_some_and(|r| r.draining_since().is_some()) => true,
                _ if home_held => false,
                Some((g, _)) => g.members.iter().any(draining),
                None => inner.reserved.keys().any(draining),
            };
            let home_unresolved = home.is_some_and(|h| self.unresolved(&inner, h));
            let none_open = !self
                .backends
                .iter()
                .any(|b| self.mode_open_locked(&inner, &b.name));
            let adopting = matches!(inner.adoption, StartupAdoption::Pending { .. })
                && (home_unresolved || none_open);
            (home_held, waits_on_drain, !inner.reserved.is_empty(), adopting)
        };
        let held = home_held || adopting || (prompt && self.prompt_must_wait(home));
        let stranded = any_reserved && !self.backends.iter().any(|b| self.admits(&b.name));
        if !held && !stranded {
            return None;
        }
        let budget = if waits_on_drain {
            self.admission.down_drain_wait_s()
        } else {
            self.config.hold_max_s
        };
        Some((budget, waits_on_drain))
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
        let now = (self.clock)();
        {
            let mut inner = self.lock();
            if inner.formed().get(&g.name) != Some(&n) {
                return false;
            }
            if let Some(formed) = inner.formed_mut() {
                formed.remove(&g.name);
            }
            let prev_topo = inner.formed_matrices.remove(&g.name);
            inner.record_tenure(g, prev_topo, now, Some(now), format!("fault:{reason}"));
            inner.reserved.retain(|_, r| r.group() != g.name);
            for member in &g.members {
                inner.recovery.entry(member.clone()).or_insert(RecoveryState::Needed);
            }
            inner.mixed_falls = inner.mixed_falls.saturating_add(1);
            Self::refresh_summary(&mut inner);
        }
        self.host.invalidate_prompt_credits(&g.members);
        self.count_group_failure(g, reason, true);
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

    /// Count one failure against every group that shares a member with `g`, and pin off the
    /// ones that reach the limit. Groups on other boxes keep switching.
    fn count_group_failure(&self, g: &SwitchGroup, reason: &str, back_off: bool) {
        let now = (self.clock)();
        let retry_at = now + self.config.backoff_s;
        let tripped: Vec<String> = {
            let mut inner = self.lock();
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
    pub(super) fn pin_group(&self, group: &str, reason: &str) {
        let why = format!(
            "{} failures in {} s: {reason}",
            self.tuning.pin_fails, self.tuning.pin_window_s as u64
        );
        let pin = json!({"since": unix_now_s(), "group": group, "reason": why});
        let written = self.write_private(&format!("switch.pinned.{group}"), &pin.to_string());
        if written.is_err() {
            let mut inner = self.lock();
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
        let mut inner = self.lock();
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
        let inner = self.lock();
        self.member_ready_allowing(&inner, backend_name, |_| false)
    }

    /// Like `transfer_open`, but also permits `MoveKind::Preimport` onto/from a box held in a
    /// settled `FormHold` ahead of same-tick formation.
    pub fn preimport_open(&self, backend_name: &str) -> bool {
        if !self.grouped() {
            return true;
        }
        let inner = self.lock();
        self.member_ready_allowing(&inner, backend_name, |r| matches!(r, Reservation::FormHold { .. }))
    }

    /// Notify the controller that `backend_name` stopped making progress (`ProgressWatchdog`).
    /// `scope` is what the caller saw the stall take down, read before it waited on anything.
    /// Returns `Stale` when the layout changed while the report waited.
    /// `on_owned` runs once the stall is known to belong to the layout that still stands, before
    /// anything is torn down: the caller's own side effects go there.
    pub async fn member_stalled_async(
        &self,
        backend_name: &str,
        scope: StallScope,
        reason: &str,
        on_owned: impl FnOnce() + Send,
    ) -> StallHandled {
        match scope {
            StallScope::Leader => {
                on_owned();
                let restarted = self.leader_stalled_async(reason).await;
                StallHandled::Handled { restarted }
            }
            StallScope::Group { name, n } => self.group_stalled(backend_name, &name, n, reason, on_owned).await,
            StallScope::Member { tenure } => self.member_stalled(backend_name, tenure, on_owned).await,
        }
    }

    /// A stall seen on a box that leads nothing. No transition runs while the tick lock is
    /// held, so `on_owned` acts on the role the stall was seen in, or not at all.
    async fn member_stalled(
        &self,
        backend_name: &str,
        tenure: u64,
        on_owned: impl FnOnce() + Send,
    ) -> StallHandled {
        let _guard = self.tick_lock.lock().await;
        if self.tenure_of(backend_name) != tenure {
            return StallHandled::Stale;
        }
        on_owned();
        StallHandled::Handled { restarted: false }
    }

    fn tenure_of(&self, backend_name: &str) -> u64 {
        let inner = self.lock();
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
    ) -> StallHandled {
        let _guard = self.tick_lock.lock().await;
        let Some(g) = self.group(group).filter(|g| g.leader() == backend_name) else {
            return StallHandled::Stale;
        };
        let owned = self.lock().formed().get(group) == Some(&n);
        if !owned {
            return StallHandled::Stale;
        }
        on_owned();
        let restarted = self
            .spec(backend_name)
            .is_some_and(|leader| self.order_restart(leader, &format!("leader_stall: {reason}"), n));
        if !self.fall_group(g, n, &format!("mixed: leader stall: {reason}")).await {
            return StallHandled::Stale;
        }
        StallHandled::Handled { restarted }
    }

    /// What a stall of `backend_name` belongs to right now. `None` only in 2-state mode, for a
    /// box that is not the leader.
    pub fn stall_scope(&self, backend_name: &str) -> Option<StallScope> {
        if !self.grouped() {
            return (backend_name == self.leader_name).then_some(StallScope::Leader);
        }
        let inner = self.lock();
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
            .find(|m| !inner.polled(m));
        match unpolled {
            Some(name) => Some(format!("mixed: {} unpolled", self.box_name(name))),
            None => self.group_fault(inner, g, n),
        }
    }

    /// A box the router has not placed since it started: it may still belong to a group
    /// that is waiting on another member's first report.
    fn unresolved(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        matches!(&inner.adoption, StartupAdoption::Pending { resolved } if !resolved.contains(backend_name))
    }

    /// Where `g` stands for a router that just started, judged on its own members only.
    fn adoption_of(&self, inner: &SwitchInner, g: &SwitchGroup, any_formed: bool) -> Adoption {
        if g.members.iter().any(|m| !self.unresolved(inner, m)) {
            return Adoption::Never;
        }
        let polled = |m: &String| inner.polled(m);
        if g.members.iter().all(polled) {
            let n = inner.report(g.leader()).map_or(0, |r| r.n);
            return match self.group_fault(inner, g, n) {
                None => Adoption::Ready(n),
                Some(_) => Adoption::Never,
            };
        }
        let claims = |m: &String| {
            inner
                .report(m)
                .is_some_and(|r| r.mode != "tp1" && r.group.as_deref() == Some(g.name.as_str()))
        };
        let gone = |m: &String| {
            self.host.is_sleeping(m)
                || inner.misses_of(m) >= self.tuning.miss_limit
                || (!any_formed && inner.support(m) == Support::Unsupported)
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
            let mut inner = self.lock();
            let StartupAdoption::Pending { resolved } = &inner.adoption else {
                return;
            };
            let prev_resolved = resolved.len();
            let any_formed = self
                .backends
                .iter()
                .any(|b| inner.report(&b.name).is_some_and(|r| r.mode != "tp1"));
            let mut found = Vec::new();
            let mut waiting: HashSet<&str> = HashSet::new();
            for g in &self.groups {
                match self.adoption_of(&inner, g, any_formed) {
                    Adoption::Ready(n) => found.push((g.name.clone(), g.size(), n)),
                    Adoption::Waiting => waiting.extend(g.members.iter().map(String::as_str)),
                    Adoption::Never => {}
                }
            }
            let now = (self.clock)();
            for (name, _, n) in &found {
                if let Some(formed) = inner.formed_mut() {
                    formed.insert(name.clone(), *n);
                }
                // Adopted groups lack an authoritative formation-time RDMA snapshot.
                inner.formed_matrices.remove(name);
                if let Some(g) = self.group(name) {
                    inner.record_tenure(g, None, now, None, "adopted");
                }
            }
            let placed = self
                .backends
                .iter()
                .filter(|b| !waiting.contains(b.name.as_str()))
                .map(|b| b.name.clone());
            let mut grew = false;
            if let StartupAdoption::Pending { resolved } = &mut inner.adoption {
                resolved.extend(placed);
                grew = resolved.len() != prev_resolved;
                if resolved.len() >= self.backends.len() {
                    inner.adoption = StartupAdoption::Adopted;
                }
            }
            if !found.is_empty() {
                Self::refresh_summary(&mut inner);
            }
            let changed = !found.is_empty()
                || grew
                || matches!(inner.adoption, StartupAdoption::Adopted);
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
                let inner = self.lock();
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

    fn member_healthy(&self, inner: &SwitchInner, backend_name: &str) -> bool {
        inner.support(backend_name) == Support::Supported
            && inner.misses_of(backend_name) < self.tuning.miss_limit
            && inner.report(backend_name).is_some_and(|r| !r.quarantined)
    }

    fn live_concurrency_locked(inner: &SwitchInner, active_generations: u64) -> u64 {
        active_generations
            .saturating_add(inner.member_waiters as u64)
            .saturating_add(inner.prompt_homes.len() as u64)
    }

    /// The demand target, each group demand would pick that cannot form on its members'
    /// latest reports, and the `manual_epoch` observed atomically with `manual_width`.
    fn demand_plan_with_epoch(&self, borrows: &HashSet<String>) -> (Vec<String>, Vec<Unfit>, u64, u32) {
        let load = self.host_load();
        let now = (self.clock)();
        let mut unfit: Vec<Unfit> = Vec::new();
        let (mut eligible, plan_epoch, floor): (Vec<&SwitchGroup>, u64, u32) = {
            let mut inner = self.lock();
            if inner.control.step_down().is_some_and(|(_, until)| now >= until) {
                inner.control.set_step_down(None);
            }
            let live_concurrency = Self::live_concurrency_locked(&inner, load.0);
            let floor = self.width_floor_locked(&inner, load);
            let base_widest = widest_for(live_concurrency, floor);
            let effective_widest = match inner.control.step_down() {
                Some((cap, until)) if now < until => base_widest.min(cap.max(floor)),
                _ => base_widest,
            };
            let widest = inner.control.pinned().unwrap_or(effective_widest);
            let epoch = inner.epoch.current;
            let healthy = self
                .groups
                .iter()
                .filter(|g| g.size() <= widest)
                .filter(|g| !self.group_pinned(&inner, &g.name))
                .filter(|g| g.members.iter().all(|m| self.member_healthy(&inner, m)));
            let mut fit = Vec::new();
            for g in healthy {
                let verdict = if inner.formed().contains_key(&g.name) {
                    Ok(())
                } else {
                    self.fit_to_form(&inner, Some(g), false)
                };
                match verdict {
                    Ok(()) => fit.push(g),
                    Err((reason, extra)) => unfit.push((g.clone(), reason, extra)),
                }
            }
            (fit, epoch, floor)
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
        (names, unfit, plan_epoch, floor)
    }

    /// `(active generations, long prefills)`, read before taking the controller lock.
    fn host_load(&self) -> (u64, u64) {
        (self.host.active_generations(), self.host.long_prefills())
    }

    /// Demand width floor. A long prefill beside other work raises it to
    /// `mixed_min_group_size`, keeping one group for prefill and one for decode.
    fn width_floor_locked(&self, inner: &SwitchInner, (active, long_prefills): (u64, u64)) -> u32 {
        let mixed = Self::live_concurrency_locked(inner, active) >= 2
            && (long_prefills > 0 || !inner.prompt_homes.is_empty());
        if mixed {
            self.config.min_group_size.max(self.config.mixed_min_group_size)
        } else {
            self.config.min_group_size
        }
    }

    /// Log each unfit group once per backoff window, as a skipped formation.
    fn report_unfit(&self, unfit: Vec<Unfit>) {
        let now = (self.clock)();
        for (g, reason, extra) in unfit {
            let backing_off = {
                let inner = self.lock();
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
    ) -> Option<ReleaseReason> {
        if !switch_on {
            return Some(ReleaseReason::SwitchOff);
        }
        if prompt {
            return Some(ReleaseReason::Prompt);
        }
        if g.members.iter().any(|m| self.parked(m, borrows)) {
            return Some(ReleaseReason::Borrow);
        }
        if self.width_cap(g.size()).is_none() {
            return Some(ReleaseReason::Cap);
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
        let must_idle = {
            let inner = self.lock();
            if self.non_member_blocker_with(&inner, wider, &facts).is_some() {
                return false;
            }
            let mut must_idle: Vec<Vec<String>> = Vec::new();
            let mut seen_groups: HashSet<String> = HashSet::new();
            let mut plain_members: Vec<String> = Vec::new();
            for m in &wider.members {
                if let Some((og, _)) = self.formed_group_of(&inner, m) {
                    let poll_ok = inner.support(m) == Support::Supported
                        && inner.polled(m)
                        && !self.unresolved(&inner, m);
                    if !poll_ok {
                        return false;
                    }
                    if seen_groups.insert(og.name.clone()) {
                        let retry_at = inner.release_retry_at.get(&og.name).copied().unwrap_or(0.0);
                        // A backed-off subgroup must already be idle, and auto mode never drains a
                        // sibling group or plain box to step up.
                        if now < retry_at || (!manual && og.name != g.name) {
                            must_idle.push(og.members.clone());
                        }
                    }
                    continue;
                }
                let ready = self.member_ready_allowing(&inner, m, |r| {
                    r.for_form() && r.group() == wider.name
                });
                if !ready {
                    return false;
                }
                plain_members.push(m.clone());
            }
            if !manual && !plain_members.is_empty() {
                must_idle.push(plain_members);
            }
            must_idle
        };
        must_idle.iter().all(|members| self.host.inflight_of(members) == 0)
    }

    fn log_policy_state(&self, target: &[String], due: bool, borrows: &HashSet<String>) {
        let active_generations = self.host.active_generations();
        let active_sessions = self.host.active_sessions();
        let inflight: serde_json::Map<String, Value> = self
            .backends
            .iter()
            .map(|b| (b.name.clone(), json!(self.host.inflight_of(std::slice::from_ref(&b.name)))))
            .collect();
        let facts: Vec<GroupFacts> = self
            .groups
            .iter()
            .map(|g| self.group_facts(g, borrows))
            .collect();
        let event = {
            let mut inner = self.lock();
            let formed: Vec<String> = inner.formed().keys().cloned().collect();
            let mut blockers = BTreeMap::new();
            for (g, gf) in self.groups.iter().zip(&facts) {
                if target.contains(&g.name) && !inner.formed().contains_key(&g.name) {
                    if let Some(b) = self.blocker_with_handoff(&inner, g, gf, &[]) {
                        blockers.insert(g.name.clone(), b.as_str());
                    }
                }
            }
            let manual_mode = Self::manual_mode_label(inner.control.pinned());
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

    fn solver_active_locked(&self, inner: &SwitchInner) -> bool {
        self.config.solver.policy == SolverPolicy::Solver
            && !inner.solver_fallback_legacy
            && inner.control.pinned().is_none()
    }

    fn solver_target_groups(&self, action: &SolverAction) -> Result<Vec<String>, StandDownReason> {
        let mut names = Vec::new();
        for name in &action.target_groups {
            if self.group(name).is_some() {
                names.push(name.clone());
            } else if !self.backends.iter().any(|b| b.name == *name) {
                return Err(StandDownReason::SupersededDemand);
            }
        }
        names.sort();
        names.dedup();
        Ok(names)
    }

    fn solver_target_leader_count(&self, target: &[String]) -> usize {
        let mut covered: HashSet<&str> = HashSet::new();
        for name in target {
            if let Some(g) = self.group(name) {
                for m in &g.members {
                    covered.insert(m.as_str());
                }
            }
        }
        let standalone = self
            .backends
            .iter()
            .filter(|b| !covered.contains(b.name.as_str()))
            .count();
        target.len().saturating_add(standalone)
    }

    fn push_solver_release_outcome(&self, inner: &mut SwitchInner, outcome: SolverReleaseOutcome) {
        if self.config.solver.policy != SolverPolicy::Legacy {
            inner.solver_release_outcomes.push(outcome);
        }
    }

    fn flush_expired_release_drains(&self, inner: &mut SwitchInner, now: f64) -> Vec<(String, f64)> {
        let mut expired: Vec<(String, f64)> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for r in inner.reserved.values() {
            if let Reservation::ReleaseDrain { group, since, .. } = r {
                if now - *since >= self.config.down_drain_s && seen.insert(group.clone()) {
                    expired.push((group.clone(), *since));
                }
            }
        }
        for (group, _) in &expired {
            inner.reserved.retain(|_, r| r.group() != group);
            inner
                .release_retry_at
                .insert(group.clone(), now + self.config.calm_s);
            self.push_solver_release_outcome(
                inner,
                SolverReleaseOutcome::DrainTimeout {
                    group: group.clone(),
                    now_s: now,
                },
            );
        }
        expired
    }

    fn log_expired_drains(&self, expired: Vec<(String, f64)>, now: f64) {
        if expired.is_empty() {
            return;
        }
        for (group, since) in expired {
            self.log_drain(
                "down_drain",
                &group,
                "timeout",
                Some("timeout"),
                Some("demand"),
                Some(round_ms(now - since)),
            );
        }
        self.wake();
    }

    fn validate_active_solver_action_locked(
        &self,
        inner: &mut SwitchInner,
        now: f64,
    ) -> (Option<SolverPlanCheck>, Vec<(String, f64)>) {
        let Some(action) = inner.active_solver_action.clone() else {
            return (None, Vec::new());
        };
        let target = match self.solver_target_groups(&action) {
            Ok(t) => t,
            Err(reason) => {
                inner.active_solver_action = None;
                return (Some(Err(reason)), Vec::new());
            }
        };
        let target_leaders = self.solver_target_leader_count(&target);
        let waiters = WaiterSnapshot {
            total_waiters: inner.member_waiters,
            own_action_hold_waiters: inner.own_action_hold_waiters,
        };
        if let Some(reason) = action.check_stand_down(
            inner.epoch.current,
            inner.layout_rev,
            inner.solver_fallback_legacy,
            waiters,
            target_leaders,
            now,
        ) {
            let expired = self.flush_expired_release_drains(inner, now);
            inner.active_solver_action = None;
            return (Some(Err(reason)), expired);
        }
        (Some(Ok((action.id, target))), Vec::new())
    }

    fn safe_formed_names_locked(&self, inner: &SwitchInner) -> Vec<String> {
        let mut names: Vec<String> = inner
            .formed()
            .keys()
            .filter(|name| {
                self.group(name).is_some_and(|g| {
                    !self.group_pinned(inner, &g.name)
                        && g.members.iter().all(|m| self.member_healthy(inner, m))
                })
            })
            .cloned()
            .collect();
        names.sort();
        names
    }

    fn filter_unblocked_groups(&self, names: &mut Vec<String>, borrows: &HashSet<String>) {
        names.retain(|name| {
            self.group(name).is_some_and(|g| {
                self.width_cap(g.size()).is_some()
                    && !self.targets(Some(g)).iter().any(|b| self.box_blocked(b, borrows))
            })
        });
    }

    fn is_waiter_held_by_solver_action(&self, home: Option<&str>) -> bool {
        let inner = self.lock();
        if !self.solver_active_locked(&inner) {
            return false;
        }
        let Some(action) = inner.active_solver_action.as_ref() else {
            return false;
        };
        let Ok(target_groups) = self.solver_target_groups(action) else {
            return false;
        };
        let action_owns_member = |m: &str| {
            target_groups
                .iter()
                .any(|t| self.group(t).is_some_and(|tg| tg.contains(m)))
        };
        let action_owns_res = |m: &str, r: &Reservation| {
            target_groups.iter().any(|t| t == r.group())
                || action_owns_member(m)
                || inner.formed().contains_key(r.group())
        };
        match home {
            Some(h) => inner
                .reserved
                .get(h)
                .is_some_and(|r| r.holds_home() && action_owns_res(h, r)),
            None => {
                !inner.reserved.is_empty()
                    && inner.reserved.iter().all(|(m, r)| action_owns_res(m, r))
            }
        }
    }

    fn advance_solver_tenure(
        &self,
        inner: &mut SwitchInner,
        before: Option<(u64, u64)>,
    ) {
        let Some((action_id, before_rev)) = before else {
            return;
        };
        let after_rev = inner.layout_rev;
        let failed = match inner.active_solver_action.as_mut() {
            Some(action) if action.id == action_id => {
                action
                    .advance_owned_leg(action_id, before_rev, after_rev)
                    .is_err()
            }
            _ => false,
        };
        if failed {
            inner.active_solver_action = None;
        }
    }

    /// Clear `active_solver_action` when `SolverEngine` latches fallback to legacy policy.
    pub fn set_solver_fallback_legacy(&self, fallback: bool) {
        let mut inner = self.lock();
        inner.solver_fallback_legacy = fallback;
        if fallback {
            inner.active_solver_action = None;
        }
    }

    pub fn has_active_solver_action(&self) -> bool {
        self.lock().active_solver_action.is_some()
    }

    pub fn take_solver_release_outcomes(&self) -> Vec<SolverReleaseOutcome> {
        let mut inner = self.lock();
        std::mem::take(&mut inner.solver_release_outcomes)
    }

    fn check_solver_targets_locked(
        &self,
        inner: &SwitchInner,
        targets: &[String],
        floor: u32,
    ) -> Result<(), Vec<Unfit>> {
        let mut unfit = Vec::new();
        let mut ok = true;
        if floor > 1 && targets.is_empty() {
            return Err(unfit);
        }
        for name in targets {
            let g = self.group(name).expect("validated by solver_target_groups");
            if (!inner.formed().contains_key(&g.name) && g.size() < floor)
                || self.width_cap(g.size()).is_none()
                || self.group_pinned(inner, &g.name)
                || !g.members.iter().all(|m| self.member_healthy(inner, m))
            {
                ok = false;
                break;
            }
            if !inner.formed().contains_key(&g.name) {
                if let Err((reason, extra)) = self.fit_to_form(inner, Some(g), false) {
                    unfit.push((g.clone(), reason, extra));
                    ok = false;
                }
            }
        }
        if ok { Ok(()) } else { Err(unfit) }
    }

    pub fn accept_solver_action(
        &self,
        action: SolverAction,
        cur_solver_rev: u64,
    ) -> Result<(), StandDownReason> {
        let targets = self.solver_target_groups(&action)?;
        let borrows = read_all_borrows(&self.layout_dir);
        if targets.iter().any(|name| {
            let g = self.group(name).expect("validated by solver_target_groups");
            self.targets(Some(g))
                .iter()
                .any(|b| self.box_blocked(b, &borrows))
        }) {
            return Err(StandDownReason::TargetUnfit);
        }
        let load = self.host_load();
        let mut inner = self.lock();
        if inner.control.pinned().is_some() {
            return Err(StandDownReason::ManualPreempt);
        }
        action.validate_on_accept(
            inner.epoch.current,
            inner.layout_rev,
            cur_solver_rev,
            inner.solver_fallback_legacy,
        )?;
        let floor = self.width_floor_locked(&inner, load);
        if self.check_solver_targets_locked(&inner, &targets, floor).is_err() {
            return Err(StandDownReason::TargetUnfit);
        }
        inner.active_solver_action = Some(action);
        Ok(())
    }

    fn solver_action_still_valid(&self, action_id: u64) -> bool {
        let now = (self.clock)();
        let (ok, expired) = {
            let mut inner = self.lock();
            if inner.active_solver_action.as_ref().map(|a| a.id) != Some(action_id) {
                (false, Vec::new())
            } else {
                let (validated, expired) = self.validate_active_solver_action_locked(&mut inner, now);
                (matches!(validated, Some(Ok((id, _))) if id == action_id), expired)
            }
        };
        self.log_expired_drains(expired, now);
        ok
    }

    /// Active plan: immutable `SolverAction` when `policy == "solver"` and auto mode;
    /// otherwise delegates to the legacy `demand_plan_with_epoch`.
    fn plan_with_epoch(
        &self,
        borrows: &HashSet<String>,
    ) -> (Vec<String>, Vec<Unfit>, u64, Option<u64>, u32) {
        let now = (self.clock)();
        let load = self.host_load();
        let (solver_pick, floor, expired_drains) = {
            let mut inner = self.lock();
            let floor = self.width_floor_locked(&inner, load);
            if !self.solver_active_locked(&inner) {
                (None, floor, Vec::new())
            } else {
                let (validated, expired) = self.validate_active_solver_action_locked(&mut inner, now);
                let pick = match validated {
                    None | Some(Err(_)) => {
                        let cur = self.safe_formed_names_locked(&inner);
                        (cur, Vec::new(), inner.epoch.current, None)
                    }
                    Some(Ok((action_id, target))) => {
                        match self.check_solver_targets_locked(&inner, &target, floor) {
                            Ok(()) => (target, Vec::new(), inner.epoch.current, Some(action_id)),
                            Err(unfit) => {
                                inner.active_solver_action = None;
                                let cur = self.safe_formed_names_locked(&inner);
                                (cur, unfit, inner.epoch.current, None)
                            }
                        }
                    }
                };
                (Some(pick), floor, expired)
            }
        };
        self.log_expired_drains(expired_drains, now);
        if let Some((mut target, unfit, epoch, owned_action_id)) = solver_pick {
            if owned_action_id.is_some() {
                let blocked = target.iter().any(|name| {
                    let g = self.group(name).expect("validated by solver_target_groups");
                    self.targets(Some(g))
                        .iter()
                        .any(|b| self.box_blocked(b, borrows))
                });
                if blocked {
                    let mut inner = self.lock();
                    if inner.active_solver_action.as_ref().map(|a| a.id) == owned_action_id {
                        inner.active_solver_action = None;
                    }
                    target = self.safe_formed_names_locked(&inner);
                    drop(inner);
                    self.filter_unblocked_groups(&mut target, borrows);
                    return (target, unfit, epoch, None, floor);
                }
            } else {
                self.filter_unblocked_groups(&mut target, borrows);
            }
            return (target, unfit, epoch, owned_action_id, floor);
        }
        let (target, unfit, epoch, floor) = self.demand_plan_with_epoch(borrows);
        (target, unfit, epoch, None, floor)
    }

    async fn policy_groups(&self) {
        self.sync_pin_state();
        self.sync_group_pins();
        let switch_on = self.switch_on();
        let borrows = read_all_borrows(&self.layout_dir);
        let (target, unfit, plan_epoch, owned_action_id, floor) = self.plan_with_epoch(&borrows);
        self.report_unfit(unfit);
        let target_width = target
            .iter()
            .filter_map(|name| self.group(name).map(|g| g.size()))
            .max()
            .unwrap_or(0);
        let now = (self.clock)();
        let (due, counter_ok, release_reason, manual_active) = {
            let mut inner = self.lock();
            let changed = inner.desired.as_ref().map_or(!target.is_empty(), |d| d.groups != target);
            let due_at = if inner.epoch.applied != plan_epoch {
                inner.epoch.applied = plan_epoch;
                Some(now)
            } else if owned_action_id.is_some() {
                // Solver's leaky bucket already enforced confirm_down_s/confirm_up_s and min_dwell_s.
                Some(now)
            } else if changed {
                let escalating_step_down = inner
                    .control
                    .step_down()
                    .is_some_and(|(cap, until)| now < until && target_width <= cap);
                Some(if escalating_step_down {
                    now
                } else {
                    now + self.config.hold_s
                })
            } else {
                None
            };
            if let Some(due_at) = due_at {
                inner.desired = Some(DesiredTarget {
                    groups: target.clone(),
                    due_at,
                });
            }
            let due_at = inner
                .desired
                .get_or_insert_with(|| DesiredTarget {
                    groups: target.clone(),
                    due_at: now + self.config.hold_s,
                })
                .due_at;
            let manual = inner.control.pinned().is_some();
            let reason = if manual { ReleaseReason::Manual } else { ReleaseReason::Demand };
            (now >= due_at, inner.counter.value().is_some(), reason, manual)
        };
        let prompt = self.prompt_scope();

        let mut releases: Vec<Release> = Vec::new();
        for (g, n) in self.formed_snapshot() {
            let forced = self.forced_release(&g, switch_on, prompt.holds(&g), &borrows);
            let demand_below_min = !manual_active
                && floor > 1
                && target_width < floor
                && g.size() >= floor;
            let demand = (due
                && counter_ok
                && !demand_below_min
                && !target.contains(&g.name)
                && self.wider_target_ready_for_step_up(&g, &target, &borrows, manual_active))
            .then_some(release_reason);
            if let Some(reason) = forced.or(demand) {
                releases.push((g, n, reason));
            }
        }
        if releases
            .iter()
            .any(|(g, _, reason)| *reason == ReleaseReason::Demand && target_width < g.size())
        {
            let latch_cap = target_width.max(floor);
            let mut inner = self.lock();
            let until = now + self.config.down_drain_s + self.config.hold_s;
            let latch = match inner.control.step_down() {
                Some((prev, prev_until)) if now < prev_until => (prev.min(latch_cap), until.max(prev_until)),
                _ => (latch_cap, until),
            };
            inner.control.set_step_down(Some(latch));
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
        let mut split_rebalance_inputs: Vec<(SwitchGroup, HoldBudget)> = Vec::new();
        if due {
            self.pre_hold_wider_step_ups(
                &target,
                &releases,
                plan_epoch,
                owned_action_id,
                &mut pre_held_releases,
                &mut handoff_holds,
            );
        }
        for (g, n, reason) in &releases {
            if reason.is_planned() {
                if let Some(action_id) = owned_action_id {
                    if !self.solver_action_still_valid(action_id) {
                        continue;
                    }
                }
            }
            let expected_epoch = reason.is_planned().then_some(plan_epoch);
            let keep_held = due
                && target
                    .iter()
                    .any(|name| self.group(name).is_some_and(|tg| tg.overlaps(g)));
            let wait_idle: &[String] = if *reason == ReleaseReason::Manual && due {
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
                owned_action_id: reason.is_planned().then_some(owned_action_id).flatten(),
            };
            let (outcome, maybe_held) = self
                .release_group_for(g, *n, *reason, &budget, opts)
                .await;
            if reason.is_planned() && (outcome.starts_with("failed:") || outcome.starts_with("partial:")) {
                if let Some(action_id) = owned_action_id {
                    let mut inner = self.lock();
                    if inner.active_solver_action.as_ref().map(|a| a.id) == Some(action_id) {
                        inner.active_solver_action = None;
                    }
                }
            }
            if outcome != "superseded:manual" {
                held_legs.push((g, budget));
            }
            if let Some(held) = maybe_held {
                if outcome == "ok" && keep_held {
                    split_rebalance_inputs.push((g.clone(), budget));
                }
                handoff_holds.push(held);
            }
        }
        drop(pre_held_releases);
        if !due {
            self.log_policy_state(&target, due, &borrows);
            return;
        }
        if !split_rebalance_inputs.is_empty() {
            self.rebalance_split_releases(&split_rebalance_inputs, &target, plan_epoch)
                .await;
        }
        for name in &target {
            if self.lock().epoch.current != plan_epoch {
                return;
            }
            if let Some(action_id) = owned_action_id {
                if !self.solver_action_still_valid(action_id) {
                    break;
                }
            }
            let Some(g) = self.group(name) else {
                continue;
            };
            // In manual mode, advance or initiate a formation drain if the target group is busy
            // (so clicking TP2/TP4 forms as soon as the current generation finishes).
            let mut active_handoffs: Vec<(String, HoldKey)> = handoff_holds
                .iter()
                .map(|h| (h.group.clone(), h.key))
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
                active_handoffs.push((h.group.clone(), h.key));
            }
            if let Some(blocker) = self.form_blocker_with_handoff(g, &active_handoffs) {
                if blocker == Blocker::Busy
                    && split_rebalance_inputs
                        .iter()
                        .any(|(released, _)| released.overlaps(g))
                {
                    self.host.log_event(json!({
                        "ts": unix_now_s(),
                        "event": "switch_deferred",
                        "group": g.name,
                        "reason": "split_cleanup_pending",
                    }));
                }
                continue;
            }
            let shared = held_legs
                .iter()
                .filter(|(released, _)| released.overlaps(g))
                .map(|(_, budget)| *budget)
                .min_by_key(HoldBudget::work_until);
            let form_out = self
                .run_form_for(
                    g,
                    shared,
                    Some(plan_epoch),
                    owned_action_id,
                    &active_handoffs,
                    release_reason.as_str(),
                )
                .await;
            if let Some(action_id) = owned_action_id {
                if form_out.starts_with("failed:") || form_out.starts_with("skipped:") {
                    let mut inner = self.lock();
                    if inner.active_solver_action.as_ref().map(|a| a.id) == Some(action_id) {
                        inner.active_solver_action = None;
                    }
                }
            }
            drop(form_drain_hold);
        }
        drop(handoff_holds);
        {
            let mut inner = self.lock();
            let settled = inner.formed().len() == target.len()
                && target.iter().all(|name| inner.formed().contains_key(name));
            if let Some(action_id) = owned_action_id {
                if settled
                    && inner.active_solver_action.as_ref().map(|a| a.id) == Some(action_id)
                {
                    inner.active_solver_action = None;
                }
            }
            if inner.control.step_down().is_some() && settled {
                inner.control.set_step_down(None);
                inner.desired = Some(DesiredTarget {
                    groups: target.clone(),
                    due_at: (self.clock)() + self.config.hold_s,
                });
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
        releases: &[Release],
        plan_epoch: u64,
        owned_action_id: Option<u64>,
        pre_held_releases: &mut HashMap<String, HeldMembers<'a>>,
        handoff_holds: &mut Vec<HeldMembers<'a>>,
    ) {
        let now_hold = (self.clock)();
        for name in target {
            let Some(wider) = self.group(name) else {
                continue;
            };
            let overlapping: Vec<Release> = releases
                .iter()
                .filter(|(g, _, reason)| {
                    reason.is_planned() && wider.size() > g.size() && wider.overlaps(g)
                })
                .cloned()
                .collect();
            if overlapping.is_empty() || self.host.inflight_of(&wider.members) > 0 {
                continue;
            }
            let (mut group_holds, mut plain_hold, ended_drains) = {
                let mut inner = self.lock();
                if inner.epoch.current != plan_epoch {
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
                        (r.for_form() && r.group() == wider.name)
                            || overlapping
                                .iter()
                                .any(|(og, on, _)| r.is(&og.name, HoldKey::Attempt(*on)))
                    })
                });
                if !all_reservable {
                    continue;
                }
                let mut ended_drains: Vec<(&'static str, String, &'static str, f64)> = Vec::new();
                let mut group_holds: Vec<HeldMembers<'a>> = Vec::new();
                for (og, on, oreason) in &overlapping {
                    let restore = saved_reservations(&inner, &og.members, |_| true);
                    if let Some(since) = inner
                        .reserved
                        .get(og.leader())
                        .filter(|r| r.is(&og.name, HoldKey::Attempt(*on)))
                        .and_then(Reservation::draining_since)
                    {
                        ended_drains.push(("down_drain", og.name.clone(), oreason.as_str(), since));
                    }
                    let hold = Reservation::ReleaseHold { group: og.name.clone(), n: *on };
                    let before_rev = owned_action_id.map(|id| (id, inner.layout_rev));
                    Self::insert_reservation(&mut inner, &og.members, &hold);
                    self.advance_solver_tenure(&mut inner, before_rev);
                    group_holds.push(HeldMembers::new(self, &og.name, hold.key(), restore));
                }
                let mut plain_hold = None;
                if !plain.is_empty() {
                    let restore = saved_reservations(&inner, &plain, |_| true);
                    if let Some(since) = restore
                        .iter()
                        .map(|(_, r)| r)
                        .find(|r| r.for_form() && r.group() == wider.name)
                        .and_then(|r| r.draining_since())
                    {
                        ended_drains.push(("form_drain", wider.name.clone(), "manual", since));
                    }
                    let hold = Reservation::FormHold {
                        group: wider.name.clone(),
                        owner: FormHoldOwner::PreHold,
                    };
                    inner.reserved.extend(plain.iter().map(|m| (m.clone(), hold.clone())));
                    plain_hold = Some(HeldMembers::new(self, &wider.name, HoldKey::PreHold, restore));
                }
                (group_holds, plain_hold, ended_drains)
            };
            // Race-free re-check: if any request entered while we took the lock, dropping the holds
            // automatically restores any prior draining reservations via `HeldMembers::restore`.
            if self.host.inflight_of(&wider.members) > 0 {
                drop(plain_hold);
                drop(group_holds);
                continue;
            }
            group_holds.iter_mut().chain(plain_hold.iter_mut()).for_each(HeldMembers::commit);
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
            handoff_holds.extend(plain_hold);
            pre_held_releases.extend(group_holds.into_iter().map(|h| (h.group.clone(), h)));
        }
    }

    /// Time set aside inside every hold for a rollback: the abort and the poll that confirms it.
    fn cleanup_reserve(&self) -> Duration {
        self.abort_timeout() + POLL_TIMEOUT
    }

    /// A hold that starts now. A formation that follows a release of the same members in one
    /// tick works to the release's budget, so the two legs share one request hold.
    fn hold_budget(&self) -> HoldBudget {
        let hold = if self.config.hold_max_s.is_finite() {
            clamp_duration_s(self.config.hold_max_s)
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

    fn is_handoff_owned(r: &Reservation, handoffs: &[(String, HoldKey)]) -> bool {
        r.draining_since().is_none() && handoffs.iter().any(|(group, key)| r.is(group, *key))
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
        inner.support(backend_name) == Support::Supported
            && inner.polled(backend_name)
            && inner.reserved.get(backend_name).is_none_or(allow_reserved)
            && self.formed_group_of(inner, backend_name).is_none()
            && !self.unresolved(inner, backend_name)
            && self.member_open(inner, b)
    }

    fn non_member_blocker_with(
        &self,
        inner: &SwitchInner,
        g: &SwitchGroup,
        facts: &GroupFacts,
    ) -> Option<Blocker> {
        if facts.prompt {
            return Some(Blocker::Prompt);
        }
        if inner.counter.value().is_none() || !self.switch_on_with_inner(inner) {
            return Some(Blocker::Off);
        }
        if inner.next_wire_n().is_none() {
            return Some(Blocker::Counter);
        }
        if self.group_pinned(inner, &g.name) {
            return Some(Blocker::Pinned);
        }
        if !self.hold_fits_a_formation() {
            return Some(Blocker::Budget);
        }
        let now = (self.clock)();
        if now < inner.group_backoff.get(&g.name).copied().unwrap_or(0.0) {
            return Some(Blocker::Backoff);
        }
        if inner.control.pinned().is_none() && now < inner.calm_until {
            return Some(Blocker::Calm);
        }
        if !facts.cap_ok {
            return Some(Blocker::Cap);
        }
        if facts.blocked {
            return Some(Blocker::Box);
        }
        None
    }

    fn blocker_with_handoff(
        &self,
        inner: &SwitchInner,
        g: &SwitchGroup,
        facts: &GroupFacts,
        handoffs: &[(String, HoldKey)],
    ) -> Option<Blocker> {
        if let Some(reason) = self.non_member_blocker_with(inner, g, facts) {
            return Some(reason);
        }
        if g.members
            .iter()
            .any(|m| !self.member_ready_allowing(inner, m, |r| Self::is_handoff_owned(r, handoffs)))
        {
            return Some(Blocker::State);
        }
        if facts.busy {
            return Some(Blocker::Busy);
        }
        None
    }

    /// What stops `g` from forming now, judged on its own members only.
    fn form_blocker_with_handoff(
        &self,
        g: &SwitchGroup,
        handoffs: &[(String, HoldKey)],
    ) -> Option<Blocker> {
        let facts = self.group_facts(g, &read_all_borrows(&self.layout_dir));
        let inner = self.lock();
        self.blocker_with_handoff(&inner, g, &facts, handoffs)
    }

    fn insert_reservation(inner: &mut SwitchInner, members: &[String], reservation: &Reservation) {
        inner.new_tenure(members);
        for member in members {
            inner.reserved.insert(member.clone(), reservation.clone());
        }
    }

    /// Take `g`'s members out of routing if none is reserved (outside `handoffs`),
    /// `manual_epoch` matches (if given), and none has work in flight.
    fn reserve_for(
        &self,
        g: &SwitchGroup,
        reservation: Reservation,
        expected_epoch: Option<u64>,
        handoffs: &[(String, HoldKey)],
        owned_action_id: Option<u64>,
    ) -> Result<Option<HeldMembers<'_>>, &'static str> {
        let saved = {
            let mut inner = self.lock();
            if inner.superseded(expected_epoch) {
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
            let saved = saved_reservations(&inner, &g.members, |r| Self::is_handoff_owned(r, handoffs));
            let before_rev = owned_action_id.map(|id| (id, inner.layout_rev));
            Self::insert_reservation(&mut inner, &g.members, &reservation);
            self.advance_solver_tenure(&mut inner, before_rev);
            saved
        };
        let held = HeldMembers::new(self, &g.name, reservation.key(), saved);
        Ok((self.host.inflight_of(&g.members) == 0).then_some(held))
    }

    /// In manual mode, drain busy plain-TP1 members of `g` so `g` forms right after their current turn.
    fn poll_or_start_form_drain(
        &self,
        g: &SwitchGroup,
        borrows: &HashSet<String>,
        expected_epoch: u64,
        handoff_keys: &[(String, HoldKey)],
    ) -> FormDrainState<'_> {
        let now = (self.clock)();
        let facts = self.group_facts(g, borrows);
        let (existing_since, can_drain, plain_members, sibling_draining_active) = {
            let inner = self.lock();
            if inner.epoch.current != expected_epoch || inner.formed().contains_key(&g.name) {
                return FormDrainState::NotNeeded;
            }
            let since = g
                .members
                .iter()
                .filter_map(|m| inner.reserved.get(m))
                .find(|r| r.for_form() && r.group() == g.name)
                .and_then(|r| r.draining_since());
            let sibling_draining = g.members.iter().any(|m| {
                self.formed_group_of(&inner, m).is_some()
                    && matches!(
                        inner.reserved.get(m),
                        Some(Reservation::ReleaseDrain { since, .. }) if now - since < self.config.down_drain_s
                    )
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
                            (r.for_form() && r.group() == g.name)
                                || Self::is_handoff_owned(r, handoff_keys)
                        })
                    });
                (since, all_plain_ready, plain, sibling_draining)
            }
        };

        let reserve_plain = |inner: &mut SwitchInner, since: f64| -> bool {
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
            let drain = Reservation::FormDrain { group: g.name.clone(), since };
            Self::insert_reservation(inner, &to_reserve, &drain);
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
                    let mut inner = self.lock();
                    if inner.epoch.current != expected_epoch {
                        return FormDrainState::NotNeeded;
                    }
                    let unreserved: Vec<String> = plain_members
                        .iter()
                        .filter(|m| !inner.reserved.contains_key(*m))
                        .cloned()
                        .collect();
                    if !unreserved.is_empty() {
                        let hold = Reservation::FormHold {
                            group: g.name.clone(),
                            owner: FormHoldOwner::Drain,
                        };
                        Self::insert_reservation(&mut inner, &unreserved, &hold);
                    }
                    inner
                        .reserved
                        .values_mut()
                        .filter(|r| r.for_form() && r.group() == g.name)
                        .for_each(Reservation::settle);
                }
                self.log_drain(
                    "form_drain",
                    &g.name,
                    "end",
                    Some("idle"),
                    Some("manual"),
                    Some(round_ms(now - since)),
                );
                return FormDrainState::Ready(HeldMembers::new(self, &g.name, HoldKey::FormDrain, Vec::new()));
            }
            if now - since >= self.config.down_drain_s && !sibling_draining_active {
                self.end_drain(&g.name, "timeout", Some("manual"), self.config.calm_s);
                return FormDrainState::Draining;
            }
            {
                let mut inner = self.lock();
                if inner.epoch.current == expected_epoch {
                    reserve_plain(&mut inner, since);
                }
            }
            return FormDrainState::Draining;
        }

        if !can_drain || self.host.inflight_of(&g.members) == 0 {
            return FormDrainState::NotNeeded;
        }
        {
            let mut inner = self.lock();
            if inner.epoch.current != expected_epoch {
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
            if now < retry_at || other_reserved || !reserve_plain(&mut inner, now) {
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
        reason: ReleaseReason,
        expected_epoch: Option<u64>,
        wait_idle: &[String],
        owned_action_id: Option<u64>,
    ) -> Result<HeldMembers<'_>, &'static str> {
        let now = (self.clock)();
        let draining_since = {
            let inner = self.lock();
            if inner.superseded(expected_epoch) {
                return Err("superseded:manual");
            }
            inner
                .reserved
                .get(g.leader())
                .filter(|r| r.is(&g.name, HoldKey::Attempt(n)))
                .and_then(Reservation::draining_since)
        };
        let Some(since) = draining_since else {
            if self.host.inflight_of(wait_idle) == 0 {
                let hold = Reservation::ReleaseHold { group: g.name.clone(), n };
                if let Some(held) = self.reserve_for(g, hold, expected_epoch, &[], owned_action_id)? {
                    return Ok(held);
                }
            }
            {
                let mut inner = self.lock();
                if inner.superseded(expected_epoch) {
                    return Err("superseded:manual");
                }
                let taken = g.members.iter().any(|m| inner.reserved.contains_key(m));
                let retry_at = inner.release_retry_at.get(&g.name).copied().unwrap_or(0.0);
                if taken || now < retry_at {
                    return Err("busy");
                }
                let drain = Reservation::ReleaseDrain {
                    group: g.name.clone(),
                    n,
                    since: now,
                    holds_home: reason.is_planned(),
                };
                let before_rev = owned_action_id.map(|id| (id, inner.layout_rev));
                Self::insert_reservation(&mut inner, &g.members, &drain);
                self.advance_solver_tenure(&mut inner, before_rev);
            }
            self.log_drain("down_drain", &g.name, "start", None, Some(reason.as_str()), None);
            self.wake();
            return Err("draining");
        };
        if self.host.inflight_of(wait_idle) == 0 {
            {
                let mut inner = self.lock();
                if inner.superseded(expected_epoch) {
                    return Err("superseded:manual");
                }
                inner
                    .reserved
                    .values_mut()
                    .filter(|r| r.group() == g.name)
                    .for_each(Reservation::settle);
            }
            self.log_drain("down_drain", &g.name, "end", Some("idle"), Some(reason.as_str()), Some(round_ms(now - since)));
            return Ok(HeldMembers::new(self, &g.name, HoldKey::Attempt(n), Vec::new()));
        }
        if now - since < self.config.down_drain_s {
            let released_hold = {
                let mut inner = self.lock();
                if inner.superseded(expected_epoch) {
                    return Err("superseded:manual");
                }
                let want_hold = reason.is_planned();
                let mut flipped_off = false;
                for r in inner.reserved.values_mut().filter(|r| r.is(&g.name, HoldKey::Attempt(n))) {
                    if let Reservation::ReleaseDrain { holds_home, .. } = r {
                        if *holds_home && !want_hold {
                            flipped_off = true;
                        }
                        *holds_home = want_hold;
                    }
                }
                flipped_off
            };
            if released_hold {
                self.wake();
            }
            return Err("draining");
        }
        self.end_drain(&g.name, "timeout", Some(reason.as_str()), self.config.calm_s);
        Err("drain_timeout")
    }

    fn end_drain(&self, group: &str, outcome: &str, reason: Option<&str>, retry_after: f64) {
        let now = (self.clock)();
        let found = {
            let mut inner = self.lock();
            let found = inner
                .reserved
                .values()
                .filter(|r| r.group() == group)
                .find_map(|r| r.draining_since().map(|since| (since, r.for_form())));
            if let Some((_, for_form)) = found {
                inner.reserved.retain(|_, r| r.group() != group);
                if for_form {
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
                        .any(|r| matches!(r, Reservation::ReleaseDrain { .. }))
                    {
                        inner.control.set_step_down(None);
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

    fn cancel_unwanted_drains(&self, releases: &[Release], wanted_form_drains: &HashSet<String>) {
        let draining: Vec<(String, bool)> = {
            let inner = self.lock();
            let mut seen: HashMap<String, bool> = HashMap::new();
            for r in inner.reserved.values().filter(|r| r.draining_since().is_some()) {
                seen.insert(r.group().to_string(), r.for_form());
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

    /// Move a share of active sessions off a cleanly released leader onto the other overlapping
    /// target group leader(s) while members sit in settled `FormHold` (`preimport_open == true`,
    /// `transfer_open == false`). Strictly bounded and fail-soft so formation is never starved.
    async fn rebalance_split_releases(
        &self,
        released_groups: &[(SwitchGroup, HoldBudget)],
        target: &[String],
        plan_epoch: u64,
    ) {
        for (released, budget) in released_groups {
            if self.lock().epoch.current != plan_epoch {
                return;
            }
            let overlapping_targets: Vec<&SwitchGroup> = target
                .iter()
                .filter_map(|name| self.group(name))
                .filter(|tg| tg.overlaps(released))
                .collect();
            if overlapping_targets.len() < 2 {
                continue;
            }
            let src_leader = released.leader();
            let log_split = |to: Option<&str>, moved: u64, elapsed_ms: f64, skipped: Option<&str>| {
                self.host.log_event(json!({
                    "ts": unix_now_s(),
                    "event": "split_rebalance",
                    "group": released.name,
                    "from": src_leader,
                    "to": to,
                    "moved": moved,
                    "elapsed_ms": elapsed_ms,
                    "skipped_reason": skipped,
                }));
            };
            let src_is_target_leader = overlapping_targets
                .iter()
                .any(|tg| tg.leader() == src_leader);
            let mut seen_leaders = HashSet::new();
            let other_leaders: Vec<&BackendSpec> = overlapping_targets
                .iter()
                .map(|tg| tg.leader())
                .filter(|leader| *leader != src_leader && seen_leaders.insert(*leader))
                .filter_map(|leader| self.spec(leader))
                .collect();
            if other_leaders.is_empty() {
                log_split(None, 0, 0.0, Some("no_other_target_leader"));
                continue;
            }
            let form_reserve = self.formation_need() + DRAIN_RESPONSE_MARGIN;
            let spare = budget.spare(form_reserve);
            let hard_cap_s = if self.tuning.preimport_s.is_finite() {
                self.tuning.preimport_s.clamp(0.0, SPLIT_REBALANCE_MAX_S)
            } else {
                0.0
            };
            let hard_cap = Duration::from_secs_f64(hard_cap_s);
            let total_cap = spare.mul_f64(SPLIT_REBALANCE_BUDGET_FRAC).min(hard_cap);
            if total_cap.is_zero() {
                for dst_leader in &other_leaders {
                    log_split(Some(&dst_leader.name), 0, 0.0, Some("budget"));
                }
                continue;
            }
            let deadline = Instant::now() + total_cap;
            let sources = [src_leader.to_string()];
            for (idx, dst_leader) in other_leaders.iter().enumerate() {
                if self.lock().epoch.current != plan_epoch {
                    return;
                }
                let remaining_legs = other_leaders.len() - idx;
                let left = deadline.saturating_duration_since(Instant::now());
                let leg_budget = left.div_f64(remaining_legs as f64);
                let t0 = Instant::now();
                if leg_budget.is_zero() {
                    log_split(Some(&dst_leader.name), 0, 0.0, Some("budget"));
                    continue;
                }
                let denom = remaining_legs + usize::from(src_is_target_leader);
                let fraction = 1.0 / (denom as f64);
                let mover_budget = leg_budget.saturating_sub(Duration::from_millis(25).min(leg_budget / 2));
                let outcome = tokio::time::timeout(
                    leg_budget,
                    self.host.preimport_from_fraction(
                        dst_leader,
                        &sources,
                        mover_budget.as_secs_f64(),
                        fraction,
                    ),
                )
                .await;
                let (moved, skipped_reason) = match outcome {
                    Ok(rep) => {
                        let moved = rep.get("moved").and_then(Value::as_u64).unwrap_or(0);
                        let skipped = if rep.get("error").is_some() {
                            Some("error")
                        } else if rep.get("enabled").and_then(Value::as_bool) == Some(false) {
                            Some("disabled")
                        } else {
                            None
                        };
                        (moved, skipped)
                    }
                    Err(_) => (0, Some("timeout")),
                };
                log_split(Some(&dst_leader.name), moved, elapsed_ms(t0), skipped_reason);
            }
            // Wait boundedly (up to 250ms within spare budget) for any canceled pull's detached
            // RDMA cleanup pin to clear, preserving the safety hold and formation budget if stuck.
            let cleanup_deadline =
                Instant::now() + budget.spare(form_reserve).min(Duration::from_millis(250));
            while self.host.inflight_of(&released.members) > 0 {
                if self.lock().epoch.current != plan_epoch {
                    return;
                }
                let wait_left = cleanup_deadline
                    .saturating_duration_since(Instant::now())
                    .min(budget.spare(form_reserve));
                if wait_left.is_zero() {
                    break;
                }
                tokio::time::sleep(wait_left.min(Duration::from_millis(10))).await;
            }
        }
    }

    /// Drop `g` from the committed layout and discard the credit of `stale` members.
    pub(super) fn forget_group(
        &self,
        g: &SwitchGroup,
        stale: &[String],
        reason: &str,
        owned_action_id: Option<u64>,
    ) {
        let now = (self.clock)();
        {
            let mut inner = self.lock();
            let before_rev = owned_action_id.map(|id| (id, inner.layout_rev));
            if let Some(formed) = inner.formed_mut() {
                formed.remove(&g.name);
            }
            let prev_topo = inner.formed_matrices.remove(&g.name);
            inner.record_tenure(g, prev_topo, now, Some(now), reason);
            self.advance_solver_tenure(&mut inner, before_rev);
            Self::refresh_summary(&mut inner);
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
        reason: ReleaseReason,
        budget: &HoldBudget,
        opts: ReleaseOpts<'a>,
    ) -> (String, Option<HeldMembers<'a>>) {
        let ReleaseOpts {
            expected_epoch,
            keep_held,
            wait_idle,
            pre_held,
            owned_action_id,
        } = opts;
        let held = match pre_held {
            Some(held) => {
                if self.lock().superseded(expected_epoch) {
                    drop(held);
                    return ("superseded:manual".to_string(), None);
                }
                held
            }
            None => match self.hold_for_release(
                g,
                n,
                reason,
                expected_epoch,
                wait_idle,
                owned_action_id,
            ) {
                Ok(held) => held,
                Err(waiting) => {
                    if waiting == "drain_timeout" {
                        let now_s = (self.clock)();
                        let mut inner = self.lock();
                        if owned_action_id.is_some()
                            && inner.active_solver_action.as_ref().map(|a| a.id) == owned_action_id
                        {
                            inner.active_solver_action = None;
                        }
                        self.push_solver_release_outcome(
                            &mut inner,
                            SolverReleaseOutcome::DrainTimeout {
                                group: g.name.clone(),
                                now_s,
                            },
                        );
                    }
                    return (waiting.to_string(), None);
                }
            },
        };
        let t0 = unix_now_s();
        let targets = self.targets(Some(g));
        let Some((leader, followers)) = targets.split_first() else {
            return ("skipped:empty".to_string(), None);
        };
        let from = format!("tp{}", g.size());
        let record = |why: &str| {
            self.finish_record(n, &from, "tp1", reason.as_str(), why, t0, Some(t0), json!({}), None, Some(&g.name));
        };
        let down = || Duration::from_secs_f64(self.tuning.down_s.max(0.1)).min(budget.left());

        let (status, _) = self.command(leader, "tp1", Some(json!({"n": n})), down()).await;
        if status != 200 {
            self.forget_group(g, &g.members, "release_tp1_refused", None);
            self.abort_boxes(&targets, n, false).await;
            self.poll_targets(Some(g)).await;
            drop(held);
            record(&format!("tp1_refused:{status}"));
            self.count_group_failure(g, "tp1 refused", true);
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
        self.forget_group(
            g,
            &stale,
            if missing.is_empty() { "released" } else { "release_partial" },
            owned_action_id,
        );

        let ok = missing.is_empty();
        let kept_hold = if ok && keep_held {
            let mut inner = self.lock();
            inner
                .reserved
                .values_mut()
                .filter(|r| r.is(&g.name, HoldKey::Attempt(n)))
                .for_each(Reservation::keep_for_form);
            Some(held)
        } else {
            drop(held);
            None
        };
        if ok {
            {
                let mut inner = self.lock();
                inner.switches_down = inner.switches_down.saturating_add(1);
                self.push_solver_release_outcome(
                    &mut inner,
                    SolverReleaseOutcome::ReleaseOk {
                        group: g.name.clone(),
                    },
                );
            }
            record("ok");
            ("ok".to_string(), kept_hold)
        } else {
            self.count_group_failure(g, "release", false);
            record(&format!("release:{}", missing.join(",")));
            (format!("partial:{}", missing.join(",")), None)
        }
    }

    /// One formation of `g` from verified TP1, retried once when a member has seen a newer attempt.
    async fn run_form_for(
        &self,
        g: &SwitchGroup,
        shared: Option<HoldBudget>,
        expected_epoch: Option<u64>,
        owned_action_id: Option<u64>,
        handoffs: &[(String, HoldKey)],
        reason: &str,
    ) -> String {
        let mut budget = shared;
        let mut out = self
            .form_once(g, &mut budget, expected_epoch, owned_action_id, handoffs, reason)
            .await;
        if out == "stale" {
            out = self
                .form_once(g, &mut budget, expected_epoch, owned_action_id, handoffs, reason)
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
            let mut inner = self.lock();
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
    pub(super) fn try_commit_group(
        &self,
        g: &SwitchGroup,
        n: u64,
        expected_epoch: Option<u64>,
        formed_topology: Option<FormedTopology>,
        owned_action_id: Option<u64>,
    ) -> bool {
        let now = (self.clock)();
        {
            let mut inner = self.lock();
            if inner.superseded(expected_epoch)
                || inner.control.pinned().is_some_and(|w| g.size() > w)
            {
                return false;
            }
            let before_rev = owned_action_id.map(|id| (id, inner.layout_rev));
            if let Some(formed) = inner.formed_mut() {
                formed.insert(g.name.clone(), n);
            }
            match formed_topology.as_ref() {
                Some(ft) => {
                    inner.formed_matrices.insert(g.name.clone(), ft.clone());
                }
                None => {
                    inner.formed_matrices.remove(&g.name);
                }
            }
            inner.record_tenure(g, formed_topology, now, None, "formed");
            self.advance_solver_tenure(&mut inner, before_rev);
            for member in &g.members {
                inner.recovery.remove(member);
            }
            inner.switches_up = inner.switches_up.saturating_add(1);
            Self::refresh_summary(&mut inner);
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
        owned_action_id: Option<u64>,
        handoffs: &[(String, HoldKey)],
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

        // Never step up automatically on demand from plain TP1 when preimport left warm tagged
        // follower sessions unmoved (`candidates - untagged > moved`); forcing a 200K+ session
        // cold on the leader costs far more than staying in TP1. Skip this gate when `handoffs`
        // is non-empty (already-formed subgroups were released for a 2xTP2 -> TP4 transition) so
        // we never strand the cluster in 4xTP1, and ignore `untagged` (sid-less) keys which
        // cannot be preimported.
        let tagged_candidates = pre
            .get("candidates")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            .saturating_sub(pre.get("untagged").and_then(Value::as_u64).unwrap_or(0));
        let moved = pre.get("moved").and_then(Value::as_u64).unwrap_or(0);
        if reason == "demand"
            && handoffs.is_empty()
            && pre.get("enabled").and_then(Value::as_bool) == Some(true)
            && tagged_candidates > moved
        {
            self.skip_form(g, "preimport_cold", json!({ "preimport": pre }));
            return "skipped:preimport_cold".to_string();
        }

        if let Some(reason) = self.stand_down_reason(g, true) {
            return reason;
        }

        let budget = *shared.get_or_insert_with(|| self.hold_budget());
        let need = self.formation_need();
        if budget.spare(need).is_zero() {
            self.defer_form(g);
            return DEFERRED_BUDGET.to_string();
        }
        let Some(n) = self.lock().next_wire_n() else {
            return "skipped:counter".to_string();
        };
        let forming = Reservation::Forming { group: g.name.clone(), n };
        let mut held = match self.reserve_for(g, forming, expected_epoch, handoffs, owned_action_id) {
            Ok(Some(held)) => held,
            Ok(None) => return "busy".to_string(),
            Err(reason) => return reason.to_string(),
        };
        let t0 = unix_now_s();
        let to = format!("tp{}", g.size());
        if !self.write_switch_n(n) {
            drop(held);
            self.finish_record(n, "tp1", &to, reason, "switch_n", t0, None, json!({}), Some(pre), Some(&g.name));
            self.count_group_failure(g, "switch_n", true);
            return "failed:switch_n".to_string();
        }
        self.lock().last_attempt = n;

        self.quiesce_rdma(&targets, self.quiesce_timeout().min(budget.spare(need))).await;
        let out_of_time = || budget.spare(need).is_zero().then(|| DEFERRED_BUDGET.to_string());
        let mut stood_down = self.stand_down_reason(g, true).or_else(out_of_time);
        let mut t1 = None;
        let mut per_box = serde_json::Map::new();
        let formed = match &stood_down {
            Some(reason) => Err(reason.clone()),
            None => self.form_group(n, Some(g), Some(&budget), &mut t1, &mut per_box).await,
        };
        let (mut why, formed_topology) = match formed {
            Ok(ft) => ("ok".to_string(), ft),
            Err(err) => (err, None),
        };
        if why == "ok" {
            stood_down = self.stand_down_reason(g, false);
        } else if why == DEFERRED_BUDGET {
            stood_down = Some(why.clone());
        }
        if let Some(reason) = &stood_down {
            why = reason.clone();
        }
        if why == "ok"
            && !self.try_commit_group(g, n, expected_epoch, formed_topology, owned_action_id)
        {
            why = "superseded:manual".to_string();
            stood_down = Some(why.clone());
        }
        if why == "ok" {
            held.commit();
        } else {
            self.host.invalidate_prompt_credits(&g.members);
            self.abort_boxes(&targets, n, false).await;
            self.poll_targets(Some(g)).await;
        }
        drop(held);

        self.finish_record(n, "tp1", &to, reason, &why, t0, t1, per_box.into(), Some(pre), Some(&g.name));
        if why == "ok" || stood_down.is_some() || why == "stale" {
            return why;
        }
        self.count_group_failure(g, &why, true);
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
        if let Some(why) = forced {
            return Some(format!("superseded:{}", why.as_str()));
        }
        let now = (self.clock)();
        let (solver_check, expired_drains) = {
            let mut inner = self.lock();
            if !self.solver_active_locked(&inner) {
                (None, Vec::new())
            } else {
                let (validated, expired) = self.validate_active_solver_action_locked(&mut inner, now);
                let out = match validated {
                    None => Some(Some("superseded:demand".to_string())),
                    Some(Err(reason)) => Some(Some(reason.as_str().to_string())),
                    Some(Ok((_, target))) if !target.contains(&g.name) => {
                        Some(Some("superseded:demand".to_string()))
                    }
                    Some(Ok(_)) => Some(None),
                };
                (out, expired)
            }
        };
        self.log_expired_drains(expired_drains, now);
        if let Some(res) = solver_check {
            return res;
        }
        (!self.demand_plan_with_epoch(&borrows).0.contains(&g.name))
            .then_some("superseded:demand".to_string())
    }

    /// Take a single brief `SwitchInner` snapshot for read-only solver consumption.
    ///
    /// Filesystem/lease/sidecar checks run before acquiring `SwitchInner`, and the lock is
    /// dropped before returning so `SolverEngine` is never called under `SwitchInner`.
    pub fn solver_switch_snapshot(&self) -> SwitchSolverSnapshot {
        let borrows = read_all_borrows(&self.layout_dir);
        let parked_set: HashSet<String> = self
            .backends
            .iter()
            .filter(|b| self.parked(&b.name, &borrows))
            .map(|b| b.name.clone())
            .collect();
        let has_active_lease_or_sidecar = !parked_set.is_empty();
        let grouped = self.grouped();
        let load = self.host_load();
        let inner = self.lock();
        let width_floor = self.width_floor_locked(&inner, load);
        let groups = self
            .groups
            .iter()
            .map(|g| {
                let formed = inner.formed().contains_key(&g.name);
                let formed_topology = if formed {
                    inner.formed_matrices.get(&g.name).cloned()
                } else {
                    None
                };
                let room_mib = g
                    .members
                    .iter()
                    .map(|m| inner.report(m).and_then(|r| r.room_mib))
                    .collect::<Option<Vec<u64>>>()
                    .and_then(|vals| vals.into_iter().min());
                let transfer_open = if !grouped {
                    true
                } else {
                    self.member_ready_allowing(&inner, g.leader(), |_| false)
                };
                let healthy = g.members.iter().all(|m| self.member_healthy(&inner, m));
                let leased_or_sidecar = g.members.iter().any(|m| parked_set.contains(m));
                GroupSolverSnapshot {
                    name: g.name.clone(),
                    members: g.members.clone(),
                    leader: g.leader().to_string(),
                    formed,
                    formed_topology,
                    room_mib,
                    transfer_open,
                    healthy,
                    leased_or_sidecar,
                }
            })
            .collect();
        let backend_states = self
            .backends
            .iter()
            .map(|b| {
                let transfer_open = if !grouped {
                    true
                } else {
                    self.member_ready_allowing(&inner, &b.name, |_| false)
                };
                let healthy = if !self.config.enabled || !grouped {
                    true
                } else {
                    self.member_healthy(&inner, &b.name)
                };
                let room_mib = inner.report(&b.name).and_then(|r| r.room_mib);
                (
                    b.name.clone(),
                    BackendSolverSnapshot {
                        tenure: inner.tenure.get(&b.name).copied().unwrap_or(0),
                        unresolved: self.config.enabled && self.unresolved(&inner, &b.name),
                        reserved: inner.reserved.contains_key(&b.name),
                        leased_or_sidecar: parked_set.contains(&b.name),
                        healthy,
                        transfer_open,
                        room_mib,
                    },
                )
            })
            .collect();
        SwitchSolverSnapshot {
            width_floor,
            manual_mode_auto: inner.control.pinned().is_none(),
            manual_epoch: inner.epoch.current,
            layout_rev: inner.layout_rev,
            has_active_lease_or_sidecar,
            member_waiters: inner.member_waiters,
            backend_states,
            groups,
            tenure_history: inner.tenure_history.iter().cloned().collect(),
        }
    }

    pub(super) fn add_group_stats(&self, stats: &mut Value) {
        let borrows = read_all_borrows(&self.layout_dir);
        let facts: Vec<GroupFacts> = self.groups.iter().map(|g| self.group_facts(g, &borrows)).collect();
        let active_sessions = self.host.active_sessions();
        let active_generations = self.host.active_generations();
        let now = (self.clock)();
        let inner = self.lock();
        let live_concurrency = Self::live_concurrency_locked(&inner, active_generations);

        let mut groups = serde_json::Map::new();
        let mut formed = Vec::new();
        let mut up_blocker = None;
        let desired: &[String] = inner.desired.as_ref().map_or(&[], |d| &d.groups);
        for (g, facts) in self.groups.iter().zip(&facts) {
            let n = inner.formed().get(&g.name).copied();
            let blocker = self
                .blocker_with_handoff(&inner, g, facts, &[])
                .map(Blocker::as_str);
            if n.is_some() {
                formed.push(json!({"group": g.name, "members": g.members, "leader": g.leader(), "N": n}));
            } else if up_blocker.is_none() && desired.contains(&g.name) {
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
        obj.insert("desired".to_string(), json!(desired));
        obj.insert("groups".to_string(), Value::Object(groups));
        obj.insert("reserved".to_string(), json!(reserved));
        obj.insert("member_waiters".to_string(), json!(inner.member_waiters));
        obj.insert("prompt_waiters".to_string(), json!(inner.prompt_homes.len()));
        obj.insert("active_sessions".to_string(), json!(active_sessions));
        obj.insert("active_generations".to_string(), json!(active_generations));
        obj.insert("live_concurrency".to_string(), json!(live_concurrency));
        for b in &self.backends {
            let Some(rep) = inner.report(&b.name) else {
                continue;
            };
            if let Some(entry) = obj.get_mut("boxes").and_then(|boxes| boxes.get_mut(self.box_of(b))) {
                entry["group"] = json!(rep.group);
                entry["size"] = json!(rep.size);
            }
        }
    }
}
