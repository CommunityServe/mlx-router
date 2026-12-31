//! 3-tier AdmissionRequest hold queue (owned by V2-U7).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{oneshot, Notify};
use tokio::time::Instant;

use crate::util::{lock_unpoisoned, safe_duration_secs, MAX_SAFE_DURATION_SECS};

use crate::types::{RequestPriority, SwitcherConfig};

/// Normal switch hold budget (seconds).
pub const DEFAULT_HOLD_MAX_S: f64 = 4.5;
/// Step-down drain budget (seconds).
pub const DEFAULT_DOWN_DRAIN_S: f64 = 60.0;
/// Slack added to `down_drain_s` for waiting requests during TP4 -> TP1 drain.
pub const DOWN_SWITCH_SLACK_S: f64 = 15.0;
/// Recovery outage hold budget (seconds).
pub const DEFAULT_RECOVER_HOLD_S: f64 = 120.0;
/// Maximum concurrent recovery waiters before `recover_hold_full`.
pub const DEFAULT_RECOVER_HOLD_MAX: usize = 32;

/// Tier of admission hold request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReqKind {
    /// Request held by TP1<->TP4 switching or TP4 prompt gating (`hold_max_s`, extended to `down_drain_s + 15s` on down drain).
    Switch,
    /// Request held during outage recovery (`recover_hold_s`, capped at `recover_hold_max`).
    Recovery,
}

#[derive(Default)]
struct WaiterSignal {
    released: AtomicBool,
    preempted: AtomicBool,
    notify: Notify,
}

impl WaiterSignal {
    fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.notify.notify_one();
    }

    fn preempt(&self) {
        self.preempted.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

/// What a queued request waits for. Only a switch hold carries a prompt reason.
enum Waiter {
    Switch { prompt_reason: Option<String> },
    Recovery,
}

struct WaiterEntry {
    waiter: Waiter,
    priority: RequestPriority,
    deadline: Instant,
    signal: Arc<WaiterSignal>,
}

impl WaiterEntry {
    fn prompt_reason(&self) -> Option<&str> {
        match &self.waiter {
            Waiter::Switch { prompt_reason } => prompt_reason.as_deref(),
            Waiter::Recovery => None,
        }
    }

    fn is_recovery(&self) -> bool {
        matches!(self.waiter, Waiter::Recovery)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldState {
    Open,
    Holding,
    DownDraining,
}

struct AdmissionInner {
    hold: HoldState,
    next_id: u64,
    waiters: BTreeMap<u64, WaiterEntry>,
}

impl AdmissionInner {
    fn recovery_waiters(&self) -> usize {
        self.waiters.values().filter(|w| w.is_recovery()).count()
    }
}

/// Removes its waiter on every exit path; removing an already released waiter is a no-op.
struct WaiterGuard<'a> {
    queue: &'a AdmissionQueue,
    id: u64,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.queue.lock().waiters.remove(&self.id);
    }
}

/// Non-reentrant 3-tier admission hold queue (`hold_max_s`, `down_drain_s + 15s`, `recover_hold_s`).
///
/// Never holds its internal `std::sync::Mutex` across `.await`.
pub struct AdmissionQueue {
    hold_max_s: f64,
    down_drain_s: f64,
    down_slack_s: f64,
    recover_hold_s: f64,
    recover_hold_max: usize,
    inner: Mutex<AdmissionInner>,
}

impl Default for AdmissionQueue {
    fn default() -> Self {
        Self::new(
            DEFAULT_HOLD_MAX_S,
            DEFAULT_DOWN_DRAIN_S,
            DEFAULT_RECOVER_HOLD_S,
            DEFAULT_RECOVER_HOLD_MAX,
        )
        .expect("default admission budgets must be valid")
    }
}

impl AdmissionQueue {
    /// Construct a new `AdmissionQueue`, validating finite budgets and `recover_hold_s <= 0 || recover_hold_s >= hold_max_s`.
    pub fn new(
        hold_max_s: f64,
        down_drain_s: f64,
        recover_hold_s: f64,
        recover_hold_max: usize,
    ) -> Result<Self, String> {
        if !hold_max_s.is_finite()
            || !down_drain_s.is_finite()
            || !recover_hold_s.is_finite()
        {
            return Err("admission hold budgets must be finite numbers".to_string());
        }
        if recover_hold_s > 0.0 && recover_hold_s < hold_max_s {
            return Err(format!(
                "recover_hold_s ({recover_hold_s}) must be <= 0 or >= hold_max_s ({hold_max_s})"
            ));
        }
        Ok(Self {
            hold_max_s,
            down_drain_s,
            down_slack_s: DOWN_SWITCH_SLACK_S,
            recover_hold_s,
            recover_hold_max,
            inner: Mutex::new(AdmissionInner {
                hold: HoldState::Open,
                next_id: 1,
                waiters: BTreeMap::new(),
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_down_slack_s(mut self, slack_s: f64) -> Self {
        self.down_slack_s = slack_s;
        self
    }

    /// Construct from `SwitcherConfig`.
    pub fn from_config(cfg: &SwitcherConfig) -> Result<Self, String> {
        Self::new(
            cfg.hold_max_s,
            cfg.down_drain_s,
            cfg.recover_hold_s,
            cfg.recover_hold_max,
        )
    }

    /// Total wait budget during a TP4 -> TP1 down drain (`down_drain_s + 15.0`).
    pub fn down_drain_wait_s(&self) -> f64 {
        (self.down_drain_s + self.down_slack_s).max(0.0)
    }

    /// Activate normal switch admission hold. Returns `true` if hold transitioned from inactive to active.
    pub fn begin_hold(&self) -> bool {
        let mut inner = self.lock();
        let was_open = inner.hold == HoldState::Open;
        if was_open {
            inner.hold = HoldState::Holding;
        }
        was_open
    }

    /// Activate admission hold only if not already held and `total_inflight == 0`.
    pub fn begin_hold_if_idle(&self, total_inflight: u64) -> bool {
        let mut inner = self.lock();
        if inner.hold != HoldState::Open || total_inflight > 0 {
            return false;
        }
        inner.hold = HoldState::Holding;
        true
    }

    /// Activate down-drain hold and extend every switch waiter's deadline to at least `now + down_drain_s + 15s`.
    /// Recovery waiters keep their own budget.
    pub fn begin_down_drain(&self) -> bool {
        let mut inner = self.lock();
        let was_draining = inner.hold == HoldState::DownDraining;
        inner.hold = HoldState::DownDraining;
        let floor = Instant::now() + clamp_duration_s(self.down_drain_wait_s());
        for waiter in inner.waiters.values_mut().filter(|w| !w.is_recovery()) {
            waiter.deadline = waiter.deadline.max(floor);
            waiter.signal.notify.notify_one();
        }
        !was_draining
    }

    /// Release all active holds and wake every waiting request (higher priority first).
    pub fn release_all(&self) {
        let mut inner = self.lock();
        inner.hold = HoldState::Open;
        let mut entries: Vec<WaiterEntry> = std::mem::take(&mut inner.waiters).into_values().collect();
        entries.sort_by_key(|entry| std::cmp::Reverse(entry.priority));
        for entry in entries {
            entry.signal.release();
        }
    }

    /// Wake waiting requests to re-evaluate state without clearing the hold flag (higher priority first).
    pub fn notify_all(&self) {
        let inner = self.lock();
        let mut entries: Vec<&WaiterEntry> = inner.waiters.values().collect();
        entries.sort_by_key(|entry| std::cmp::Reverse(entry.priority));
        for entry in entries {
            entry.signal.notify.notify_one();
        }
    }

    fn release_matching(&self, matches: impl Fn(&WaiterEntry) -> bool) {
        let mut to_release = Vec::new();
        self.lock().waiters.retain(|_, entry| {
            let release = matches(entry);
            if release {
                to_release.push((entry.priority, Arc::clone(&entry.signal)));
            }
            !release
        });
        to_release.sort_by_key(|(priority, _)| std::cmp::Reverse(*priority));
        for (_, signal) in to_release {
            signal.release();
        }
    }

    /// Release all waiting prompt-gating requests without clearing an unrelated switch hold.
    pub fn release_prompt_waiters(&self) {
        self.release_matching(|w| w.prompt_reason().is_some());
    }

    /// Release all `ReqKind::Recovery` waiters when a backend opens for recovery.
    pub fn release_recovery(&self) {
        self.release_matching(WaiterEntry::is_recovery);
    }

    fn lock(&self) -> MutexGuard<'_, AdmissionInner> {
        lock_unpoisoned(&self.inner)
    }

    /// Whether a switch hold is currently active.
    pub fn hold_active(&self) -> bool {
        self.lock().hold != HoldState::Open
    }

    /// Whether down-draining extension is currently active.
    pub fn down_draining(&self) -> bool {
        self.lock().hold == HoldState::DownDraining
    }

    /// Number of currently queued waiters.
    pub fn waiter_count(&self) -> usize {
        self.lock().waiters.len()
    }

    /// Number of currently queued `ReqKind::Recovery` waiters.
    pub fn recovery_waiter_count(&self) -> usize {
        self.lock().recovery_waiters()
    }

    /// First active prompt-waiter reason (e.g. `"prompt_limit:..."` or `"ablation"`), if any.
    pub fn active_prompt_reason(&self) -> Option<String> {
        self.lock().waiters.values().find_map(|w| w.prompt_reason().map(String::from))
    }

    /// Snapshot of queue state for `/stats.json`.
    pub fn stats(&self) -> Value {
        let inner = self.lock();
        json!({
            "holding": inner.hold != HoldState::Open,
            "down_draining": inner.hold == HoldState::DownDraining,
            "waiters": inner.waiters.len(),
            "recovery_waiters": inner.recovery_waiters(),
            "hold_max_s": self.hold_max_s,
            "down_drain_s": self.down_drain_s,
            "recover_hold_s": self.recover_hold_s,
            "recover_hold_max": self.recover_hold_max,
        })
    }

    /// Wait for admission under the specified tier budget until released, cancelled, or timed out.
    ///
    /// Returns `Ok(held_ms)` on release, or `Err(reason)` (`"hold_timeout"`, `"recover_hold_full"`, `"client_gone"`).
    pub async fn wait(
        &self,
        req_kind: ReqKind,
        cancel_rx: oneshot::Receiver<()>,
    ) -> Result<u64, String> {
        self.wait_with_prompt(req_kind, None, Some(cancel_rx)).await
    }

    /// Wait for admission with optional prompt-waiter reason and optional cancellation channel.
    pub async fn wait_with_prompt(
        &self,
        req_kind: ReqKind,
        prompt_reason: Option<String>,
        mut cancel_rx: Option<oneshot::Receiver<()>>,
    ) -> Result<u64, String> {
        let has_prompt = prompt_reason.is_some();
        self.wait_with_prompt_while(req_kind, prompt_reason, &mut cancel_rx, || {
            req_kind == ReqKind::Recovery || has_prompt || self.hold_active()
        })
        .await
    }

    /// Wait for admission while `should_wait()` remains `true`, checking `should_wait()` AFTER
    /// registering the waiter (and without holding the queue mutex) to prevent lost wakeups.
    pub async fn wait_with_prompt_while<F>(
        &self,
        req_kind: ReqKind,
        prompt_reason: Option<String>,
        cancel_rx: &mut Option<oneshot::Receiver<()>>,
        should_wait: F,
    ) -> Result<u64, String>
    where
        F: FnMut() -> bool,
    {
        self.wait_with_prompt_while_priority(
            req_kind,
            prompt_reason,
            RequestPriority::Normal,
            cancel_rx,
            should_wait,
        )
        .await
    }

    /// Priority-aware admission wait. Higher-priority recovery waiters can evict a `Low` recovery
    /// waiter when the queue reaches `recover_hold_max`, and release/notify wake higher priorities first.
    pub async fn wait_with_prompt_while_priority<F>(
        &self,
        req_kind: ReqKind,
        prompt_reason: Option<String>,
        priority: RequestPriority,
        cancel_rx: &mut Option<oneshot::Receiver<()>>,
        mut should_wait: F,
    ) -> Result<u64, String>
    where
        F: FnMut() -> bool,
    {
        if client_gone(cancel_rx) {
            return Err("client_gone".to_string());
        }

        if req_kind == ReqKind::Switch && prompt_reason.is_none() && !should_wait() {
            return Ok(0);
        }

        let arrival = Instant::now();
        let (id, signal) = {
            let mut inner = self.lock();

            if req_kind == ReqKind::Recovery {
                if self.recover_hold_s <= 0.0 {
                    return Err("hold_timeout".to_string());
                }
                if inner.recovery_waiters() >= self.recover_hold_max {
                    let evict_id = (priority > RequestPriority::Low).then(|| {
                        inner
                            .waiters
                            .iter()
                            .rev()
                            .find(|(_, w)| w.is_recovery() && w.priority == RequestPriority::Low)
                            .map(|(&wid, _)| wid)
                    }).flatten();
                    if let Some(wid) = evict_id {
                        if let Some(evicted) = inner.waiters.remove(&wid) {
                            evicted.signal.preempt();
                        }
                    } else {
                        return Err("recover_hold_full".to_string());
                    }
                }
            }

            let (budget_s, waiter) = match req_kind {
                ReqKind::Recovery => (self.recover_hold_s, Waiter::Recovery),
                ReqKind::Switch => {
                    let budget_s = if inner.hold == HoldState::DownDraining {
                        self.down_drain_wait_s()
                    } else {
                        self.hold_max_s.max(0.0)
                    };
                    (budget_s, Waiter::Switch { prompt_reason })
                }
            };

            if !budget_s.is_finite() || budget_s <= 0.0 {
                return Err("hold_timeout".to_string());
            }

            let id = inner.next_id;
            inner.next_id = inner.next_id.saturating_add(1);
            let signal = Arc::new(WaiterSignal::default());
            inner.waiters.insert(
                id,
                WaiterEntry {
                    waiter,
                    priority,
                    deadline: arrival + clamp_duration_s(budget_s),
                    signal: signal.clone(),
                },
            );
            (id, signal)
        };

        let _guard = WaiterGuard { queue: self, id };
        let held = || Ok(arrival.elapsed().as_millis() as u64);

        loop {
            if signal.preempted.load(Ordering::Acquire) {
                return Err("preempted_by_higher_priority".to_string());
            }
            // Re-check caller predicate outside the queue lock after waiter registration
            // so concurrent state transitions cannot cause a lost wakeup.
            if signal.released.load(Ordering::Acquire) || !should_wait() {
                return held();
            }

            let deadline = match self.lock().waiters.get(&id) {
                Some(entry) => entry.deadline,
                None => {
                    if signal.preempted.load(Ordering::Acquire) {
                        return Err("preempted_by_higher_priority".to_string());
                    }
                    return held();
                }
            };
            if Instant::now() >= deadline {
                return Err("hold_timeout".to_string());
            }

            tokio::select! {
                _ = signal.notify.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {}
                _ = cancelled(cancel_rx), if cancel_rx.is_some() => {
                    // Consume cancel_rx so callers that re-enter never observe a spent receiver.
                    cancel_rx.take();
                    if signal.preempted.load(Ordering::Acquire) {
                        return Err("preempted_by_higher_priority".to_string());
                    }
                    if signal.released.load(Ordering::Acquire) {
                        return held();
                    }
                    return Err("client_gone".to_string());
                }
            }
        }
    }
}

/// `seconds` as a `Duration`, clamped to the longest wait the runtime accepts.
pub(crate) fn clamp_duration_s(seconds: f64) -> Duration {
    safe_duration_secs(seconds, 0.0, MAX_SAFE_DURATION_SECS)
}

/// Resolves when the client behind `rx` goes away; never without a receiver.
pub(crate) async fn cancelled(rx: &mut Option<oneshot::Receiver<()>>) {
    match rx.as_mut() {
        Some(rx) => {
            let _ = rx.await;
        }
        None => std::future::pending::<()>().await,
    }
}

pub(crate) fn client_gone(rx: &mut Option<oneshot::Receiver<()>>) -> bool {
    rx.as_mut()
        .is_some_and(|rx| !matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_validation_rejects_inverted_recover_hold() {
        assert!(AdmissionQueue::new(1.0, 60.0, 0.5, 32).is_err());
        assert!(AdmissionQueue::new(1.0, 60.0, 1.0, 32).is_ok());
        assert!(AdmissionQueue::new(1.0, 60.0, 0.0, 32).is_ok());
        assert!(AdmissionQueue::new(1.0, 60.0, -1.0, 32).is_ok());
    }

    #[tokio::test]
    async fn switch_hold_expires_at_hold_max_s_and_releases_cleanly() {
        let q = Arc::new(AdmissionQueue::new(0.08, 0.3, 1.0, 4).unwrap());

        // Not held -> immediate Ok(0)
        let (_tx0, rx0) = oneshot::channel();
        assert_eq!(q.wait(ReqKind::Switch, rx0).await, Ok(0));

        // Held and not released -> hold_timeout
        assert!(q.begin_hold());
        let (_tx1, rx1) = oneshot::channel();
        let res = q.wait(ReqKind::Switch, rx1).await;
        assert_eq!(res, Err("hold_timeout".to_string()));
        assert_eq!(q.waiter_count(), 0);

        // Held and released -> Ok(held_ms)
        let (_tx2, rx2) = oneshot::channel();
        let q2 = q.clone();
        let h = tokio::spawn(async move { q2.wait(ReqKind::Switch, rx2).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(q.waiter_count(), 1);
        q.release_all();
        let held = h.await.unwrap().expect("released");
        assert!(held >= 15);
        assert_eq!(q.waiter_count(), 0);
    }

    #[tokio::test]
    async fn begin_down_drain_dynamically_extends_waiters_to_down_drain_plus_slack() {
        // Verify default 60s + 15s = 75s budget and actual deadline extension on active waiter.
        let q_default = Arc::new(AdmissionQueue::default());
        assert!((q_default.down_drain_wait_s() - 75.0).abs() < 1e-6);
        q_default.begin_hold();
        let (_tx0, rx0) = oneshot::channel();
        let qd = q_default.clone();
        let h0 = tokio::spawn(async move { qd.wait(ReqKind::Switch, rx0).await });
        tokio::time::sleep(Duration::from_millis(15)).await;
        let before_deadline = q_default
            .inner
            .lock()
            .unwrap()
            .waiters
            .values()
            .next()
            .unwrap()
            .deadline;
        assert!(q_default.begin_down_drain());
        let after_deadline = q_default
            .inner
            .lock()
            .unwrap()
            .waiters
            .values()
            .next()
            .unwrap()
            .deadline;
        assert!(after_deadline.duration_since(before_deadline) >= Duration::from_secs(69));
        q_default.release_all();
        assert!(h0.await.unwrap().is_ok());

        // Verify live waiter survives past hold_max_s once extended and expires at down_drain + slack.
        let q = Arc::new(
            AdmissionQueue::new(0.06, 0.12, 1.0, 32)
                .unwrap()
                .with_down_slack_s(0.12),
        );
        q.begin_hold();
        let (_tx, rx) = oneshot::channel();
        let q2 = q.clone();
        let handle = tokio::spawn(async move { q2.wait(ReqKind::Switch, rx).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(q.begin_down_drain());

        // Past original hold_max_s (60ms) -> still waiting!
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(q.waiter_count(), 1);
        assert!(!handle.is_finished());

        // Wait past extended deadline (240ms) -> hold_timeout
        let res = handle.await.unwrap();
        assert_eq!(res, Err("hold_timeout".to_string()));
    }

    #[tokio::test]
    async fn begin_down_drain_leaves_recovery_waiter_deadline_alone() {
        let q = Arc::new(AdmissionQueue::new(0.05, 60.0, 0.1, 4).unwrap());
        let (_tx, rx) = oneshot::channel();
        let q2 = q.clone();
        let waiter = tokio::spawn(async move { q2.wait(ReqKind::Recovery, rx).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(q.begin_down_drain());

        let res = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("recovery keeps its own budget");
        assert_eq!(res.unwrap(), Err("hold_timeout".to_string()));
    }

    #[tokio::test]
    async fn recover_hold_max_cap_and_client_gone_cancel() {
        let q = Arc::new(AdmissionQueue::new(0.5, 1.0, 2.0, 3).unwrap());
        let mut handles = Vec::new();
        let mut txs = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = oneshot::channel();
            txs.push(tx);
            let q2 = q.clone();
            handles.push(tokio::spawn(async move { q2.wait(ReqKind::Recovery, rx).await }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(q.recovery_waiter_count(), 3);

        // 4th waiter hits recover_hold_full
        let (_tx_extra, rx_extra) = oneshot::channel();
        assert_eq!(
            q.wait(ReqKind::Recovery, rx_extra).await,
            Err("recover_hold_full".to_string())
        );

        // Cancel waiter 0 -> client_gone
        drop(txs.remove(0));
        assert_eq!(handles.remove(0).await.unwrap(), Err("client_gone".to_string()));
        assert_eq!(q.waiter_count(), 2);

        // Release remaining 2
        q.release_all();
        for h in handles {
            assert!(h.await.unwrap().is_ok());
        }
        assert_eq!(q.waiter_count(), 0);
    }

    #[tokio::test]
    async fn release_prompt_waiters_and_release_recovery_are_selective() {
        let q = Arc::new(AdmissionQueue::new(1.0, 2.0, 2.0, 4).unwrap());
        let (_tx_p, rx_p) = oneshot::channel();
        let (_tx_r, rx_r) = oneshot::channel();

        let qp = q.clone();
        let hp = tokio::spawn(async move {
            qp.wait_with_prompt(ReqKind::Switch, Some("ablation".to_string()), Some(rx_p))
                .await
        });
        let qr = q.clone();
        let hr = tokio::spawn(async move { qr.wait(ReqKind::Recovery, rx_r).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(q.waiter_count(), 2);
        assert_eq!(q.recovery_waiter_count(), 1);

        q.release_prompt_waiters();
        assert!(hp.await.unwrap().is_ok());
        assert_eq!(q.recovery_waiter_count(), 1);
        assert!(!hr.is_finished());

        q.release_recovery();
        assert!(hr.await.unwrap().is_ok());
        assert_eq!(q.waiter_count(), 0);
    }

    #[tokio::test]
    async fn normal_recovery_waiter_preempts_low_priority_when_queue_full() {
        let q = Arc::new(AdmissionQueue::new(1.0, 2.0, 2.0, 1).unwrap());

        let q_low = q.clone();
        let h_low = tokio::spawn(async move {
            let mut rx = None;
            q_low
                .wait_with_prompt_while_priority(
                    ReqKind::Recovery,
                    None,
                    RequestPriority::Low,
                    &mut rx,
                    || true,
                )
                .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(q.recovery_waiter_count(), 1);

        // Another Low waiter is rejected as full
        let mut rx_low2 = None;
        assert_eq!(
            q.wait_with_prompt_while_priority(
                ReqKind::Recovery,
                None,
                RequestPriority::Low,
                &mut rx_low2,
                || true,
            )
            .await,
            Err("recover_hold_full".to_string())
        );

        // Normal waiter preempts the queued Low waiter
        let q_norm = q.clone();
        let h_norm = tokio::spawn(async move {
            let mut rx = None;
            q_norm
                .wait_with_prompt_while_priority(
                    ReqKind::Recovery,
                    None,
                    RequestPriority::Normal,
                    &mut rx,
                    || true,
                )
                .await
        });

        assert_eq!(
            h_low.await.unwrap(),
            Err("preempted_by_higher_priority".to_string())
        );
        assert_eq!(q.recovery_waiter_count(), 1);

        q.release_recovery();
        assert!(h_norm.await.unwrap().is_ok());
        assert_eq!(q.waiter_count(), 0);
    }
}
