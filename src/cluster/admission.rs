//! 3-tier AdmissionRequest hold queue (owned by V2-U7).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{oneshot, Notify};
use tokio::time::Instant;

use crate::types::SwitcherConfig;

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

struct WaiterSignal {
    released: AtomicBool,
    notify: Notify,
}

impl WaiterSignal {
    fn new() -> Self {
        Self {
            released: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }
}

struct WaiterEntry {
    kind: ReqKind,
    deadline: Instant,
    prompt_reason: Option<String>,
    signal: Arc<WaiterSignal>,
}

struct AdmissionInner {
    hold: bool,
    down_draining: bool,
    next_id: u64,
    waiters: BTreeMap<u64, WaiterEntry>,
}

struct WaiterGuard<'a> {
    queue: &'a AdmissionQueue,
    id: u64,
    active: bool,
}

impl<'a> WaiterGuard<'a> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut inner = self.queue.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.waiters.remove(&self.id);
        }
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
                hold: false,
                down_draining: false,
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
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let was_held = inner.hold;
        inner.hold = true;
        !was_held
    }

    /// Activate admission hold only if not already held and `total_inflight == 0`.
    pub fn begin_hold_if_idle(&self, total_inflight: u64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.hold || total_inflight > 0 {
            return false;
        }
        inner.hold = true;
        true
    }

    /// Activate down-drain hold and dynamically extend all active waiters' deadlines to at least `now + down_drain_s + 15s`.
    pub fn begin_down_drain(&self) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let was_draining = inner.down_draining;
        inner.hold = true;
        inner.down_draining = true;
        let floor = Instant::now() + Duration::from_secs_f64(self.down_drain_wait_s().min(86400.0 * 365.0));
        for waiter in inner.waiters.values_mut() {
            if waiter.deadline < floor {
                waiter.deadline = floor;
            }
            waiter.signal.notify.notify_one();
        }
        !was_draining
    }

    /// Release all active holds and wake every waiting request.
    pub fn release_all(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.hold = false;
        inner.down_draining = false;
        let waiters = std::mem::take(&mut inner.waiters);
        drop(inner);
        for (_, entry) in waiters {
            entry.signal.released.store(true, Ordering::Release);
            entry.signal.notify.notify_one();
        }
    }

    /// Wake waiting requests to re-evaluate state without clearing the hold flag.
    pub fn notify_all(&self) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for entry in inner.waiters.values() {
            entry.signal.notify.notify_one();
        }
    }

    /// Release all waiting prompt-gating requests without clearing an unrelated switch hold.
    pub fn release_prompt_waiters(&self) {
        let mut released = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<u64> = inner
                .waiters
                .iter()
                .filter(|(_, w)| w.prompt_reason.is_some())
                .map(|(&id, _)| id)
                .collect();
            for id in ids {
                if let Some(entry) = inner.waiters.remove(&id) {
                    released.push(entry);
                }
            }
        }
        for entry in released {
            entry.signal.released.store(true, Ordering::Release);
            entry.signal.notify.notify_one();
        }
    }

    /// Release all `ReqKind::Recovery` waiters when a backend opens for recovery.
    pub fn release_recovery(&self) {
        let mut released = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<u64> = inner
                .waiters
                .iter()
                .filter(|(_, w)| w.kind == ReqKind::Recovery)
                .map(|(&id, _)| id)
                .collect();
            for id in ids {
                if let Some(entry) = inner.waiters.remove(&id) {
                    released.push(entry);
                }
            }
        }
        for entry in released {
            entry.signal.released.store(true, Ordering::Release);
            entry.signal.notify.notify_one();
        }
    }

    /// Whether a switch hold is currently active.
    pub fn hold_active(&self) -> bool {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).hold
    }

    /// Whether down-draining extension is currently active.
    pub fn down_draining(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .down_draining
    }

    /// Number of currently queued waiters.
    pub fn waiter_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiters
            .len()
    }

    /// Number of currently queued `ReqKind::Recovery` waiters.
    pub fn recovery_waiter_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiters
            .values()
            .filter(|w| w.kind == ReqKind::Recovery)
            .count()
    }

    /// First active prompt-waiter reason (e.g. `"prompt_limit:..."` or `"ablation"`), if any.
    pub fn active_prompt_reason(&self) -> Option<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiters
            .values()
            .find_map(|w| w.prompt_reason.clone())
    }

    /// Snapshot of queue state for `/stats.json`.
    pub fn stats(&self) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let recovery_waiters = inner
            .waiters
            .values()
            .filter(|w| w.kind == ReqKind::Recovery)
            .count();
        json!({
            "holding": inner.hold,
            "down_draining": inner.down_draining,
            "waiters": inner.waiters.len(),
            "recovery_waiters": recovery_waiters,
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
        mut should_wait: F,
    ) -> Result<u64, String>
    where
        F: FnMut() -> bool,
    {
        if let Some(rx) = cancel_rx.as_mut() {
            match rx.try_recv() {
                Ok(()) | Err(oneshot::error::TryRecvError::Closed) => {
                    return Err("client_gone".to_string());
                }
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }

        if req_kind == ReqKind::Switch && prompt_reason.is_none() && !should_wait() {
            return Ok(0);
        }

        let arrival = Instant::now();
        let (id, signal) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());

            if req_kind == ReqKind::Recovery {
                if self.recover_hold_s <= 0.0 {
                    return Err("hold_timeout".to_string());
                }
                let recovery_count = inner
                    .waiters
                    .values()
                    .filter(|w| w.kind == ReqKind::Recovery)
                    .count();
                if recovery_count >= self.recover_hold_max {
                    return Err("recover_hold_full".to_string());
                }
            }

            let budget_s = match req_kind {
                ReqKind::Recovery => self.recover_hold_s,
                ReqKind::Switch => {
                    if inner.down_draining {
                        self.down_drain_wait_s()
                    } else {
                        self.hold_max_s.max(0.0)
                    }
                }
            };

            if !budget_s.is_finite() || budget_s <= 0.0 {
                return Err("hold_timeout".to_string());
            }

            let clamped_budget = Duration::from_secs_f64(budget_s.min(86400.0 * 365.0));
            let deadline = arrival + clamped_budget;
            let id = inner.next_id;
            inner.next_id = inner.next_id.saturating_add(1);
            let signal = Arc::new(WaiterSignal::new());
            inner.waiters.insert(
                id,
                WaiterEntry {
                    kind: req_kind,
                    deadline,
                    prompt_reason,
                    signal: signal.clone(),
                },
            );
            (id, signal)
        };

        let mut guard = WaiterGuard {
            queue: self,
            id,
            active: true,
        };

        loop {
            if signal.released.load(Ordering::Acquire) {
                guard.disarm();
                return Ok(arrival.elapsed().as_millis() as u64);
            }

            // Re-check caller predicate outside the queue lock after waiter registration
            // so concurrent state transitions cannot cause a lost wakeup.
            if !should_wait() {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                inner.waiters.remove(&id);
                guard.disarm();
                return Ok(arrival.elapsed().as_millis() as u64);
            }

            let deadline = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if signal.released.load(Ordering::Acquire) {
                    inner.waiters.remove(&id);
                    guard.disarm();
                    return Ok(arrival.elapsed().as_millis() as u64);
                }
                match inner.waiters.get(&id) {
                    Some(entry) => {
                        if Instant::now() >= entry.deadline {
                            inner.waiters.remove(&id);
                            guard.disarm();
                            return Err("hold_timeout".to_string());
                        }
                        entry.deadline
                    }
                    None => {
                        guard.disarm();
                        return Ok(arrival.elapsed().as_millis() as u64);
                    }
                }
            };

            tokio::select! {
                _ = signal.notify.notified() => {
                    continue;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    continue;
                }
                _ = wait_cancel(cancel_rx.as_mut()), if cancel_rx.is_some() => {
                    // Consume cancel_rx so callers that re-enter never observe a spent receiver.
                    cancel_rx.take();
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.waiters.remove(&id);
                    guard.disarm();
                    if signal.released.load(Ordering::Acquire) {
                        return Ok(arrival.elapsed().as_millis() as u64);
                    }
                    return Err("client_gone".to_string());
                }
            }
        }
    }
}

async fn wait_cancel(rx: Option<&mut oneshot::Receiver<()>>) {
    if let Some(r) = rx {
        let _ = r.await;
    } else {
        std::future::pending::<()>().await;
    }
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
}
