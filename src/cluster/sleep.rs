//! Coordinated idle sleep and Wake-on-LAN controller for cluster worker nodes.
//!
//! Keeps the router host awake (e.g. `S1` in `tp1` mode) for zero-latency first-request service
//! while sleeping configured idle worker Studios (`S2`–`S4`) after `idle_timeout_s`. Sleeping
//! worker Studios drops their Thunderbolt 5 links on both ends, cutting both worker draw (~1–2 W)
//! and the awake leader's TB5 PHY overhead (~1.8–2.0 W per link).

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::net::{TcpStream, UdpSocket};
use tokio::process::Command;
use tokio::sync::{watch, Notify};

use crate::cluster::layout::{
    has_sleep_marker, read_sleep_marker_ts, remove_sleep_marker, write_sleep_marker_ts,
};
use crate::types::{unix_now_s, BackendSpec, IdleSleepConfig, IdleSleepNodeConfig};
use crate::util::{lock_unpoisoned, safe_duration_secs};

const DEFAULT_SLEEP_CMD: &str =
    "nohup sh -c 'sleep 1; sudo -n pmset sleepnow' >/dev/null 2>&1 </dev/null &";
const SSH_SLEEP_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAKE_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const TCP_NUDGE_TIMEOUT: Duration = Duration::from_millis(800);
const FAILED_SLEEP_BACKOFF_S: f64 = 60.0;
/// Minimum elapsed time after sleep dispatch completes before an unbroken healthy probe can
/// confirm Awake without first observing the host go down (measured ~12-16 s on M5 Ultra for
/// pmset + TB5 teardown).
pub const SLEEP_SETTLE_GRACE_S: f64 = 20.0;

/// Wall-clock callback (injectable for deterministic unit tests).
pub type SleepClock = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Parse a 6-octet MAC address (`aa:bb:cc:dd:ee:ff` or `aa-bb-cc-dd-ee-ff`).
pub fn parse_mac(raw: &str) -> Result<[u8; 6], String> {
    let trimmed = raw.trim();
    let sep = if trimmed.contains(':') {
        ':'
    } else if trimmed.contains('-') {
        '-'
    } else {
        return Err(format!("invalid MAC address {raw:?}: expected 6 hex octets"));
    };
    let parts: Vec<&str> = trimmed.split(sep).collect();
    if parts.len() != 6 {
        return Err(format!("invalid MAC address {raw:?}: expected 6 hex octets"));
    }
    let mut bytes = [0u8; 6];
    for (idx, part) in parts.iter().enumerate() {
        if part.len() != 2 || !part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("invalid MAC address {raw:?}: bad octet {part:?}"));
        }
        bytes[idx] = u8::from_str_radix(part, 16).expect("validated 2 hex digits");
    }
    if bytes == [0; 6] || bytes == [0xff; 6] {
        return Err(format!(
            "invalid MAC address {raw:?}: all-zero or broadcast MAC not allowed"
        ));
    }
    Ok(bytes)
}

/// Build a standard 102-byte Wake-on-LAN Magic Packet (`6 x 0xFF` followed by `16 x MAC`).
pub fn build_magic_packet(mac: [u8; 6]) -> [u8; 102] {
    let mut pkt = [0u8; 102];
    pkt[..6].fill(0xff);
    for chunk in pkt[6..].chunks_exact_mut(6) {
        chunk.copy_from_slice(&mac);
    }
    pkt
}

/// Validated runtime target derived from `IdleSleepNodeConfig` + `BackendSpec`.
#[derive(Debug, Clone)]
pub struct SleepNodeTarget {
    pub backend: BackendSpec,
    pub box_name: String,
    pub lan_ip: IpAddr,
    pub macs: Vec<[u8; 6]>,
    pub ssh_host: String,
    pub wake_port: u16,
}

impl SleepNodeTarget {
    pub fn from_config(
        backend: BackendSpec,
        cfg: &IdleSleepNodeConfig,
    ) -> Result<Self, String> {
        let lan_ip: IpAddr = cfg
            .lan_ip
            .trim()
            .parse()
            .map_err(|e| format!("invalid lan_ip {:?}: {e}", cfg.lan_ip))?;
        let mut macs = vec![parse_mac(&cfg.mac)?];
        for alt in &cfg.alt_macs {
            let parsed = parse_mac(alt)?;
            if !macs.contains(&parsed) {
                macs.push(parsed);
            }
        }
        let box_name = backend.box_name.clone();
        let ssh_host = cfg
            .ssh_host
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(cfg.lan_ip.trim())
            .to_string();
        Ok(Self {
            backend,
            box_name,
            lan_ip,
            macs,
            ssh_host,
            wake_port: cfg.wake_port,
        })
    }
}

/// Result detail from a sleep dispatch failure.
#[derive(Debug, Clone)]
pub struct SleepSendError {
    /// Sanitized summary safe for unauthenticated `/router.json` and `/stats.json`.
    pub public: String,
    /// Full diagnostic detail for structured server logs only.
    pub detail: String,
    /// True if the remote host may have already received the sleep command (e.g. SSH timeout,
    /// exit 255 transport drop, or signal termination), requiring fail-closed transition to
    /// `Sleeping` rather than rolling back to `Awake`.
    pub indeterminate: bool,
}

/// Pluggable sleep/wake/health transport (real SSH + UDP WoL + TCP nudge in production; mock in tests).
#[async_trait]
pub trait SleepTransport: Send + Sync {
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError>;
    async fn send_wake(
        &self,
        node: &SleepNodeTarget,
        broadcast_addr: Option<Ipv4Addr>,
    ) -> Result<(), String>;
    async fn probe_health(&self, backend: &BackendSpec, timeout: Duration) -> bool;
}

/// Production transport: non-interactive SSH `pmset sleepnow`, UDP WoL Magic Packets, TCP Sleep-Proxy nudge, HTTP `/health`.
#[derive(Debug, Default)]
pub struct SystemSleepTransport;

#[async_trait]
impl SleepTransport for SystemSleepTransport {
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError> {
        let mut cmd = Command::new("ssh");
        cmd.arg("-o")
            .arg("BatchMode=yes")
            .arg("-o")
            .arg("ConnectTimeout=5")
            .arg("-o")
            .arg("StrictHostKeyChecking=yes")
            .arg("-o")
            .arg("ForwardAgent=no")
            .arg("--")
            .arg(&node.ssh_host)
            .arg(DEFAULT_SLEEP_CMD)
            .kill_on_drop(true);
        let output = match tokio::time::timeout(SSH_SLEEP_TIMEOUT, cmd.output()).await {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => {
                return Err(SleepSendError {
                    public: "ssh sleep spawn failed".to_string(),
                    detail: format!("failed to spawn ssh for {}: {e}", node.ssh_host),
                    indeterminate: false,
                });
            }
            Err(_) => {
                return Err(SleepSendError {
                    public: "ssh sleep timed out".to_string(),
                    detail: format!("ssh sleep timed out on {}", node.ssh_host),
                    indeterminate: true,
                });
            }
        };
        if output.status.success() {
            Ok(())
        } else {
            let code = output.status.code();
            let stderr = String::from_utf8_lossy(&output.stderr);
            // SSH exits 255 on transport drop (which can happen after remote sleep started) and
            // None on signal termination; treat both fail-closed as indeterminate.
            let indeterminate = matches!(code, None | Some(255));
            Err(SleepSendError {
                public: match code {
                    Some(c) => format!("ssh sleep failed (exit {c})"),
                    None => "ssh sleep terminated by signal".to_string(),
                },
                detail: format!(
                    "ssh sleep failed on {} (exit {:?}): {}",
                    node.ssh_host,
                    code,
                    stderr.trim()
                ),
                indeterminate,
            })
        }
    }

    async fn send_wake(
        &self,
        node: &SleepNodeTarget,
        broadcast_addr: Option<Ipv4Addr>,
    ) -> Result<(), String> {
        let sock = UdpSocket::bind("0.0.0.0:0")
            .await
            .map_err(|e| format!("wol udp bind failed: {e}"))?;
        let _ = sock.set_broadcast(true);

        let mut destinations: Vec<SocketAddr> = Vec::new();
        if let Some(bcast) = broadcast_addr {
            destinations.push(SocketAddr::new(IpAddr::V4(bcast), 9));
            destinations.push(SocketAddr::new(IpAddr::V4(bcast), 7));
        }
        destinations.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 9));
        destinations.push(SocketAddr::new(node.lan_ip, 9));
        destinations.push(SocketAddr::new(node.lan_ip, 7));

        let mut sent_any = false;
        let mut last_err = None;
        for &mac in &node.macs {
            let pkt = build_magic_packet(mac);
            for &dst in &destinations {
                match sock.send_to(&pkt, dst).await {
                    Ok(_) => sent_any = true,
                    Err(e) => last_err = Some(e.to_string()),
                }
            }
        }

        // Brief TCP connect nudge so macOS Bonjour Sleep Proxy / Wi-Fi tcpkeepalive wakes the host.
        let nudge_addr = SocketAddr::new(node.lan_ip, node.wake_port);
        let _ = tokio::time::timeout(TCP_NUDGE_TIMEOUT, TcpStream::connect(nudge_addr)).await;

        if sent_any {
            Ok(())
        } else {
            Err(last_err.unwrap_or_else(|| "failed to send WoL magic packet".to_string()))
        }
    }

    async fn probe_health(&self, backend: &BackendSpec, timeout: Duration) -> bool {
        crate::router::probe_health(backend, timeout).await.is_ok()
    }
}

/// Host callbacks decoupling `IdleSleepController` from `Router`, `SwitchController`, `SidecarPool`, and `DisplayService`.
pub trait SleepHost: Send + Sync {
    fn total_inflight(&self) -> u64;
    fn active_generations(&self) -> u64;
    fn backend_inflight(&self, backend_name: &str) -> u64;
    fn is_sidecar_active(&self, backend_name: &str) -> bool;
    fn is_borrowed_or_operator_drained(&self, backend_name: &str) -> bool;
    fn is_latch_busy(&self, box_name: &str) -> bool;
    fn is_in_tp1_idle(&self, backend_name: &str) -> bool;
    fn is_multi_node_pinned(&self) -> bool;
    /// Backends other than `excluding` that are up, not operator-drained, and not sidecar-owned.
    fn other_serving_backends(&self, excluding: &str) -> Vec<String>;
    fn wake_switcher(&self);
    fn mark_backend_sleeping(&self, backend_name: &str);
    fn mark_backend_awake(&self, backend_name: &str);
    fn log_event(&self, event: Value);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodePhase {
    Awake,
    Draining,
    Dispatching,
    Sleeping,
    Waking,
    WakeFailed,
}

impl NodePhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Awake => "awake",
            Self::Draining => "draining",
            Self::Dispatching => "dispatching",
            Self::Sleeping => "sleeping",
            Self::Waking => "waking",
            Self::WakeFailed => "wake_failed",
        }
    }

    fn is_barred(self) -> bool {
        self != Self::Awake
    }
}

#[derive(Debug)]
struct NodeState {
    phase: NodePhase,
    since: Option<f64>,
    idle_since: Option<f64>,
    generation: u64,
    ssh_in_flight: bool,
    sleep_dispatched_at: Option<f64>,
    retry_after: Option<f64>,
    last_error: Option<String>,
    wake_done: Arc<Notify>,
}

impl NodeState {
    fn new() -> Self {
        Self {
            phase: NodePhase::Awake,
            since: None,
            idle_since: None,
            generation: 0,
            ssh_in_flight: false,
            sleep_dispatched_at: None,
            retry_after: None,
            last_error: None,
            wake_done: Arc::new(Notify::new()),
        }
    }
}

struct SleepInner {
    nodes: BTreeMap<String, NodeState>,
}

impl SleepInner {
    fn has_awake_other(&self, others: &[String]) -> bool {
        others
            .iter()
            .any(|other| self.nodes.get(other).is_none_or(|st| !st.phase.is_barred()))
    }

    fn reset_all_idle_timers(&mut self) {
        for st in self.nodes.values_mut() {
            st.idle_since = None;
        }
    }
}

/// Manages idle-timeout sleep and on-demand Wake-on-LAN for worker cluster nodes.
pub struct IdleSleepController {
    cfg: IdleSleepConfig,
    layout_dir: PathBuf,
    targets: BTreeMap<String, SleepNodeTarget>,
    broadcast_addr: Option<Ipv4Addr>,
    host: Arc<dyn SleepHost>,
    transport: Arc<dyn SleepTransport>,
    clock: SleepClock,
    sleep_settle_s: f64,
    wake_retry_interval: Duration,
    inner: Mutex<SleepInner>,
    sleeps_total: AtomicU64,
    wakes_total: AtomicU64,
    wake_failures: AtomicU64,
}

impl IdleSleepController {
    pub fn new(
        cfg: IdleSleepConfig,
        layout_dir: PathBuf,
        backends: &[BackendSpec],
        host: Arc<dyn SleepHost>,
        transport: Arc<dyn SleepTransport>,
    ) -> Result<Arc<Self>, String> {
        Self::with_clock_and_timings(
            cfg,
            layout_dir,
            backends,
            host,
            transport,
            Arc::new(unix_now_s),
            SLEEP_SETTLE_GRACE_S,
            WAKE_RETRY_INTERVAL,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_clock_and_timings(
        cfg: IdleSleepConfig,
        layout_dir: PathBuf,
        backends: &[BackendSpec],
        host: Arc<dyn SleepHost>,
        transport: Arc<dyn SleepTransport>,
        clock: SleepClock,
        sleep_settle_s: f64,
        wake_retry_interval: Duration,
    ) -> Result<Arc<Self>, String> {
        let broadcast_addr = match cfg.broadcast_addr.as_deref() {
            Some(raw) => Some(
                raw.trim()
                    .parse::<Ipv4Addr>()
                    .map_err(|e| format!("invalid broadcast_addr {raw:?}: {e}"))?,
            ),
            None => None,
        };
        let by_name: HashMap<&str, &BackendSpec> =
            backends.iter().map(|b| (b.name.as_str(), b)).collect();
        let mut targets = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        for (name, node_cfg) in &cfg.nodes {
            let Some(&backend) = by_name.get(name.as_str()) else {
                return Err(format!(
                    "cluster.idle_sleep.nodes.{name} does not match any configured backend"
                ));
            };
            let target = SleepNodeTarget::from_config(backend.clone(), node_cfg)?;
            targets.insert(name.clone(), target);
            nodes.insert(name.clone(), NodeState::new());
        }
        Ok(Arc::new(Self {
            cfg,
            layout_dir,
            targets,
            broadcast_addr,
            host,
            transport,
            clock,
            sleep_settle_s,
            wake_retry_interval,
            inner: Mutex::new(SleepInner { nodes }),
            sleeps_total: AtomicU64::new(0),
            wakes_total: AtomicU64::new(0),
            wake_failures: AtomicU64::new(0),
        }))
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled && !self.targets.is_empty()
    }

    pub fn is_barred(&self, backend_name: &str) -> bool {
        if !self.enabled() {
            return false;
        }
        let inner = lock_unpoisoned(&self.inner);
        inner
            .nodes
            .get(backend_name)
            .is_some_and(|st| st.phase.is_barred())
    }

    pub fn barred_backends(&self) -> Vec<String> {
        if !self.enabled() {
            return Vec::new();
        }
        let inner = lock_unpoisoned(&self.inner);
        inner
            .nodes
            .iter()
            .filter(|(_, st)| st.phase.is_barred())
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Reconcile persisted `layout_dir/sleep.<name>` markers on startup so restarts preserve
    /// sleeping state (including in-progress teardown inside `sleep_settle_s`) and clear stale
    /// markers only after the settle window has elapsed on a healthy box.
    pub async fn reconcile_on_startup(&self) {
        if !self.enabled() {
            return;
        }
        let now = (self.clock)();
        for (name, target) in &self.targets {
            if !has_sleep_marker(&self.layout_dir, name) {
                continue;
            }
            let marker_ts = read_sleep_marker_ts(&self.layout_dir, name);
            let within_settle =
                marker_ts.is_some_and(|ts| (now - ts) < self.sleep_settle_s);
            let healthy = if within_settle {
                false
            } else {
                self.transport
                    .probe_health(&target.backend, HEALTH_PROBE_TIMEOUT)
                    .await
            };
            if healthy {
                remove_sleep_marker(&self.layout_dir, name);
                self.host.log_event(json!({
                    "ts": (self.clock)(),
                    "event": "idle_sleep_reconcile_awake",
                    "backend": name,
                }));
            } else {
                {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(name) {
                        st.phase = NodePhase::Sleeping;
                        st.since = Some(marker_ts.unwrap_or(now));
                        st.sleep_dispatched_at = within_settle.then_some(marker_ts.unwrap_or(now));
                        st.generation = st.generation.saturating_add(1);
                    }
                }
                self.host.mark_backend_sleeping(name);
                self.host.log_event(json!({
                    "ts": (self.clock)(),
                    "event": "idle_sleep_reconcile_sleeping",
                    "backend": name,
                    "within_settle": within_settle,
                }));
            }
        }
    }

    pub async fn run_until(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        if !self.enabled() {
            return;
        }
        let poll = safe_duration_secs(self.cfg.poll_interval_s, 0.25, 60.0);
        loop {
            if *shutdown.borrow() {
                break;
            }
            self.tick_once().await;
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => break,
                _ = tokio::time::sleep(poll) => {}
            }
        }
    }

    pub async fn tick_once(self: &Arc<Self>) {
        if !self.enabled() {
            return;
        }
        let now = (self.clock)();
        let cluster_busy = self.host.total_inflight() > 0
            || self.host.active_generations() > 0
            || self.host.is_multi_node_pinned();
        if cluster_busy {
            lock_unpoisoned(&self.inner).reset_all_idle_timers();
            return;
        }

        // Snapshot Awake targets, then evaluate per-node blockers outside `self.inner` so
        // sleeping nodes (whose Latch telemetry goes stale) never affect awake nodes AND each
        // awake node resets its own idle timer while blocked by Latch/lease/sidecar work.
        let awake_names: Vec<String> = {
            let inner = lock_unpoisoned(&self.inner);
            inner
                .nodes
                .iter()
                .filter(|(_, st)| st.phase == NodePhase::Awake)
                .map(|(name, _)| name.clone())
                .collect()
        };
        let mut node_blocked: Vec<(String, bool)> = Vec::with_capacity(awake_names.len());
        for name in awake_names {
            let blocked = self.blocker_for_node(&name, true).is_some();
            node_blocked.push((name, blocked));
        }

        let due_targets: Vec<String> = {
            let mut inner = lock_unpoisoned(&self.inner);
            let mut due = Vec::new();
            for (name, blocked) in node_blocked {
                let Some(st) = inner.nodes.get_mut(&name) else {
                    continue;
                };
                if st.phase != NodePhase::Awake {
                    continue;
                }
                if blocked {
                    st.idle_since = None;
                } else {
                    let since = *st.idle_since.get_or_insert(now);
                    if now - since >= self.cfg.idle_timeout_s
                        && st.retry_after.is_none_or(|until| now >= until)
                    {
                        due.push(name);
                    }
                }
            }
            due
        };
        if !due_targets.is_empty() {
            let mut futs = Vec::with_capacity(due_targets.len());
            for name in due_targets {
                let ctl = Arc::clone(self);
                futs.push(tokio::spawn(async move {
                    let _ = ctl.sleep_one(&name, true).await;
                }));
            }
            for handle in futs {
                let _ = handle.await;
            }
        }
    }

    fn blocker_for_node(&self, name: &str, check_cluster_idle: bool) -> Option<String> {
        let target = self.targets.get(name)?;
        if check_cluster_idle
            && (self.host.total_inflight() > 0 || self.host.active_generations() > 0)
        {
            return Some("cluster has inflight requests".to_string());
        }
        if self.host.is_multi_node_pinned() {
            return Some("cluster manual mode pinned to multi-node TP".to_string());
        }
        if self.host.backend_inflight(name) > 0 {
            return Some(format!("{name} has inflight requests"));
        }
        if self.host.is_sidecar_active(name) {
            return Some(format!("{name} is owned by sidecar"));
        }
        if self.host.is_borrowed_or_operator_drained(name) {
            return Some(format!("{name} is borrowed or operator-drained"));
        }
        if self.host.is_latch_busy(&target.box_name) {
            return Some(format!(
                "{} has active or unknown Latch state",
                target.box_name
            ));
        }
        None
    }

    /// Sleep one configured backend node (`Awake -> Draining -> Dispatching -> Sleeping`).
    pub async fn sleep_one(
        self: &Arc<Self>,
        name: &str,
        auto_triggered: bool,
    ) -> Result<(), String> {
        let Some(target) = self.targets.get(name).cloned() else {
            return Err(format!("unknown sleep target {name}"));
        };
        if let Some(reason) = self.blocker_for_node(name, auto_triggered) {
            return Err(reason);
        }

        let others = self.host.other_serving_backends(name);
        let now = (self.clock)();
        let gen = {
            let mut inner = lock_unpoisoned(&self.inner);
            let current_phase = inner
                .nodes
                .get(name)
                .expect("target present in nodes")
                .phase;
            match current_phase {
                NodePhase::Sleeping => return Ok(()),
                NodePhase::Draining | NodePhase::Dispatching => {
                    return Err(format!("{name} is already entering sleep"))
                }
                NodePhase::Waking => return Err(format!("{name} is currently waking")),
                NodePhase::WakeFailed => return Err(format!("{name} is in wake_failed state")),
                NodePhase::Awake => {}
            }
            if !inner.has_awake_other(&others) {
                return Err(format!(
                    "cannot sleep {name}: no other awake serving backend available"
                ));
            }
            let st = inner.nodes.get_mut(name).expect("target present in nodes");
            st.generation = st.generation.saturating_add(1);
            st.phase = NodePhase::Draining;
            st.since = Some(now);
            st.idle_since = None;
            st.retry_after = None;
            st.last_error = None;
            st.generation
        };

        if let Err(err) = write_sleep_marker_ts(&self.layout_dir, name, now) {
            self.abort_drain_to_awake(name, gen, Some("sleep marker write failed".to_string()));
            return Err(format!("failed to write sleep marker for {name}: {err}"));
        }
        // Re-check generation right after writing the marker so a wake that raced with the
        // marker write never leaves a stale sleep.<name> file behind.
        {
            let inner = lock_unpoisoned(&self.inner);
            let still_draining = inner
                .nodes
                .get(name)
                .is_some_and(|st| st.generation == gen && st.phase == NodePhase::Draining);
            if !still_draining {
                drop(inner);
                remove_sleep_marker(&self.layout_dir, name);
                return Err(format!("{name} sleep aborted by concurrent wake"));
            }
        }
        // Wake switcher immediately so forced_release dissolves any TP2/TP4 group involving this node.
        self.host.wake_switcher();

        let drain_budget = safe_duration_secs(self.cfg.drain_timeout_s, 0.5, 300.0);
        let drain_deadline = (self.clock)() + drain_budget.as_secs_f64();
        loop {
            {
                let inner = lock_unpoisoned(&self.inner);
                let unchanged = inner
                    .nodes
                    .get(name)
                    .is_some_and(|st| st.generation == gen && st.phase == NodePhase::Draining);
                if !unchanged {
                    return Err(format!("{name} sleep aborted by concurrent wake"));
                }
            }
            if let Some(reason) = self.blocker_for_node(name, auto_triggered) {
                self.abort_drain_to_awake(name, gen, Some(reason.clone()));
                return Err(format!("{name} sleep aborted during drain: {reason}"));
            }
            if self.host.is_in_tp1_idle(name) {
                break;
            }
            if (self.clock)() >= drain_deadline {
                let reason = format!("{name} did not reach tp1 idle within drain_timeout_s");
                self.abort_drain_to_awake(name, gen, Some(reason.clone()));
                return Err(reason);
            }
            tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
        }

        // Re-verify another serving backend is still awake before committing to SSH dispatch.
        let others_before_ssh = self.host.other_serving_backends(name);
        let dispatch_ts = (self.clock)();
        {
            let mut inner = lock_unpoisoned(&self.inner);
            let still_draining = inner
                .nodes
                .get(name)
                .is_some_and(|st| st.generation == gen && st.phase == NodePhase::Draining);
            if !still_draining {
                return Err(format!("{name} sleep aborted by concurrent wake"));
            }
            if !inner.has_awake_other(&others_before_ssh) {
                drop(inner);
                let reason = format!(
                    "cannot sleep {name}: no other awake serving backend available"
                );
                self.abort_drain_to_awake(name, gen, Some(reason.clone()));
                return Err(reason);
            }
            let st = inner.nodes.get_mut(name).expect("target present in nodes");
            st.phase = NodePhase::Dispatching;
            st.since = Some(dispatch_ts);
            st.ssh_in_flight = true;
            st.sleep_dispatched_at = Some(dispatch_ts);
        }
        let _ = write_sleep_marker_ts(&self.layout_dir, name, dispatch_ts);

        let sleep_res = self.transport.send_sleep(&target).await;
        let finish_ts = (self.clock)();
        match sleep_res {
            Ok(()) => {
                let committed = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    let st = inner.nodes.get_mut(name).expect("target present in nodes");
                    st.ssh_in_flight = false;
                    // Restart settle clock at SSH completion so slow SSH + slow teardown cannot
                    // exhaust sleep_settle_s before the host actually sleeps.
                    st.sleep_dispatched_at = Some(finish_ts);
                    if st.generation == gen && st.phase == NodePhase::Dispatching {
                        st.phase = NodePhase::Sleeping;
                        st.since = Some(finish_ts);
                        st.last_error = None;
                        self.sleeps_total.fetch_add(1, Ordering::Relaxed);
                        true
                    } else {
                        false
                    }
                };
                if !committed {
                    let _ = write_sleep_marker_ts(&self.layout_dir, name, finish_ts);
                    // If a concurrent wake already completed to Awake while writing, clean up.
                    if lock_unpoisoned(&self.inner)
                        .nodes
                        .get(name)
                        .is_some_and(|st| st.phase == NodePhase::Awake)
                    {
                        remove_sleep_marker(&self.layout_dir, name);
                    }
                    return Err(format!("{name} sleep superseded by concurrent wake"));
                }
                let _ = write_sleep_marker_ts(&self.layout_dir, name, finish_ts);
                self.host.mark_backend_sleeping(name);
                self.host.log_event(json!({
                    "ts": finish_ts,
                    "event": "idle_sleep_entered",
                    "backend": name,
                    "box": target.box_name,
                    "auto": auto_triggered,
                }));
                Ok(())
            }
            Err(err) if err.indeterminate => {
                let committed = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    let st = inner.nodes.get_mut(name).expect("target present in nodes");
                    st.ssh_in_flight = false;
                    st.sleep_dispatched_at = Some(finish_ts);
                    if st.generation == gen && st.phase == NodePhase::Dispatching {
                        st.phase = NodePhase::Sleeping;
                        st.since = Some(finish_ts);
                        st.last_error = Some(err.public.clone());
                        true
                    } else {
                        false
                    }
                };
                let _ = write_sleep_marker_ts(&self.layout_dir, name, finish_ts);
                if !committed
                    && lock_unpoisoned(&self.inner)
                        .nodes
                        .get(name)
                        .is_some_and(|st| st.phase == NodePhase::Awake)
                {
                    remove_sleep_marker(&self.layout_dir, name);
                }
                if committed {
                    self.host.mark_backend_sleeping(name);
                }
                self.host.log_event(json!({
                    "ts": finish_ts,
                    "event": "idle_sleep_indeterminate",
                    "backend": name,
                    "box": target.box_name,
                    "error": err.detail,
                }));
                Err(err.public)
            }
            Err(err) => {
                let rolled_back = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    let st = inner.nodes.get_mut(name).expect("target present in nodes");
                    st.ssh_in_flight = false;
                    st.sleep_dispatched_at = None;
                    if st.generation == gen && st.phase == NodePhase::Dispatching {
                        st.phase = NodePhase::Awake;
                        st.since = None;
                        st.retry_after = Some(finish_ts + FAILED_SLEEP_BACKOFF_S);
                        st.last_error = Some(err.public.clone());
                        true
                    } else {
                        false
                    }
                };
                if rolled_back {
                    remove_sleep_marker(&self.layout_dir, name);
                    self.host.wake_switcher();
                }
                self.host.log_event(json!({
                    "ts": finish_ts,
                    "event": "idle_sleep_failed",
                    "backend": name,
                    "box": target.box_name,
                    "error": err.detail,
                }));
                Err(err.public)
            }
        }
    }

    fn abort_drain_to_awake(&self, name: &str, expected_gen: u64, error: Option<String>) {
        let reverted = {
            let mut inner = lock_unpoisoned(&self.inner);
            if let Some(st) = inner.nodes.get_mut(name) {
                if st.generation == expected_gen && st.phase == NodePhase::Draining {
                    st.phase = NodePhase::Awake;
                    st.since = None;
                    st.last_error = error;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if reverted {
            remove_sleep_marker(&self.layout_dir, name);
            self.host.wake_switcher();
        }
    }

    /// Non-blocking wake trigger invoked on incoming traffic (resets idle timers and wakes sleeping nodes).
    pub fn wake_for_request(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() {
            return;
        }
        if !self.cfg.wake_on_request {
            lock_unpoisoned(&self.inner).reset_all_idle_timers();
            return;
        }
        self.wake_nonblocking(target);
    }

    /// Non-blocking wake trigger (used by manual mode pins like `tp2`/`tp4` regardless of `wake_on_request`).
    pub fn wake_nonblocking(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() {
            return;
        }
        lock_unpoisoned(&self.inner).reset_all_idle_timers();
        let names = self.resolve_targets(target);
        for name in names {
            let _ = self.trigger_wake_one(&name, false);
        }
    }

    fn resolve_targets(&self, target: Option<&str>) -> Vec<String> {
        let Some(raw) = target
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        else {
            return self.targets.keys().cloned().collect();
        };
        if self.targets.contains_key(raw) {
            return vec![raw.to_string()];
        }
        self.targets
            .iter()
            .find(|(_, t)| t.box_name == raw)
            .map(|(k, _)| vec![k.clone()])
            .unwrap_or_default()
    }

    fn require_targets(&self, target: Option<&str>) -> Result<Vec<String>, (u16, String)> {
        if !self.enabled() {
            return Err((404, "cluster idle_sleep not enabled".to_string()));
        }
        let names = self.resolve_targets(target);
        if names.is_empty() {
            return Err((
                400,
                format!("unknown sleep target {:?}", target.unwrap_or("all")),
            ));
        }
        Ok(names)
    }

    fn trigger_wake_one(self: &Arc<Self>, name: &str, force_wol: bool) -> Option<Arc<Notify>> {
        let target = self.targets.get(name)?.clone();
        let now = (self.clock)();
        enum Action {
            AlreadyAwake,
            AbortedDrain,
            JoinExisting(Arc<Notify>),
            SpawnNew(u64, Arc<Notify>),
        }
        let action = {
            let mut inner = lock_unpoisoned(&self.inner);
            inner.reset_all_idle_timers();
            let st = inner.nodes.get_mut(name)?;
            match st.phase {
                NodePhase::Awake if !force_wol => Action::AlreadyAwake,
                NodePhase::Awake => {
                    st.generation = st.generation.saturating_add(1);
                    st.phase = NodePhase::Waking;
                    st.since = Some(now);
                    st.sleep_dispatched_at = None;
                    st.last_error = None;
                    st.wake_done = Arc::new(Notify::new());
                    Action::SpawnNew(st.generation, Arc::clone(&st.wake_done))
                }
                NodePhase::Draining => {
                    st.generation = st.generation.saturating_add(1);
                    st.phase = NodePhase::Awake;
                    st.since = None;
                    st.sleep_dispatched_at = None;
                    st.last_error = None;
                    st.wake_done.notify_waiters();
                    Action::AbortedDrain
                }
                NodePhase::Waking => Action::JoinExisting(Arc::clone(&st.wake_done)),
                NodePhase::Dispatching | NodePhase::Sleeping | NodePhase::WakeFailed => {
                    st.generation = st.generation.saturating_add(1);
                    st.phase = NodePhase::Waking;
                    st.since = Some(now);
                    st.last_error = None;
                    st.wake_done = Arc::new(Notify::new());
                    Action::SpawnNew(st.generation, Arc::clone(&st.wake_done))
                }
            }
        };

        match action {
            Action::AlreadyAwake => None,
            Action::AbortedDrain => {
                remove_sleep_marker(&self.layout_dir, name);
                self.host.wake_switcher();
                None
            }
            Action::JoinExisting(notify) => Some(notify),
            Action::SpawnNew(gen, notify) => {
                let ctl = Arc::clone(self);
                let backend_name = name.to_string();
                let waiter = Arc::clone(&notify);
                tokio::spawn(async move {
                    ctl.drive_wake(backend_name, target, gen, notify).await;
                });
                Some(waiter)
            }
        }
    }

    async fn drive_wake(
        &self,
        name: String,
        target: SleepNodeTarget,
        gen: u64,
        notify: Arc<Notify>,
    ) {
        let wake_budget = safe_duration_secs(self.cfg.wake_timeout_s, 1.0, 600.0);
        let deadline = (self.clock)() + wake_budget.as_secs_f64();
        let mut saw_down = false;
        let mut had_send_err = false;
        let mut last_send_detail: Option<String> = None;

        self.host.log_event(json!({
            "ts": (self.clock)(),
            "event": "idle_sleep_wake_started",
            "backend": name,
            "box": target.box_name,
        }));

        loop {
            {
                let inner = lock_unpoisoned(&self.inner);
                let active = inner
                    .nodes
                    .get(&name)
                    .is_some_and(|st| st.generation == gen && st.phase == NodePhase::Waking);
                if !active {
                    notify.notify_waiters();
                    return;
                }
            }

            if let Err(err) = self.transport.send_wake(&target, self.broadcast_addr).await {
                had_send_err = true;
                last_send_detail = Some(err);
            }

            if self
                .transport
                .probe_health(&target.backend, HEALTH_PROBE_TIMEOUT)
                .await
            {
                let now = (self.clock)();
                let (settled, committed) = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(&name) {
                        if st.generation != gen {
                            (true, false)
                        } else {
                            let is_settled = !st.ssh_in_flight
                                && (saw_down
                                    || st
                                        .sleep_dispatched_at
                                        .is_none_or(|t| now - t >= self.sleep_settle_s));
                            if is_settled {
                                st.phase = NodePhase::Awake;
                                st.since = None;
                                st.sleep_dispatched_at = None;
                                st.retry_after = None;
                                st.last_error = None;
                                (true, true)
                            } else {
                                (false, false)
                            }
                        }
                    } else {
                        (true, false)
                    }
                };
                if settled {
                    if committed {
                        remove_sleep_marker(&self.layout_dir, &name);
                        self.wakes_total.fetch_add(1, Ordering::Relaxed);
                        self.host.mark_backend_awake(&name);
                        self.host.wake_switcher();
                        self.host.log_event(json!({
                            "ts": now,
                            "event": "idle_sleep_woke",
                            "backend": name,
                            "box": target.box_name,
                        }));
                    }
                    notify.notify_waiters();
                    return;
                }
            } else {
                saw_down = true;
            }

            if (self.clock)() >= deadline {
                let public_err = if had_send_err {
                    format!(
                        "{name} did not become healthy within {:.0}s (WoL send error)",
                        wake_budget.as_secs_f64()
                    )
                } else {
                    format!(
                        "{name} did not become healthy within {:.0}s after WoL",
                        wake_budget.as_secs_f64()
                    )
                };
                let failed_ts = (self.clock)();
                let committed = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(&name) {
                        if st.generation == gen {
                            st.phase = NodePhase::WakeFailed;
                            st.since = Some(failed_ts);
                            st.last_error = Some(public_err.clone());
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                };
                if committed {
                    self.wake_failures.fetch_add(1, Ordering::Relaxed);
                    self.host.log_event(json!({
                        "ts": failed_ts,
                        "event": "idle_sleep_wake_failed",
                        "backend": name,
                        "box": target.box_name,
                        "error": public_err,
                        "detail": last_send_detail,
                    }));
                }
                notify.notify_waiters();
                return;
            }

            tokio::time::sleep(self.wake_retry_interval).await;
        }
    }

    /// Wake target(s), optionally awaiting completion until `Awake` or `WakeFailed`.
    /// For targets currently in `Awake`, probes non-disruptively in an owned background task and
    /// only transitions to `Waking` (barring) if `/health` fails, so healthy TP groups are never
    /// disturbed and early client disconnect cannot skip later sleeping targets.
    pub async fn wake_targets(
        self: &Arc<Self>,
        target: Option<&str>,
        wait: bool,
    ) -> Result<Value, (u16, String)> {
        let names = self.require_targets(target)?;
        lock_unpoisoned(&self.inner).reset_all_idle_timers();
        let mut waiters: Vec<(String, Arc<Notify>)> = Vec::new();
        let mut awake_probes = Vec::new();
        for name in &names {
            let is_awake = lock_unpoisoned(&self.inner)
                .nodes
                .get(name)
                .is_some_and(|st| st.phase == NodePhase::Awake);
            if is_awake {
                let ctl = Arc::clone(self);
                let backend_name = name.clone();
                awake_probes.push(tokio::spawn(async move {
                    if let Some(t) = ctl.targets.get(&backend_name).cloned() {
                        let _ = ctl.transport.send_wake(&t, ctl.broadcast_addr).await;
                        if ctl
                            .transport
                            .probe_health(&t.backend, HEALTH_PROBE_TIMEOUT)
                            .await
                        {
                            return None;
                        }
                    }
                    ctl.trigger_wake_one(&backend_name, true)
                        .map(|n| (backend_name, n))
                }));
                continue;
            }
            if let Some(notify) = self.trigger_wake_one(name, true) {
                waiters.push((name.clone(), notify));
            }
        }
        if wait {
            for handle in awake_probes {
                if let Ok(Some(w)) = handle.await {
                    waiters.push(w);
                }
            }
            let max_wait = safe_duration_secs(self.cfg.wake_timeout_s + 5.0, 2.0, 610.0);
            for (name, notify) in waiters {
                let notified = notify.notified();
                let still_waking = {
                    let inner = lock_unpoisoned(&self.inner);
                    inner
                        .nodes
                        .get(&name)
                        .is_some_and(|st| st.phase == NodePhase::Waking)
                };
                if still_waking {
                    let _ = tokio::time::timeout(max_wait, notified).await;
                }
            }
        }
        Ok(self.stats())
    }

    /// Manual control endpoint backing `POST /cluster/sleep`.
    pub async fn control(
        self: &Arc<Self>,
        action: &str,
        target: Option<&str>,
        wait: bool,
    ) -> Result<Value, (u16, String)> {
        if !self.enabled() {
            return Err((404, "cluster idle_sleep not enabled".to_string()));
        }
        match action {
            "status" => Ok(self.stats()),
            "wake" => self.wake_targets(target, wait).await,
            "sleep" => {
                let names = self.require_targets(target)?;
                // Spawn each sleep transition on an owned task so client disconnect during
                // POST /cluster/sleep never drops an in-flight SSH sleep mid-transition.
                let mut handles = Vec::with_capacity(names.len());
                for name in names {
                    let ctl = Arc::clone(self);
                    handles.push(tokio::spawn(async move { ctl.sleep_one(&name, false).await }));
                }
                let total = handles.len();
                let mut errors: Vec<String> = Vec::new();
                for handle in handles {
                    match handle.await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => errors.push(err),
                        Err(err) => errors.push(format!("sleep task failed: {err}")),
                    }
                }
                if !errors.is_empty() && errors.len() == total {
                    return Err((409, errors.join("; ")));
                }
                let mut out = self.stats();
                if !errors.is_empty() {
                    out["warnings"] = json!(errors);
                }
                Ok(out)
            }
            other => Err((
                400,
                format!("unsupported action {other:?}; expected \"sleep\", \"wake\", or \"status\""),
            )),
        }
    }

    /// Secret-free snapshot for `/router.json` and `/stats.json`.
    pub fn stats(&self) -> Value {
        let now = (self.clock)();
        let inner = lock_unpoisoned(&self.inner);
        let mut max_idle_for_s: Option<f64> = None;
        let mut nodes = serde_json::Map::new();
        for (name, target) in &self.targets {
            if let Some(st) = inner.nodes.get(name) {
                let node_idle_for_s = st.idle_since.map(|since| (now - since).max(0.0));
                if let Some(d) = node_idle_for_s {
                    max_idle_for_s = Some(max_idle_for_s.map_or(d, |cur| cur.max(d)));
                }
                nodes.insert(
                    name.clone(),
                    json!({
                        "box": target.box_name,
                        "state": st.phase.as_str(),
                        "since": st.since,
                        "idle_for_s": node_idle_for_s,
                        "last_error": st.last_error,
                    }),
                );
            }
        }
        json!({
            "enabled": self.enabled(),
            "idle_timeout_s": self.cfg.idle_timeout_s,
            "idle_for_s": max_idle_for_s,
            "wake_on_request": self.cfg.wake_on_request,
            "sleeps_total": self.sleeps_total.load(Ordering::Relaxed),
            "wakes_total": self.wakes_total.load(Ordering::Relaxed),
            "wake_failures": self.wake_failures.load(Ordering::Relaxed),
            "nodes": nodes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use tempfile::TempDir;

    struct FakeHost {
        all_backends: Vec<String>,
        drained_backends: Mutex<Vec<String>>,
        latch_busy: Mutex<HashMap<String, bool>>,
        marked_sleeping: Mutex<Vec<String>>,
        marked_awake: Mutex<Vec<String>>,
    }

    impl FakeHost {
        fn new() -> Arc<Self> {
            Self::with_backends(vec!["S1", "S2"])
        }

        fn with_backends(names: Vec<&str>) -> Arc<Self> {
            Arc::new(Self {
                all_backends: names.into_iter().map(str::to_string).collect(),
                drained_backends: Mutex::new(Vec::new()),
                latch_busy: Mutex::new(HashMap::new()),
                marked_sleeping: Mutex::new(Vec::new()),
                marked_awake: Mutex::new(Vec::new()),
            })
        }
    }

    impl SleepHost for FakeHost {
        fn total_inflight(&self) -> u64 {
            0
        }
        fn active_generations(&self) -> u64 {
            0
        }
        fn backend_inflight(&self, _backend_name: &str) -> u64 {
            0
        }
        fn is_sidecar_active(&self, _backend_name: &str) -> bool {
            false
        }
        fn is_borrowed_or_operator_drained(&self, backend_name: &str) -> bool {
            lock_unpoisoned(&self.drained_backends)
                .iter()
                .any(|d| d == backend_name)
        }
        fn is_latch_busy(&self, box_name: &str) -> bool {
            *lock_unpoisoned(&self.latch_busy)
                .get(box_name)
                .unwrap_or(&false)
        }
        fn is_in_tp1_idle(&self, _backend_name: &str) -> bool {
            true
        }
        fn is_multi_node_pinned(&self) -> bool {
            false
        }
        fn other_serving_backends(&self, excluding: &str) -> Vec<String> {
            let drained = lock_unpoisoned(&self.drained_backends);
            self.all_backends
                .iter()
                .filter(|b| b.as_str() != excluding && !drained.iter().any(|d| d == *b))
                .cloned()
                .collect()
        }
        fn wake_switcher(&self) {}
        fn mark_backend_sleeping(&self, backend_name: &str) {
            lock_unpoisoned(&self.marked_sleeping).push(backend_name.to_string());
        }
        fn mark_backend_awake(&self, backend_name: &str) {
            lock_unpoisoned(&self.marked_awake).push(backend_name.to_string());
        }
        fn log_event(&self, _event: Value) {}
    }

    struct FakeTransport {
        sleep_calls: Mutex<Vec<String>>,
        wake_calls: Mutex<Vec<String>>,
        healthy: Mutex<HashMap<String, bool>>,
        sleep_err: Mutex<Option<SleepSendError>>,
        wake_heals: AtomicBool,
        sleep_delay: Mutex<Option<Duration>>,
        keep_healthy_after_sleep: AtomicBool,
    }

    impl FakeTransport {
        fn new() -> Arc<Self> {
            let mut healthy = HashMap::new();
            healthy.insert("S2".to_string(), true);
            healthy.insert("S3".to_string(), true);
            Arc::new(Self {
                sleep_calls: Mutex::new(Vec::new()),
                wake_calls: Mutex::new(Vec::new()),
                healthy: Mutex::new(healthy),
                sleep_err: Mutex::new(None),
                wake_heals: AtomicBool::new(true),
                sleep_delay: Mutex::new(None),
                keep_healthy_after_sleep: AtomicBool::new(false),
            })
        }
    }

    #[async_trait]
    impl SleepTransport for FakeTransport {
        async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), SleepSendError> {
            let delay = *lock_unpoisoned(&self.sleep_delay);
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            lock_unpoisoned(&self.sleep_calls).push(node.backend.name.clone());
            if let Some(err) = lock_unpoisoned(&self.sleep_err).clone() {
                return Err(err);
            }
            if !self.keep_healthy_after_sleep.load(Ordering::SeqCst) {
                lock_unpoisoned(&self.healthy).insert(node.backend.name.clone(), false);
            }
            Ok(())
        }

        async fn send_wake(
            &self,
            node: &SleepNodeTarget,
            _broadcast_addr: Option<Ipv4Addr>,
        ) -> Result<(), String> {
            lock_unpoisoned(&self.wake_calls).push(node.backend.name.clone());
            if self.wake_heals.load(Ordering::SeqCst) {
                let currently_healthy = *lock_unpoisoned(&self.healthy)
                    .get(&node.backend.name)
                    .unwrap_or(&false);
                if !currently_healthy {
                    lock_unpoisoned(&self.healthy).insert(node.backend.name.clone(), true);
                }
            }
            Ok(())
        }

        async fn probe_health(&self, backend: &BackendSpec, _timeout: Duration) -> bool {
            *lock_unpoisoned(&self.healthy)
                .get(&backend.name)
                .unwrap_or(&false)
        }
    }

    fn make_backend(name: &str, url: &str, box_name: &str) -> BackendSpec {
        BackendSpec::from_config(&crate::types::BackendConfig {
            name: name.to_string(),
            url: url.to_string(),
            box_name: box_name.to_string(),
            mem_total_gb: Some(256.0),
            chip: None,
            cpu_cores: None,
            gpu_cores: None,
        })
        .unwrap()
    }

    fn make_backends() -> Vec<BackendSpec> {
        vec![
            make_backend("S1", "http://127.0.0.1:11311", "studio1"),
            make_backend("S2", "http://10.254.12.2:11312", "studio2"),
        ]
    }

    fn make_cfg() -> IdleSleepConfig {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            "S2".to_string(),
            IdleSleepNodeConfig {
                lan_ip: "192.168.86.124".to_string(),
                mac: "7c:d6:2c:06:47:e5".to_string(),
                alt_macs: vec!["5e:9b:8c:81:c0:0e".to_string()],
                ssh_host: None,
                wake_port: 22,
            },
        );
        IdleSleepConfig {
            enabled: true,
            idle_timeout_s: 10.0,
            drain_timeout_s: 2.0,
            wake_timeout_s: 5.0,
            poll_interval_s: 1.0,
            broadcast_addr: Some("192.168.86.255".to_string()),
            wake_on_request: true,
            allow_without_latch_guard: false,
            nodes,
        }
    }

    #[test]
    fn parse_mac_and_magic_packet() {
        let mac = parse_mac("7c:d6:2c:06:47:e5").unwrap();
        assert_eq!(mac, [0x7c, 0xd6, 0x2c, 0x06, 0x47, 0xe5]);
        assert_eq!(parse_mac("7C-D6-2C-06-47-E5").unwrap(), mac);
        assert!(parse_mac("00:00:00:00:00:00").is_err());
        assert!(parse_mac("ff:ff:ff:ff:ff:ff").is_err());
        assert!(parse_mac("7c:d6:2c:06:47").is_err());
        assert!(parse_mac("zz:d6:2c:06:47:e5").is_err());

        let pkt = build_magic_packet(mac);
        assert_eq!(pkt.len(), 102);
        assert_eq!(&pkt[..6], &[0xff; 6]);
        for chunk in pkt[6..].chunks_exact(6) {
            assert_eq!(chunk, &mac);
        }
    }

    #[tokio::test]
    async fn auto_sleep_and_wake_lifecycle() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0f64));
        let clock: SleepClock = {
            let now_c = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now_c))
        };
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            clock,
            6.0,
            Duration::from_millis(10),
        )
        .unwrap();

        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"));
        assert!(lock_unpoisoned(&transport.sleep_calls).is_empty());

        *lock_unpoisoned(&now) = 1011.0;
        ctl.tick_once().await;
        assert!(ctl.is_barred("S2"));
        assert!(has_sleep_marker(dir.path(), "S2"));
        assert_eq!(lock_unpoisoned(&transport.sleep_calls).as_slice(), &["S2"]);
        assert_eq!(lock_unpoisoned(&host.marked_sleeping).as_slice(), &["S2"]);
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));

        *lock_unpoisoned(&now) = 1020.0;
        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert!(!ctl.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
        assert_eq!(res["wakes_total"], json!(1));
        assert_eq!(lock_unpoisoned(&host.marked_awake).as_slice(), &["S2"]);
        assert!(!lock_unpoisoned(&transport.wake_calls).is_empty());
    }

    #[tokio::test]
    async fn latch_busy_blocks_auto_and_manual_sleep() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0f64));
        let clock: SleepClock = {
            let now_c = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now_c))
        };
        let host = FakeHost::new();
        lock_unpoisoned(&host.latch_busy).insert("studio2".to_string(), true);
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            clock,
            6.0,
            Duration::from_millis(10),
        )
        .unwrap();

        ctl.tick_once().await;
        *lock_unpoisoned(&now) = 1050.0;
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"));
        assert!(lock_unpoisoned(&transport.sleep_calls).is_empty());

        let err = ctl.control("sleep", Some("S2"), false).await.unwrap_err();
        assert_eq!(err.0, 409);
        assert!(err.1.contains("Latch"));

        // Once Latch finishes after > idle_timeout_s, S2 must wait a FULL idle_timeout_s
        // before auto-sleeping (never sleeping in the first gap between Latch jobs).
        lock_unpoisoned(&host.latch_busy).insert("studio2".to_string(), false);
        *lock_unpoisoned(&now) = 1055.0;
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"), "must not sleep on first tick after Latch clears");
        *lock_unpoisoned(&now) = 1064.0;
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"), "must wait full 10s idle_timeout_s after Latch clears");
        *lock_unpoisoned(&now) = 1066.0;
        ctl.tick_once().await;
        assert!(ctl.is_barred("S2"), "must sleep once full idle_timeout_s elapses after Latch clears");
    }

    #[tokio::test]
    async fn sleeping_node_stale_latch_does_not_block_other_awake_nodes() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0f64));
        let clock: SleepClock = {
            let now_c = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now_c))
        };
        let backends = vec![
            make_backend("S1", "http://127.0.0.1:11311", "studio1"),
            make_backend("S2", "http://10.254.12.2:11312", "studio2"),
            make_backend("S3", "http://10.254.13.3:11313", "studio3"),
        ];
        let mut cfg = make_cfg();
        cfg.nodes.insert(
            "S3".to_string(),
            IdleSleepNodeConfig {
                lan_ip: "192.168.86.103".to_string(),
                mac: "c6:f2:6a:26:e7:5b".to_string(),
                alt_macs: vec![],
                ssh_host: None,
                wake_port: 22,
            },
        );
        let host = FakeHost::with_backends(vec!["S1", "S2", "S3"]);
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock_and_timings(
            cfg,
            dir.path().to_path_buf(),
            &backends,
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            clock,
            6.0,
            Duration::from_millis(10),
        )
        .unwrap();

        // Put S2 to sleep first, then simulate S2's display agent going stale (latch_busy = true).
        ctl.sleep_one("S2", false).await.unwrap();
        lock_unpoisoned(&host.latch_busy).insert("studio2".to_string(), true);

        ctl.tick_once().await;
        *lock_unpoisoned(&now) = 1020.0;
        ctl.tick_once().await;
        assert!(ctl.is_barred("S3"), "S3 must auto-sleep even while S2 is sleeping with stale Latch");
    }

    #[tokio::test]
    async fn runtime_guard_refuses_to_sleep_last_serving_backend() {
        let dir = TempDir::new().unwrap();
        let backends = vec![
            make_backend("S1", "http://127.0.0.1:11311", "studio1"),
            make_backend("S2", "http://10.254.12.2:11312", "studio2"),
            make_backend("S3", "http://10.254.13.3:11313", "studio3"),
        ];
        let mut cfg = make_cfg();
        cfg.nodes.insert(
            "S3".to_string(),
            IdleSleepNodeConfig {
                lan_ip: "192.168.86.103".to_string(),
                mac: "c6:f2:6a:26:e7:5b".to_string(),
                alt_macs: vec![],
                ssh_host: None,
                wake_port: 22,
            },
        );
        let host = FakeHost::with_backends(vec!["S1", "S2", "S3"]);
        lock_unpoisoned(&host.drained_backends).push("S1".to_string());
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::new(
            cfg,
            dir.path().to_path_buf(),
            &backends,
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
        )
        .unwrap();

        // With S1 drained, S2 can sleep because S3 is still awake, then S3 must refuse to sleep.
        ctl.sleep_one("S2", false).await.unwrap();
        let err = ctl.sleep_one("S3", false).await.unwrap_err();
        assert!(err.contains("no other awake serving backend"), "got: {err}");
        assert!(!ctl.is_barred("S3"));
    }

    #[tokio::test]
    async fn reconcile_on_startup_honors_settle_window_and_clears_old_awake_marker() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1005.0f64));
        let clock: SleepClock = {
            let now_c = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now_c))
        };
        // Marker written 5 s ago (within 20 s settle window): even though /health is still 200,
        // startup reconcile must adopt Sleeping and NOT delete the marker.
        write_sleep_marker_ts(dir.path(), "S2", 1000.0).unwrap();

        let host = FakeHost::new();
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::clone(&clock),
            20.0,
            Duration::from_millis(10),
        )
        .unwrap();
        ctl.reconcile_on_startup().await;
        assert!(ctl.is_barred("S2"));
        assert!(has_sleep_marker(dir.path(), "S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));

        // Past the 20 s settle window, a healthy box clears the stale marker.
        *lock_unpoisoned(&now) = 1030.0;
        let ctl2 = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            clock,
            20.0,
            Duration::from_millis(10),
        )
        .unwrap();
        ctl2.reconcile_on_startup().await;
        assert!(!ctl2.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
    }

    #[tokio::test]
    async fn ssh_failure_rolls_back_sets_backoff_and_sanitizes_public_error() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0f64));
        let clock: SleepClock = {
            let now_c = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now_c))
        };
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 1)".to_string(),
            detail: "sudo: password required (secret-path)".to_string(),
            indeterminate: false,
        });
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            clock,
            6.0,
            Duration::from_millis(10),
        )
        .unwrap();

        let err = ctl.sleep_one("S2", false).await.unwrap_err();
        assert_eq!(err, "ssh sleep failed (exit 1)");
        assert!(!ctl.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
        let last_err = ctl.stats()["nodes"]["S2"]["last_error"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(!last_err.contains("secret-path"));

        // Auto-sleep must respect backoff and not hammer SSH every poll tick.
        ctl.tick_once().await;
        *lock_unpoisoned(&now) = 1020.0;
        ctl.tick_once().await;
        assert_eq!(lock_unpoisoned(&transport.sleep_calls).len(), 1);
    }

    #[tokio::test]
    async fn indeterminate_ssh_error_fails_closed_to_sleeping() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 255)".to_string(),
            detail: "connection closed by remote host".to_string(),
            indeterminate: true,
        });
        let ctl = IdleSleepController::new(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
        )
        .unwrap();

        let err = ctl.sleep_one("S2", false).await.unwrap_err();
        assert!(err.contains("exit 255"));
        assert!(ctl.is_barred("S2"));
        assert!(has_sleep_marker(dir.path(), "S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));
    }

    #[tokio::test]
    async fn wake_timeout_transitions_to_wake_failed_and_keeps_barred() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        transport.wake_heals.store(false, Ordering::SeqCst);
        let mut cfg = make_cfg();
        cfg.wake_timeout_s = 1.0;
        let ctl = IdleSleepController::with_clock_and_timings(
            cfg,
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::new(unix_now_s),
            0.1,
            Duration::from_millis(25),
        )
        .unwrap();

        ctl.sleep_one("S2", false).await.unwrap();
        let stats = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert!(ctl.is_barred("S2"));
        assert_eq!(stats["nodes"]["S2"]["state"], json!("wake_failed"));
        assert_eq!(stats["wake_failures"], json!(1));
    }

    #[tokio::test]
    async fn wake_during_slow_ssh_restarts_settle_clock_on_ssh_return() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_delay) = Some(Duration::from_millis(120));
        transport
            .keep_healthy_after_sleep
            .store(true, Ordering::SeqCst);
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::new(unix_now_s),
            0.15,
            Duration::from_millis(15),
        )
        .unwrap();

        let ctl_c = Arc::clone(&ctl);
        let sleep_task = tokio::spawn(async move { ctl_c.sleep_one("S2", false).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Wake lands while SSH is still in flight; drive_wake must wait for SSH to finish
        // AND for the restarted 150 ms settle window (or down probe) before committing Awake.
        ctl.wake_for_request(Some("S2"));
        let _ = sleep_task.await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(ctl.is_barred("S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], json!("waking"));

        // Host finally enters sleep, then next WoL wakes it cleanly.
        lock_unpoisoned(&transport.healthy).insert("S2".to_string(), false);
        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
        assert!(!ctl.is_barred("S2"));
    }

    #[tokio::test]
    async fn explicit_wake_from_awake_still_sends_wol_and_probes() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        lock_unpoisoned(&transport.healthy).insert("S2".to_string(), false);
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::new(unix_now_s),
            0.1,
            Duration::from_millis(15),
        )
        .unwrap();

        // Even from Awake, manual POST /cluster/sleep wake sends WoL and restores a down box.
        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
        assert!(!lock_unpoisoned(&transport.wake_calls).is_empty());
    }

    #[tokio::test]
    async fn cancelled_control_sleep_mid_ssh_still_completes_and_wakes_with_wol() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_delay) = Some(Duration::from_millis(120));
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::new(unix_now_s),
            0.1,
            Duration::from_millis(15),
        )
        .unwrap();

        let ctl_c = Arc::clone(&ctl);
        let req_handle = tokio::spawn(async move { ctl_c.control("sleep", Some("S2"), false).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        req_handle.abort();
        let _ = req_handle.await;

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(ctl.is_barred("S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], json!("sleeping"));

        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
        assert!(!lock_unpoisoned(&transport.wake_calls).is_empty());
    }

    #[tokio::test]
    async fn concurrent_wake_during_failed_ssh_never_marks_awake_node_down() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_delay) = Some(Duration::from_millis(80));
        *lock_unpoisoned(&transport.sleep_err) = Some(SleepSendError {
            public: "ssh sleep failed (exit 1)".to_string(),
            detail: "sudo failed".to_string(),
            indeterminate: false,
        });
        let ctl = IdleSleepController::with_clock_and_timings(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            Arc::clone(&host) as Arc<dyn SleepHost>,
            Arc::clone(&transport) as Arc<dyn SleepTransport>,
            Arc::new(unix_now_s),
            0.05,
            Duration::from_millis(15),
        )
        .unwrap();

        let ctl_c = Arc::clone(&ctl);
        let sleep_task = tokio::spawn(async move { ctl_c.sleep_one("S2", false).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        ctl.wake_for_request(Some("S2"));
        let _ = sleep_task.await;

        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], json!("awake"));
        assert!(lock_unpoisoned(&host.marked_sleeping).is_empty());
    }
}
