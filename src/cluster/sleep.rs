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
use http::Method;
use serde_json::{json, Value};
use tokio::net::{TcpStream, UdpSocket};
use tokio::process::Command;
use tokio::sync::{watch, Notify};

use crate::cluster::layout::{has_sleep_marker, remove_sleep_marker, write_sleep_marker};
use crate::types::{unix_now_s, BackendSpec, IdleSleepConfig, IdleSleepNodeConfig};
use crate::util::{http_raw_request, lock_unpoisoned, safe_duration_secs, HttpRawReq};

const DEFAULT_SLEEP_CMD: &str =
    "nohup sh -c 'sleep 1; sudo -n pmset sleepnow' >/dev/null 2>&1 </dev/null &";
const SSH_SLEEP_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAKE_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const TCP_NUDGE_TIMEOUT: Duration = Duration::from_millis(800);

/// Monotonic wall-clock callback (injectable for deterministic unit tests).
pub type SleepClock = Arc<dyn Fn() -> f64 + Send + Sync>;

pub fn default_sleep_clock() -> SleepClock {
    Arc::new(unix_now_s)
}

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
        bytes[idx] = u8::from_str_radix(part, 16)
            .map_err(|_| format!("invalid MAC address {raw:?}: bad octet {part:?}"))?;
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
    pub sleep_cmd: String,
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
        let box_name = cfg
            .r#box
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| backend.box_name.clone());
        let ssh_host = cfg
            .ssh_host
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(cfg.lan_ip.trim())
            .to_string();
        let sleep_cmd = cfg
            .sleep_cmd
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_SLEEP_CMD)
            .to_string();
        Ok(Self {
            backend,
            box_name,
            lan_ip,
            macs,
            ssh_host,
            wake_port: cfg.wake_port,
            sleep_cmd,
        })
    }
}

/// Pluggable sleep/wake/health transport (real SSH + UDP WoL + TCP nudge in production; mock in tests).
#[async_trait]
pub trait SleepTransport: Send + Sync {
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), String>;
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
    async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), String> {
        let mut cmd = Command::new("ssh");
        cmd.arg("-o")
            .arg("BatchMode=yes")
            .arg("-o")
            .arg("ConnectTimeout=5")
            .arg("-o")
            .arg("StrictHostKeyChecking=accept-new")
            .arg("--")
            .arg(&node.ssh_host)
            .arg(&node.sleep_cmd)
            .kill_on_drop(true);
        let output = tokio::time::timeout(SSH_SLEEP_TIMEOUT, cmd.output())
            .await
            .map_err(|_| format!("ssh sleep timed out on {}", node.ssh_host))?
            .map_err(|e| format!("failed to spawn ssh for {}: {e}", node.ssh_host))?;
        if output.status.success() {
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            Err(format!(
                "ssh sleep failed on {} (exit {:?}): {}",
                node.ssh_host,
                output.status.code(),
                stderr.trim()
            ))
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

        // Also send a brief TCP connect nudge so macOS Bonjour Sleep Proxy / Wi-Fi tcpkeepalive wakes the host.
        let nudge_addr = SocketAddr::new(node.lan_ip, node.wake_port);
        let _ = tokio::time::timeout(TCP_NUDGE_TIMEOUT, TcpStream::connect(nudge_addr)).await;

        if sent_any {
            Ok(())
        } else {
            Err(last_err.unwrap_or_else(|| "failed to send WoL magic packet".to_string()))
        }
    }

    async fn probe_health(&self, backend: &BackendSpec, timeout: Duration) -> bool {
        let addr = backend.addr();
        let req = HttpRawReq {
            method: Method::GET,
            path: "/health",
            host_hdr: &addr,
            headers: &[],
            body: bytes::Bytes::new(),
            max_body_bytes: 8192,
            timeout,
            connect_timeout: None,
            nodelay: true,
            tls: None,
        };
        matches!(
            http_raw_request(&addr, &req).await,
            Ok(resp) if (200..300).contains(&resp.status)
        )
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
    fn wake_switcher(&self);
    fn mark_backend_sleeping(&self, backend_name: &str);
    fn mark_backend_awake(&self, backend_name: &str);
    fn log_event(&self, event: Value);
}

#[derive(Debug, Clone, PartialEq)]
enum NodePhase {
    Awake,
    Draining { started_at: f64 },
    Sleeping { since: f64 },
    Waking { started_at: f64, last_attempt: f64 },
    WakeFailed { error: String, failed_at: f64 },
}

impl NodePhase {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Awake => "awake",
            Self::Draining { .. } => "draining",
            Self::Sleeping { .. } => "sleeping",
            Self::Waking { .. } => "waking",
            Self::WakeFailed { .. } => "wake_failed",
        }
    }

    fn since(&self) -> Option<f64> {
        match self {
            Self::Awake => None,
            Self::Draining { started_at } | Self::Waking { started_at, .. } => Some(*started_at),
            Self::Sleeping { since } => Some(*since),
            Self::WakeFailed { failed_at, .. } => Some(*failed_at),
        }
    }

    fn is_barred(&self) -> bool {
        !matches!(self, Self::Awake)
    }
}

#[derive(Debug)]
struct NodeState {
    phase: NodePhase,
    generation: u64,
    last_error: Option<String>,
    wake_done: Arc<Notify>,
}

impl NodeState {
    fn new() -> Self {
        Self {
            phase: NodePhase::Awake,
            generation: 0,
            last_error: None,
            wake_done: Arc::new(Notify::new()),
        }
    }
}

struct SleepInner {
    nodes: BTreeMap<String, NodeState>,
    idle_since: Option<f64>,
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
    inner: Mutex<SleepInner>,
    loop_wake: Notify,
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
        Self::with_clock(
            cfg,
            layout_dir,
            backends,
            host,
            transport,
            default_sleep_clock(),
        )
    }

    pub fn with_clock(
        cfg: IdleSleepConfig,
        layout_dir: PathBuf,
        backends: &[BackendSpec],
        host: Arc<dyn SleepHost>,
        transport: Arc<dyn SleepTransport>,
        clock: SleepClock,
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
            inner: Mutex::new(SleepInner {
                nodes,
                idle_since: None,
            }),
            loop_wake: Notify::new(),
            sleeps_total: AtomicU64::new(0),
            wakes_total: AtomicU64::new(0),
            wake_failures: AtomicU64::new(0),
        }))
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled && !self.targets.is_empty()
    }

    /// True if `backend_name` is draining, sleeping, waking, or wake-failed (must be barred from routing/switcher/sidecar).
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

    /// All backends currently barred because of idle sleep.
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

    /// Reconcile persisted `layout_dir/sleep.<name>` markers on router startup so router restarts
    /// preserve sleeping state and clean up stale markers for already-awake boxes.
    pub async fn reconcile_on_startup(&self) {
        if !self.enabled() {
            return;
        }
        let now = (self.clock)();
        let mut to_probe: Vec<(String, BackendSpec)> = Vec::new();
        for (name, target) in &self.targets {
            if has_sleep_marker(&self.layout_dir, name) {
                to_probe.push((name.clone(), target.backend.clone()));
            }
        }
        for (name, backend) in to_probe {
            let healthy = self
                .transport
                .probe_health(&backend, HEALTH_PROBE_TIMEOUT)
                .await;
            if healthy {
                remove_sleep_marker(&self.layout_dir, &name);
                self.host.log_event(json!({
                    "ts": (self.clock)(),
                    "event": "idle_sleep_reconcile_awake",
                    "backend": name,
                }));
            } else {
                {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(&name) {
                        st.phase = NodePhase::Sleeping { since: now };
                        st.generation = st.generation.saturating_add(1);
                    }
                }
                self.host.mark_backend_sleeping(&name);
                self.host.log_event(json!({
                    "ts": (self.clock)(),
                    "event": "idle_sleep_reconcile_sleeping",
                    "backend": name,
                }));
            }
        }
    }

    /// Background idle-sleep monitor loop.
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
                _ = self.loop_wake.notified() => {}
                _ = tokio::time::sleep(poll) => {}
            }
        }
    }

    /// Evaluate cluster idle timer once and initiate sleep when `idle_timeout_s` has elapsed.
    pub async fn tick_once(self: &Arc<Self>) {
        if !self.enabled() {
            return;
        }
        let now = (self.clock)();
        let cluster_busy = self.is_cluster_busy_for_auto_sleep();
        let due_targets: Vec<String> = {
            let mut inner = lock_unpoisoned(&self.inner);
            if cluster_busy {
                inner.idle_since = None;
                Vec::new()
            } else {
                let since = *inner.idle_since.get_or_insert(now);
                if now - since >= self.cfg.idle_timeout_s {
                    inner
                        .nodes
                        .iter()
                        .filter(|(_, st)| matches!(st.phase, NodePhase::Awake))
                        .map(|(name, _)| name.clone())
                        .collect()
                } else {
                    Vec::new()
                }
            }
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

    fn is_cluster_busy_for_auto_sleep(&self) -> bool {
        if self.host.total_inflight() > 0
            || self.host.active_generations() > 0
            || self.host.is_multi_node_pinned()
        {
            return true;
        }
        self.targets.iter().any(|(name, target)| {
            self.host.backend_inflight(name) > 0
                || self.host.is_sidecar_active(name)
                || self.host.is_borrowed_or_operator_drained(name)
                || self.host.is_latch_busy(&target.box_name)
        })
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
            return Some(format!("{} has active Latch work", target.box_name));
        }
        None
    }

    /// Sleep one configured backend node (`Awake -> Draining -> Sleeping`).
    pub async fn sleep_one(self: &Arc<Self>, name: &str, auto_triggered: bool) -> Result<(), String> {
        let Some(target) = self.targets.get(name).cloned() else {
            return Err(format!("unknown sleep target {name}"));
        };
        if let Some(reason) = self.blocker_for_node(name, auto_triggered) {
            return Err(reason);
        }

        let now = (self.clock)();
        let gen = {
            let mut inner = lock_unpoisoned(&self.inner);
            let Some(st) = inner.nodes.get_mut(name) else {
                return Err(format!("unknown sleep target {name}"));
            };
            match &st.phase {
                NodePhase::Sleeping { .. } => return Ok(()),
                NodePhase::Draining { .. } => {
                    return Err(format!("{name} is already draining for sleep"))
                }
                NodePhase::Waking { .. } => return Err(format!("{name} is currently waking")),
                NodePhase::WakeFailed { .. } => {
                    return Err(format!("{name} is in wake_failed state"))
                }
                NodePhase::Awake => {}
            }
            st.generation = st.generation.saturating_add(1);
            st.phase = NodePhase::Draining { started_at: now };
            st.last_error = None;
            st.generation
        };

        if let Err(err) = write_sleep_marker(&self.layout_dir, name) {
            self.abort_drain_to_awake(name, gen, Some(format!("sleep marker write failed: {err}")));
            return Err(format!("failed to write sleep marker for {name}: {err}"));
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
                    .is_some_and(|st| st.generation == gen && matches!(st.phase, NodePhase::Draining { .. }));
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

        // Final pre-sleep check right before sending SSH pmset sleepnow.
        if let Some(reason) = self.blocker_for_node(name, auto_triggered) {
            self.abort_drain_to_awake(name, gen, Some(reason.clone()));
            return Err(format!("{name} sleep aborted before dispatch: {reason}"));
        }

        let sleep_res = self.transport.send_sleep(&target).await;
        let finish_ts = (self.clock)();
        let mut wake_after_race = false;
        {
            let mut inner = lock_unpoisoned(&self.inner);
            let Some(st) = inner.nodes.get_mut(name) else {
                return Err(format!("unknown sleep target {name}"));
            };
            if st.generation != gen {
                // A wake arrived while SSH sleep was in flight; if SSH succeeded, the remote box
                // may now be entering sleep, so re-arm Sleeping + run full wake verification.
                if sleep_res.is_ok() {
                    st.phase = NodePhase::Sleeping { since: finish_ts };
                    wake_after_race = true;
                }
            } else {
                match sleep_res {
                    Ok(()) => {
                        st.phase = NodePhase::Sleeping { since: finish_ts };
                        st.last_error = None;
                        self.sleeps_total.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) => {
                        st.phase = NodePhase::Awake;
                        st.last_error = Some(err.clone());
                        drop(inner);
                        remove_sleep_marker(&self.layout_dir, name);
                        self.host.wake_switcher();
                        self.host.log_event(json!({
                            "ts": finish_ts,
                            "event": "idle_sleep_failed",
                            "backend": name,
                            "box": target.box_name,
                            "error": err,
                        }));
                        return Err(err);
                    }
                }
            }
        }

        if wake_after_race {
            let _ = write_sleep_marker(&self.layout_dir, name);
            self.host.mark_backend_sleeping(name);
            let _ = self.trigger_wake_one(name);
            return Err(format!("{name} sleep superseded by concurrent wake"));
        }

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

    fn abort_drain_to_awake(&self, name: &str, expected_gen: u64, error: Option<String>) {
        let reverted = {
            let mut inner = lock_unpoisoned(&self.inner);
            if let Some(st) = inner.nodes.get_mut(name) {
                if st.generation == expected_gen && matches!(st.phase, NodePhase::Draining { .. }) {
                    st.phase = NodePhase::Awake;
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

    /// Non-blocking wake trigger invoked on incoming traffic (resets idle timer and wakes sleeping nodes).
    pub fn wake_for_request(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() {
            return;
        }
        {
            let mut inner = lock_unpoisoned(&self.inner);
            inner.idle_since = None;
        }
        if !self.cfg.wake_on_request {
            return;
        }
        self.wake_nonblocking(target);
    }

    /// Non-blocking wake trigger (used by manual mode pins like `tp2`/`tp4` regardless of `wake_on_request`).
    pub fn wake_nonblocking(self: &Arc<Self>, target: Option<&str>) {
        if !self.enabled() {
            return;
        }
        {
            let mut inner = lock_unpoisoned(&self.inner);
            inner.idle_since = None;
        }
        let names = self.resolve_targets(target);
        for name in names {
            let _ = self.trigger_wake_one(&name);
        }
    }

    /// Resolve an optional backend/box selector (`None` or `"all"` -> every configured target).
    fn resolve_targets(&self, target: Option<&str>) -> Vec<String> {
        let Some(raw) = target.map(str::trim).filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all")) else {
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

    /// Start (or join an in-flight) wake for `name`, returning an optional waiter for completion.
    fn trigger_wake_one(self: &Arc<Self>, name: &str) -> Option<Arc<Notify>> {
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
            inner.idle_since = None;
            let st = inner.nodes.get_mut(name)?;
            match &st.phase {
                NodePhase::Awake => Action::AlreadyAwake,
                NodePhase::Draining { .. } => {
                    st.generation = st.generation.saturating_add(1);
                    st.phase = NodePhase::Awake;
                    st.last_error = None;
                    st.wake_done.notify_waiters();
                    Action::AbortedDrain
                }
                NodePhase::Waking { .. } => Action::JoinExisting(Arc::clone(&st.wake_done)),
                NodePhase::Sleeping { .. } | NodePhase::WakeFailed { .. } => {
                    st.generation = st.generation.saturating_add(1);
                    st.phase = NodePhase::Waking {
                        started_at: now,
                        last_attempt: now,
                    };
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
        let mut last_send_err: Option<String> = None;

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
                    .is_some_and(|st| st.generation == gen && matches!(st.phase, NodePhase::Waking { .. }));
                if !active {
                    notify.notify_waiters();
                    return;
                }
            }

            if let Err(err) = self.transport.send_wake(&target, self.broadcast_addr).await {
                last_send_err = Some(err);
            }
            {
                let mut inner = lock_unpoisoned(&self.inner);
                if let Some(st) = inner.nodes.get_mut(&name) {
                    if st.generation == gen {
                        if let NodePhase::Waking {
                            ref mut last_attempt,
                            ..
                        } = st.phase
                        {
                            *last_attempt = (self.clock)();
                        }
                    }
                }
            }

            if self
                .transport
                .probe_health(&target.backend, HEALTH_PROBE_TIMEOUT)
                .await
            {
                let committed = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(&name) {
                        if st.generation == gen {
                            st.phase = NodePhase::Awake;
                            st.last_error = None;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                };
                if committed {
                    remove_sleep_marker(&self.layout_dir, &name);
                    self.wakes_total.fetch_add(1, Ordering::Relaxed);
                    self.host.mark_backend_awake(&name);
                    self.host.wake_switcher();
                    self.host.log_event(json!({
                        "ts": (self.clock)(),
                        "event": "idle_sleep_woke",
                        "backend": name,
                        "box": target.box_name,
                    }));
                }
                notify.notify_waiters();
                return;
            }

            if (self.clock)() >= deadline {
                let err = match last_send_err {
                    Some(send_err) => format!(
                        "{name} did not become healthy within {:.0}s (last wake error: {send_err})",
                        wake_budget.as_secs_f64()
                    ),
                    None => format!(
                        "{name} did not become healthy within {:.0}s after WoL",
                        wake_budget.as_secs_f64()
                    ),
                };
                let failed_ts = (self.clock)();
                let committed = {
                    let mut inner = lock_unpoisoned(&self.inner);
                    if let Some(st) = inner.nodes.get_mut(&name) {
                        if st.generation == gen {
                            st.phase = NodePhase::WakeFailed {
                                error: err.clone(),
                                failed_at: failed_ts,
                            };
                            st.last_error = Some(err.clone());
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
                        "error": err,
                    }));
                }
                notify.notify_waiters();
                return;
            }

            tokio::time::sleep(WAKE_RETRY_INTERVAL).await;
        }
    }

    /// Wake target(s), optionally awaiting completion until `Awake` or `WakeFailed`.
    pub async fn wake_targets(self: &Arc<Self>, target: Option<&str>, wait: bool) -> Result<Value, (u16, String)> {
        if !self.enabled() {
            return Err((404, "cluster idle_sleep not enabled".to_string()));
        }
        let names = self.resolve_targets(target);
        if names.is_empty() {
            return Err((
                400,
                format!(
                    "unknown sleep target {:?}",
                    target.unwrap_or("all")
                ),
            ));
        }
        let mut waiters = Vec::new();
        for name in &names {
            if let Some(notify) = self.trigger_wake_one(name) {
                waiters.push((name.clone(), notify));
            }
        }
        if wait {
            let max_wait = safe_duration_secs(self.cfg.wake_timeout_s + 5.0, 2.0, 610.0);
            for (name, notify) in waiters {
                let notified = notify.notified();
                let still_waking = {
                    let inner = lock_unpoisoned(&self.inner);
                    inner
                        .nodes
                        .get(&name)
                        .is_some_and(|st| matches!(st.phase, NodePhase::Waking { .. }))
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
                let names = self.resolve_targets(target);
                if names.is_empty() {
                    return Err((
                        400,
                        format!("unknown sleep target {:?}", target.unwrap_or("all")),
                    ));
                }
                let mut errors: Vec<String> = Vec::new();
                for name in &names {
                    if let Err(err) = self.sleep_one(name, false).await {
                        errors.push(err);
                    }
                }
                if !errors.is_empty() && errors.len() == names.len() {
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
        let idle_for_s = inner.idle_since.map(|since| (now - since).max(0.0));
        let mut nodes = serde_json::Map::new();
        for (name, target) in &self.targets {
            if let Some(st) = inner.nodes.get(name) {
                let err = match &st.phase {
                    NodePhase::WakeFailed { error, .. } => Some(error.as_str()),
                    _ => st.last_error.as_deref(),
                };
                nodes.insert(
                    name.clone(),
                    json!({
                        "box": target.box_name,
                        "state": st.phase.as_str(),
                        "since": st.phase.since(),
                        "last_error": err,
                    }),
                );
            }
        }
        json!({
            "enabled": self.enabled(),
            "idle_timeout_s": self.cfg.idle_timeout_s,
            "idle_for_s": idle_for_s,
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
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use tempfile::TempDir;

    struct FakeHost {
        total_inflight: AtomicU64,
        active_generations: AtomicU64,
        backend_inflight: Mutex<HashMap<String, u64>>,
        sidecar_active: Mutex<HashMap<String, bool>>,
        borrowed: Mutex<HashMap<String, bool>>,
        latch_busy: Mutex<HashMap<String, bool>>,
        tp1_idle: Mutex<HashMap<String, bool>>,
        multi_pinned: AtomicBool,
        switcher_wakes: AtomicU64,
        marked_sleeping: Mutex<Vec<String>>,
        marked_awake: Mutex<Vec<String>>,
    }

    impl FakeHost {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                total_inflight: AtomicU64::new(0),
                active_generations: AtomicU64::new(0),
                backend_inflight: Mutex::new(HashMap::new()),
                sidecar_active: Mutex::new(HashMap::new()),
                borrowed: Mutex::new(HashMap::new()),
                latch_busy: Mutex::new(HashMap::new()),
                tp1_idle: Mutex::new(HashMap::new()),
                multi_pinned: AtomicBool::new(false),
                switcher_wakes: AtomicU64::new(0),
                marked_sleeping: Mutex::new(Vec::new()),
                marked_awake: Mutex::new(Vec::new()),
            })
        }
    }

    impl SleepHost for FakeHost {
        fn total_inflight(&self) -> u64 {
            self.total_inflight.load(AtomicOrdering::SeqCst)
        }
        fn active_generations(&self) -> u64 {
            self.active_generations.load(AtomicOrdering::SeqCst)
        }
        fn backend_inflight(&self, backend_name: &str) -> u64 {
            *lock_unpoisoned(&self.backend_inflight)
                .get(backend_name)
                .unwrap_or(&0)
        }
        fn is_sidecar_active(&self, backend_name: &str) -> bool {
            *lock_unpoisoned(&self.sidecar_active)
                .get(backend_name)
                .unwrap_or(&false)
        }
        fn is_borrowed_or_operator_drained(&self, backend_name: &str) -> bool {
            *lock_unpoisoned(&self.borrowed)
                .get(backend_name)
                .unwrap_or(&false)
        }
        fn is_latch_busy(&self, box_name: &str) -> bool {
            *lock_unpoisoned(&self.latch_busy)
                .get(box_name)
                .unwrap_or(&false)
        }
        fn is_in_tp1_idle(&self, backend_name: &str) -> bool {
            *lock_unpoisoned(&self.tp1_idle)
                .get(backend_name)
                .unwrap_or(&true)
        }
        fn is_multi_node_pinned(&self) -> bool {
            self.multi_pinned.load(AtomicOrdering::SeqCst)
        }
        fn wake_switcher(&self) {
            self.switcher_wakes.fetch_add(1, AtomicOrdering::SeqCst);
        }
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
        fail_sleep: AtomicBool,
        healthy: Mutex<HashMap<String, bool>>,
        sleep_delay: Mutex<Duration>,
    }

    impl FakeTransport {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                sleep_calls: Mutex::new(Vec::new()),
                wake_calls: Mutex::new(Vec::new()),
                fail_sleep: AtomicBool::new(false),
                healthy: Mutex::new(HashMap::new()),
                sleep_delay: Mutex::new(Duration::ZERO),
            })
        }
    }

    #[async_trait]
    impl SleepTransport for FakeTransport {
        async fn send_sleep(&self, node: &SleepNodeTarget) -> Result<(), String> {
            let delay = *lock_unpoisoned(&self.sleep_delay);
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            lock_unpoisoned(&self.sleep_calls).push(node.backend.name.clone());
            if self.fail_sleep.load(AtomicOrdering::SeqCst) {
                return Err("ssh refused".to_string());
            }
            lock_unpoisoned(&self.healthy).insert(node.backend.name.clone(), false);
            Ok(())
        }

        async fn send_wake(
            &self,
            node: &SleepNodeTarget,
            _broadcast_addr: Option<Ipv4Addr>,
        ) -> Result<(), String> {
            lock_unpoisoned(&self.wake_calls).push(node.backend.name.clone());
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
                r#box: Some("studio2".to_string()),
                lan_ip: "192.168.86.124".to_string(),
                mac: "7c:d6:2c:06:47:e5".to_string(),
                alt_macs: vec!["5e:9b:8c:81:c0:0e".to_string()],
                ssh_host: None,
                wake_port: 22,
                sleep_cmd: None,
            },
        );
        IdleSleepConfig {
            enabled: true,
            idle_timeout_s: 60.0,
            drain_timeout_s: 2.0,
            wake_timeout_s: 3.0,
            poll_interval_s: 1.0,
            broadcast_addr: Some("192.168.86.255".to_string()),
            wake_on_request: true,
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
        assert_eq!(&pkt[..6], &[0xff; 6]);
        for i in 0..16 {
            assert_eq!(&pkt[6 + i * 6..12 + i * 6], &mac);
        }
    }

    #[tokio::test]
    async fn auto_sleep_and_wake_lifecycle() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0_f64));
        let clock: SleepClock = {
            let now = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now))
        };
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host.clone(),
            transport.clone(),
            clock,
        )
        .unwrap();

        // First tick starts the idle timer without sleeping yet.
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"));
        assert!(lock_unpoisoned(&transport.sleep_calls).is_empty());

        // Still under idle_timeout_s (60s).
        *lock_unpoisoned(&now) = 1050.0;
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"));

        // Past idle_timeout_s -> drains, writes sleep.S2, calls send_sleep, bars S2.
        *lock_unpoisoned(&now) = 1065.0;
        ctl.tick_once().await;
        assert!(ctl.is_barred("S2"));
        assert!(has_sleep_marker(dir.path(), "S2"));
        assert_eq!(*lock_unpoisoned(&transport.sleep_calls), vec!["S2"]);
        assert_eq!(*lock_unpoisoned(&host.marked_sleeping), vec!["S2"]);
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], "sleeping");

        // Mark S2 healthy on wake and trigger wake_targets(wait=true).
        lock_unpoisoned(&transport.healthy).insert("S2".to_string(), true);
        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], "awake");
        assert!(!ctl.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
        assert!(!lock_unpoisoned(&transport.wake_calls).is_empty());
        assert_eq!(*lock_unpoisoned(&host.marked_awake), vec!["S2"]);
    }

    #[tokio::test]
    async fn latch_busy_blocks_auto_and_manual_sleep() {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(1000.0_f64));
        let clock: SleepClock = {
            let now = Arc::clone(&now);
            Arc::new(move || *lock_unpoisoned(&now))
        };
        let host = FakeHost::new();
        lock_unpoisoned(&host.latch_busy).insert("studio2".to_string(), true);
        let transport = FakeTransport::new();
        let ctl = IdleSleepController::with_clock(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host.clone(),
            transport.clone(),
            clock,
        )
        .unwrap();

        ctl.tick_once().await;
        *lock_unpoisoned(&now) = 2000.0;
        ctl.tick_once().await;
        assert!(!ctl.is_barred("S2"));
        assert!(ctl.control("sleep", Some("S2"), false).await.is_err());
        assert!(lock_unpoisoned(&transport.sleep_calls).is_empty());
    }

    #[tokio::test]
    async fn ssh_failure_rolls_back_marker_and_state() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        transport.fail_sleep.store(true, AtomicOrdering::SeqCst);
        let ctl = IdleSleepController::new(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host,
            transport,
        )
        .unwrap();

        let err = ctl.sleep_one("S2", false).await.unwrap_err();
        assert!(err.contains("ssh refused"));
        assert!(!ctl.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], "awake");
    }

    #[tokio::test]
    async fn reconcile_on_startup_preserves_sleeping_and_clears_awake() {
        let dir = TempDir::new().unwrap();
        write_sleep_marker(dir.path(), "S2").unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        // Unreachable -> stays Sleeping
        let ctl = IdleSleepController::new(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host.clone(),
            transport.clone(),
        )
        .unwrap();
        ctl.reconcile_on_startup().await;
        assert!(ctl.is_barred("S2"));
        assert_eq!(ctl.stats()["nodes"]["S2"]["state"], "sleeping");

        // Now mark healthy and reconcile on a fresh controller -> clears stale marker
        lock_unpoisoned(&transport.healthy).insert("S2".to_string(), true);
        let ctl2 = IdleSleepController::new(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host,
            transport,
        )
        .unwrap();
        ctl2.reconcile_on_startup().await;
        assert!(!ctl2.is_barred("S2"));
        assert!(!has_sleep_marker(dir.path(), "S2"));
        assert_eq!(ctl2.stats()["nodes"]["S2"]["state"], "awake");
    }

    #[tokio::test]
    async fn wake_timeout_transitions_to_wake_failed_and_keeps_barred() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        let mut cfg = make_cfg();
        cfg.wake_timeout_s = 1.0;
        let ctl = IdleSleepController::new(
            cfg,
            dir.path().to_path_buf(),
            &make_backends(),
            host,
            transport,
        )
        .unwrap();
        ctl.sleep_one("S2", false).await.unwrap();
        let res = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(res["nodes"]["S2"]["state"], "wake_failed");
        assert_eq!(res["wake_failures"], 1);
        assert!(ctl.is_barred("S2"));
        assert!(has_sleep_marker(dir.path(), "S2"));
    }

    #[tokio::test]
    async fn concurrent_wake_during_ssh_sleep_sends_recovery_wake() {
        let dir = TempDir::new().unwrap();
        let host = FakeHost::new();
        let transport = FakeTransport::new();
        *lock_unpoisoned(&transport.sleep_delay) = Duration::from_millis(150);
        let ctl = IdleSleepController::new(
            make_cfg(),
            dir.path().to_path_buf(),
            &make_backends(),
            host,
            transport.clone(),
        )
        .unwrap();

        let ctl_sleep = Arc::clone(&ctl);
        let sleep_task = tokio::spawn(async move { ctl_sleep.sleep_one("S2", false).await });
        tokio::time::sleep(Duration::from_millis(40)).await;
        // Request arrives while SSH pmset sleepnow is in flight; mark S2 healthy once woken.
        ctl.wake_for_request(None);
        let res = sleep_task.await.unwrap();
        assert!(res.is_err());
        lock_unpoisoned(&transport.healthy).insert("S2".to_string(), true);
        let stats = ctl.wake_targets(Some("S2"), true).await.unwrap();
        assert_eq!(stats["nodes"]["S2"]["state"], "awake");
        assert!(!ctl.is_barred("S2"));
        assert!(!lock_unpoisoned(&transport.wake_calls).is_empty());
    }
}
